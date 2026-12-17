// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.configuration.StreamConnection;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.testing.TestServices;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * A real engine for flows with streams around the S3 node: a trigger the test fires, a generator
 * that streams any number of bytes (never held), a drain that reads a stream and says its size and
 * SHA-256, and a sink that notes what reaches it. {@code workBytes} 0 sizes working memory as the
 * engine's default; a limit test gives a server's share of a small heap.
 */
final class Flows implements AutoCloseable {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** Starts a flow when the test says. */
  @NodeType(id = "s3-test-fire", name = "Fire", category = "triggers")
  public static class Fire implements TriggerNode<NoConfig> {
    static final Map<String, TriggerHost<NoConfig>> HOSTS = new ConcurrentHashMap<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOSTS.put(host.node().id(), host);
    }
  }

  /** The SHA-256 of what a generator streamed, by name. */
  static final Map<String, String> GENERATED = new ConcurrentHashMap<>();

  /**
   * Streams {@code bytes} bytes named {@code name} (the same bytes for the same name): a message
   * with payload {name} starts it. It fails after {@code failAfter} bytes when that is above 0.
   */
  @NodeType(id = "s3-test-gen", name = "Generator", category = "general", streamOutputs = {"stream"})
  public static class Gen implements ProcessNode<Gen.Config> {
    public record Config(@Field Long bytes, @Field Long failAfter) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      long size = host.config().bytes();
      long failAfter = host.config().failAfter() == null ? 0 : host.config().failAfter();
      String name = in.payload().path("name").asString();
      Message origin = in.withPayload(host.json().objectNode().put("name", name).put("size", size));
      return Outputs.none()
          .andStream(
              "stream",
              origin,
              new StreamInfo(name, "application/octet-stream", size),
              out -> {
                MessageDigest d = SigV4.digest();
                byte[] block = new byte[64 * 1024];
                new java.util.Random(name.hashCode()).nextBytes(block);
                long left = size;
                long n = 0;
                while (left > 0) {
                  int len = (int) Math.min(block.length, left);
                  block[0] = (byte) n;
                  block[1] = (byte) (n >> 8);
                  block[2] = (byte) (n >> 16);
                  block[3] = (byte) (n >> 24);
                  out.write(block, 0, len);
                  d.update(block, 0, len);
                  left -= len;
                  n++;
                  if (failAfter > 0 && size - left >= failAfter) {
                    throw new NodeError("the generator fails after " + (size - left) + " bytes");
                  }
                }
                GENERATED.put(name, SigV4.Hex.of(d.digest()));
              });
    }
  }

  /** Gate for {@link Drain}: it reads 1 MiB, says so, and waits to be let go. */
  static volatile CountDownLatch reached = new CountDownLatch(1);

  static volatile CountDownLatch open = new CountDownLatch(1);

  /** Reads a stream to its end and says how many bytes and their SHA-256, by message. */
  @NodeType(id = "s3-test-drain", name = "Drain", category = "general", streamInputs = {"in"})
  public static class Drain implements ProcessNode<Drain.Config>, StreamNode<Drain.Config> {
    public record Config(@Field Boolean gate) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      return Outputs.none();
    }

    @Override
    public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
      MessageDigest d = SigV4.digest();
      byte[] b = new byte[64 * 1024];
      long total = 0;
      boolean gated = Boolean.TRUE.equals(host.config().gate());
      int n;
      while ((n = in.body().read(b)) >= 0) {
        d.update(b, 0, n);
        total += n;
        if (gated && total >= (1 << 20)) {
          gated = false;
          reached.countDown();
          open.await();
        }
      }
      host.send("out", in.origin().withPayload(((tools.jackson.databind.node.ObjectNode) in.origin().payload().deepCopy()).put("bytes", total).put("sha256", SigV4.Hex.of(d.digest()))));
    }
  }

  /** What reached the sinks, with each payload and the error (if any), in order. */
  record Got(String sink, JsonNode payload, String error, Map<String, Long> attachments) {}

  static final List<Got> GOT = new CopyOnWriteArrayList<>();

  @NodeType(id = "s3-test-sink", name = "Sink", category = "general")
  public static class Sink implements ProcessNode<Sink.Config> {
    public record Config(@Field String key) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      Map<String, Long> sizes = new java.util.LinkedHashMap<>();
      in.attachments().forEach((k, v) -> sizes.put(k, v.size()));
      GOT.add(new Got(host.config().key(), in.payload(), in.error() == null ? null : in.error().what(), sizes));
      return Outputs.none();
    }
  }

  final Engine engine;
  final List<Node> nodes = new ArrayList<>();
  final List<Connection> wires = new ArrayList<>();
  final List<StreamConnection> pipes = new ArrayList<>();
  final TestServices services = new TestServices();

  /**
   * An engine with the memory a server has at this JVM's heap: its working memory, what a
   * reservation given alone must leave the collector, the inboxes and the context, all from the
   * server's own shares ({@code HeapShares}).
   */
  static Flows asServer(Class<?>... more) {
    return new Flows(-1, more);
  }

  /** The working memory the nodes may reserve, as the engine was given it (0: none counted). */
  final long workBytes;

  /**
   * @param workBytes the working memory the nodes may reserve, 0 for the engine's own, or -1 for
   *     a server's shares at this heap ({@link #asServer})
   */
  Flows(long workBytes, Class<?>... more) {
    GOT.clear();
    GENERATED.clear();
    reached = new CountDownLatch(1);
    open = new CountDownLatch(1);
    List<Class<?>> types = new ArrayList<>(List.of(Fire.class, Gen.class, Drain.class, Sink.class, S3.class, S3In.class, S3Storage.class));
    types.addAll(List.of(more));
    var b = Engine.builder().classPathNodeTypes(false).nodeTypes(types.toArray(Class<?>[]::new)).serviceCredentials(services.credentials());
    if (workBytes < 0) {
      // the shares a server works out for this heap, as it asks the JVM for it
      com.modcron.engine.HeapShares shares =
          com.modcron.engine.HeapShares.of(
              Runtime.getRuntime().maxMemory(),
              com.modcron.engine.HeapShares.askedHeap(),
              types.size(),
              0,
              0,
              false,
              Map.of());
      b = shares.applyTo(b, null);
    } else if (workBytes > 0) {
      long headroom = Math.max(32L << 20, Runtime.getRuntime().maxMemory() / 4);
      b = b.workBytes(workBytes, headroom - workBytes);
    }
    this.workBytes = b.workBytes();
    engine = b.build();
    engine.start();
  }

  Flows service(String name, Record r) {
    services.service(name, r);
    return this;
  }

  Flows node(String id, String type, Map<String, ?> config) {
    nodes.add(new Node(id, null, id, type, JSON.valueToTree(config), null, null));
    return this;
  }

  Flows wire(String from, String output, String to) {
    wires.add(new Connection(from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to)));
    return this;
  }

  Flows pipe(String from, String output, String to, String input) {
    pipes.add(new StreamConnection(from + "-" + output + "-" + to, new StreamConnection.From(from, output), new StreamConnection.To(to, input), null));
    return this;
  }

  /** A sink with this key, and the wire from an output of a node to it. */
  Flows sink(String key, String from, String output) {
    node("sink-" + key, "s3-test-sink", Map.of("key", key));
    return wire(from, output, "sink-" + key);
  }

  void deploy() throws Exception {
    services.putInto(engine);
    engine.configure().putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of(), List.of(), null, null, pipes));
    var errors = engine.configure().check().problems().stream().filter(p -> p.severity().name().equals("ERROR")).toList();
    if (!errors.isEmpty()) {
      throw new AssertionError(errors.toString());
    }
    engine.configure().deploy("test");
    long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (Fire.HOSTS.size() < nodes.stream().filter(n -> n.type().equals("s3-test-fire")).count() && System.nanoTime() < end) {
      Thread.sleep(10);
    }
  }

  void fire(String node, String payload) {
    TriggerHost<NoConfig> h = Fire.HOSTS.get(node);
    h.emit("out", h.newMessage(JSON.readTree(payload)));
  }

  /** Waits until a sink has had this many messages; the messages of that sink. */
  List<Got> await(String sink, int count, Duration limit) throws InterruptedException {
    long end = System.nanoTime() + limit.toNanos();
    while (System.nanoTime() < end) {
      List<Got> mine = GOT.stream().filter(g -> g.sink().equals(sink)).toList();
      if (mine.size() >= count) {
        return mine;
      }
      Thread.sleep(25);
    }
    throw new AssertionError("Only " + GOT.stream().filter(g -> g.sink().equals(sink)).count() + " of " + count + " reached " + sink + " in " + limit + "; all that arrived: " + GOT);
  }

  @Override
  public void close() {
    Fire.HOSTS.clear();
    engine.shutdown(Duration.ZERO);
  }

  static AtomicReference<String> unused = new AtomicReference<>();
}
