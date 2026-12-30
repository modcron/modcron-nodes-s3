// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.ShutdownMode;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryConfigurationRepository;
import com.modcron.engine.spi.InMemoryContextRepository;
import com.modcron.engine.spi.InMemoryInboxRepository;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.Triggerable;
import com.modcron.testing.TestServices;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicReference;
import com.modcron.node.WaitCancelled;
import tools.jackson.databind.json.JsonMapper;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.kit.testing.FakeService;
import com.modcron.node.NodeError;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Guards against parts that stay at the service for nothing (they are charged for): a stop or a
 * deploy that falls in the wait for a part's next try gives the multipart upload up, as the message
 * is handled again from the start, in an upload of its own.
 */
class StoppedUploadTest {
  private static final JsonMapper JSON = JsonMapper.builder().build();

  private static final Map<String, BlockingQueue<Message>> SEEN = new ConcurrentHashMap<>();

  /** What happens as the node is about to wait, before the engine's own wait begins; null: nothing. */
  private static volatile Consumer<NodeHost<?>> beforeTheWait;

  /** The threads of the handlers that are about to wait; their next park is the engine's wait. */
  private static final Set<Thread> WAITING = ConcurrentHashMap.newKeySet();

  private static BlockingQueue<Message> seen(String node) {
    return SEEN.computeIfAbsent(node, k -> new LinkedBlockingQueue<>());
  }

  /** The node as it is, on a host whose waits a test sees coming. */
  @NodeType(id = "s3-cut", name = "S3", category = "storage")
  public static class Cut extends S3 {
    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
      return super.onMessage(in, watched(host));
    }

    @SuppressWarnings("unchecked")
    private static NodeHost<Config> watched(NodeHost<Config> host) {
      return (NodeHost<Config>)
          Proxy.newProxyInstance(
              Cut.class.getClassLoader(),
              new Class<?>[] {NodeHost.class},
              (proxy, method, args) -> {
                if (method.getName().equals("sleep")) {
                  Consumer<NodeHost<?>> first = beforeTheWait;
                  if (first != null) {
                    beforeTheWait = null;
                    first.accept(host);
                  }
                  WAITING.add(Thread.currentThread());
                }
                try {
                  return method.invoke(host, args);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
    }
  }

  @NodeType(id = "t-manual", name = "Manual")
  public static class Manual implements TriggerNode<Manual.Config>, Triggerable<Manual.Config> {
    public record Config(String note) {}

    @Override
    public void start(TriggerHost<Config> host) {}

    @Override
    public void trigger(TriggerHost<Config> host, JsonNode payload) {
      Message m = host.newMessage(payload).withAttachment("data", "application/octet-stream", new byte[12 * 1024 * 1024]);
      host.emit("out", m);
    }
  }

  @NodeType(id = "t-collect", name = "Collect", outputs = {})
  public static class Collect implements ProcessNode<Collect.Config> {
    public record Config(String note) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      seen(host.node().id()).add(in);
      return Outputs.none();
    }
  }

  /** A clock a test moves by hand. */
  private static final class HandClock extends Clock {
    private volatile Instant now = Instant.parse("2026-01-05T10:00:00Z");

    void pass(Duration d) {
      now = now.plus(d);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private final InMemoryConfigurationRepository configurations = new InMemoryConfigurationRepository();
  private final InMemoryInboxRepository inboxes = new InMemoryInboxRepository();
  private final InMemoryContextRepository contexts = new InMemoryContextRepository();
  private final HandClock clock = new HandClock();
  private FakeService fake;

  /** The uploads that were started, ended and given up, by their ids, in order. */
  private final List<String> uploads = new CopyOnWriteArrayList<>();
  private TestServices services;
  private Engine engine;

  @BeforeEach
  void up() throws Exception {
    SEEN.clear();
    WAITING.clear();
    beforeTheWait = null;
    uploads.clear();
    fake = FakeService.start();
    AtomicInteger started = new AtomicInteger();
    fake.on("POST", "/bkt/big", s -> {
      if (s.query().containsKey("uploads")) {
        String id = "UP" + started.incrementAndGet();
        uploads.add("start " + id);
        return Answer.status(200, NeverResendTest.XML + "<InitiateMultipartUploadResult><Bucket>bkt</Bucket><Key>big</Key><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>");
      }
      uploads.add("end " + s.q("uploadId"));
      return Answer.status(200, NeverResendTest.XML + "<CompleteMultipartUploadResult><Bucket>bkt</Bucket><Key>big</Key><ETag>\"e\"</ETag></CompleteMultipartUploadResult>");
    });
    fake.on("PUT", "/bkt/big", s -> s.q("uploadId").equals("UP1") && s.q("partNumber").equals("2")
        ? Answer.status(503, NeverResendTest.error("SlowDown", "Please reduce your request rate.")).header("Retry-After", "50")
        : Answer.status(200, "").header("ETag", "\"p\""));
    fake.on("DELETE", "/bkt/big", s -> {
      uploads.add("give up " + s.q("uploadId"));
      return Answer.status(204, "");
    });
    services = new TestServices().service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true));
    engine = server();
    services.putInto(engine);
  }

  @AfterEach
  void down() {
    // not close(): it would drain, and a message a test leaves waiting holds that up for a minute
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    fake.close();
  }

  private Engine server() {
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Cut.class, Manual.class, Collect.class, S3Storage.class)
            .configurationRepository(configurations)
            .inboxRepository(inboxes)
            .contextRepository(contexts)
            .serviceCredentials(services.credentials())
            .clock(clock)
            .build();
    e.start();
    return e;
  }

  private static Node node(String id, String type, String config) {
    return new Node(id, null, id, type, JSON.readTree(config.replace('\'', '"')), null, null);
  }

  private static Connection wire(String from, String output, String to) {
    return new Connection(from + "-" + output, new Connection.From(from, output), new Connection.To(to));
  }

  private void deploy(String config) {
    deploy(config, 1, "err");
  }

  /** @param errorsTo the node the error output goes to: "err", or "p" for a loop that tries again */
  private void deploy(String config, int workers, String errorsTo) {
    EngineSettings settings =
        new EngineSettings(null, 1, null, null, null, workers, null, null, null, null);
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f", namespace, "f", "",
                List.of(
                    node("m", "t-manual", "{}"),
                    new Node("p", null, "p", "s3-cut", node("p", "s3-cut", config).config(), settings, null),
                    node("got", "t-collect", "{}"),
                    node("err", "t-collect", "{}")),
                List.of(wire("m", "out", "p"), wire("p", "out", "got"), wire("p", "error", errorsTo)),
                List.of()));
    engine.configure().deploy("test");
  }

  private void send() {
    send("{}");
  }

  private void send(String payload) {
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.operate().trigger(namespace, "m", JSON.readTree(payload), null, null);
  }

  /** Until a handler is in the engine's wait: a cut before it is another case. */
  private void awaitTheWait() throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < end) {
      if (WAITING.stream()
          .map(Thread::getState)
          .anyMatch(s -> s == Thread.State.WAITING || s == Thread.State.TIMED_WAITING)) {
        return;
      }
      Thread.sleep(5);
    }
    throw new AssertionError("The node never waited; error output: " + seen("err"));
  }

  private void stopAndStart() {
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    engine = server();
  }

  private Map<String, JsonNode> kept() {
    return engine.operate().context(Context.Level.NODE, "p");
  }

  private static final String CONFIG = "{'storage':'store','bucket':'bkt','operation':'put object','key':'big','multipartFromMib':5,'partSizeMib':5}";

  private static final String CHANGED = CONFIG.replace("}", ",'resultPath':'payload.other'}");

  @Test
  void aDeployInTheWaitForAPartGivesTheUploadUpAndTheMessageMakesItsOwn() throws Exception {
    deploy(CONFIG);
    send();
    awaitTheWait();
    assertThat(uploads).containsExactly("start UP1");
    deploy(CHANGED);
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(uploads).containsExactly("start UP1", "give up UP1", "start UP2", "end UP2");
  }

  @Test
  void aStopInTheWaitForAPartGivesTheUploadUp() throws Exception {
    deploy(CONFIG);
    send();
    awaitTheWait();
    engine.shutdown(ShutdownMode.SOFT, Duration.ofSeconds(10));
    assertThat(uploads).containsExactly("start UP1", "give up UP1");
  }

  @Test
  void aStopInARequestGivesTheUploadUpAndTheObjectIsNotUploadedAgain() throws Exception {
    AtomicReference<Thread> stop = new AtomicReference<>();
    beforeTheWait = // the stop has begun by the time the refused part would be waited for
        host -> {
          stop.set(Thread.ofVirtual().start(() -> deploy(CHANGED)));
          long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
          while (System.nanoTime() < end) {
            try {
              host.take("no such message");
              Thread.sleep(5);
            } catch (WaitCancelled stopping) {
              return;
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              return;
            }
          }
        };
    deploy(CONFIG);
    send();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).as("sent on: " + seen("got")).isNotNull();
    stop.get().join();
    assertThat(uploads).containsExactly("start UP1", "give up UP1");
    assertThat(seen("got")).isEmpty();
  }

  @Test
  void aServiceThatDoesNotAnswerThenDoesNotHoldTheDeployUp() throws Exception {
    CountDownLatch answered = new CountDownLatch(1);
    fake.override("DELETE", "/bkt/big", s -> {
      try {
        answered.await(60, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return Answer.status(204, "");
    });
    deploy(CONFIG);
    send();
    awaitTheWait();
    long began = System.nanoTime();
    deploy(CHANGED);
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(Duration.ofNanos(System.nanoTime() - began)).isLessThan(Duration.ofSeconds(25));
    answered.countDown();
  }
}
