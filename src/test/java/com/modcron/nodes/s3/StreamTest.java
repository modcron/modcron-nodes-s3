// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Streams in and out of the S3 node in a real engine, against a real MinIO. */
class StreamTest {
  static TestMinio minio;
  static final int MIB = 1024 * 1024;
  static final Duration LIMIT = Duration.ofSeconds(60);

  @BeforeAll
  static void up() throws Exception {
    minio = TestMinio.start();
  }

  @AfterAll
  static void down() {
    if (minio != null) {
      minio.close();
    }
  }

  /** fire -> generator -stream-> S3 put (key from the stream's message) -> sink "done"; errors to "error". */
  Flows putFlow(String bucket, long bytes, Long failAfter, Map<String, ?> extra) {
    java.util.Map<String, Object> cfg = new java.util.HashMap<>(Map.of("storage", "store", "bucket", bucket, "operation", "put object", "key", "up/{{payload.name}}", "partSizeMib", 5));
    cfg.putAll(extra);
    Map<String, Object> gen = new java.util.HashMap<>();
    gen.put("bytes", bytes);
    if (failAfter != null) {
      gen.put("failAfter", failAfter);
    }
    return new Flows(0)
        .service("store", minio.storage())
        .node("fire", "s3-test-fire", Map.of())
        .node("gen", "s3-test-gen", gen)
        .node("s3", "s3", cfg)
        .wire("fire", "out", "gen")
        .pipe("gen", "stream", "s3", "body")
        .sink("done", "s3", "out")
        .sink("error", "s3", "error")
        .sink("generr", "gen", "error");
  }

  @Test
  void aSmallStreamIsOneRequestAndAnExactPartIsToo() throws Exception {
    String bucket = minio.newBucket();
    for (long size : new long[] {0, 1000, 5L * MIB}) {
      try (Flows f = putFlow(bucket, size, null, Map.of())) {
        f.deploy();
        f.fire("fire", "{\"name\":\"s" + size + "\"}");
        var got = f.await("done", 1, LIMIT).getFirst();
        assertThat(got.payload().path("s3").path("parts").asInt()).as("parts of " + size).isEqualTo(1);
        assertThat(got.payload().path("s3").path("size").asLong()).isEqualTo(size);
      }
      assertThat(minio.size(bucket, "up/s" + size)).isEqualTo(size);
    }
  }

  @Test
  void aLargerStreamGoesUpInPartsAndIsWhole() throws Exception {
    String bucket = minio.newBucket();
    long size = 12L * MIB + 7;
    try (Flows f = putFlow(bucket, size, null, Map.of())) {
      f.deploy();
      f.fire("fire", "{\"name\":\"big\"}");
      var got = f.await("done", 1, LIMIT).getFirst();
      assertThat(got.payload().path("s3").path("parts").asInt()).isEqualTo(3);
      assertThat(got.payload().path("s3").path("etag").asString()).endsWith("-3");
      Thread.sleep(200);
      assertThat(SigV4.Hex.of(SigV4.sha256(minio.get(bucket, "up/big")))).isEqualTo(Flows.GENERATED.get("big"));
    }
    assertThat(minio.size(bucket, "up/big")).isEqualTo(size);
    assertThat(minio.openUploads(bucket)).isEmpty();
  }

  @Test
  void aStreamThatFailsPartWayLeavesNoObjectAndNoOpenUpload() throws Exception {
    String bucket = minio.newBucket();
    try (Flows f = putFlow(bucket, 20L * MIB, 11L * MIB, Map.of())) {
      f.deploy();
      f.fire("fire", "{\"name\":\"broken\"}");
      Thread.sleep(3000);
      // the stream failed whole: no object, and the parts sent so far were given up at the service
      assertThat(minio.size(bucket, "up/broken")).isEqualTo(-1);
      long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (!minio.openUploads(bucket).isEmpty() && System.nanoTime() < end) {
        Thread.sleep(100); // the upload is given up as the failure reaches the node
      }
      assertThat(minio.openUploads(bucket)).isEmpty();
      assertThat(Flows.GOT.stream().filter(g -> g.sink().equals("done"))).isEmpty();
    }
  }

  @Test
  void aStreamIsPutOnlyNotListedOrDeleted() throws Exception {
    String bucket = minio.newBucket();
    try (Flows f = putFlow(bucket, 100, null, Map.of("operation", "delete object"))) {
      f.deploy();
      f.fire("fire", "{\"name\":\"x\"}");
      var got = f.await("error", 1, LIMIT);
      Thread.sleep(300);
      assertThat(Flows.GOT.toString()).contains("A stream can only be put");
    }
  }

  // ---------------------------------------------------------------- get as a stream

  /** fire -> S3 get as a stream -> drain -> sink "drained"; the result message to "result". */
  Flows getFlow(String bucket, String key, boolean gate) {
    return new Flows(0)
        .service("store", minio.storage())
        .node("fire", "s3-test-fire", Map.of())
        .node("s3", "s3", Map.of("storage", "store", "bucket", bucket, "operation", "get object", "key", key, "readAs", "stream", "partSizeMib", 5))
        .node("drain", "s3-test-drain", Map.of("gate", gate))
        .wire("fire", "out", "s3")
        .pipe("s3", "stream", "drain", "in")
        .sink("drained", "drain", "out")
        .sink("result", "s3", "out")
        .sink("error", "s3", "error")
        .sink("ended", "s3", "ended");
  }

  @Test
  void anObjectIsReadAsAStreamInPartsAndArrivesWhole() throws Exception {
    String bucket = minio.newBucket();
    byte[] data = new byte[13 * MIB + 5];
    new java.util.Random(9).nextBytes(data);
    minio.put(bucket, "obj/data.bin", data);
    try (Flows f = getFlow(bucket, "obj/data.bin", false)) {
      f.deploy();
      f.fire("fire", "{}");
      var d = f.await("drained", 1, LIMIT).getFirst();
      assertThat(d.payload().path("bytes").asLong()).isEqualTo(data.length);
      assertThat(d.payload().path("sha256").asString()).isEqualTo(SigV4.Hex.of(SigV4.sha256(data)));
      // the message that starts the stream carries the object's details
      assertThat(d.payload().path("s3").path("size").asLong()).isEqualTo(data.length);
    }
  }

  @Test
  void anEmptyObjectIsAnEmptyStream() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "empty", new byte[0]);
    try (Flows f = getFlow(bucket, "empty", false)) {
      f.deploy();
      f.fire("fire", "{}");
      assertThat(f.await("drained", 1, LIMIT).getFirst().payload().path("bytes").asLong()).isZero();
    }
  }

  @Test
  void anObjectThatChangesWhileItIsReadFailsTheStreamInWords() throws Exception {
    String bucket = minio.newBucket();
    byte[] data = new byte[12 * MIB];
    new java.util.Random(10).nextBytes(data);
    minio.put(bucket, "moving", data);
    try (Flows f = getFlow(bucket, "moving", true)) {
      f.deploy();
      f.fire("fire", "{}");
      assertThat(Flows.reached.await(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      minio.put(bucket, "moving", "replaced".getBytes()); // another version while the reader is held
      Flows.open.countDown();
      Thread.sleep(3000);
      assertThat(Flows.GOT.stream().filter(g -> g.sink().equals("drained"))).as("the drain must not finish as if whole").isEmpty();
      assertThat(Flows.GOT.toString()).contains("changed while it was being read");
    }
  }

  @Test
  void aMissingObjectIsAnErrorAndOpensNoStream() throws Exception {
    String bucket = minio.newBucket();
    try (Flows f = getFlow(bucket, "nothing", false)) {
      f.deploy();
      f.fire("fire", "{}");
      var e = f.await("error", 1, LIMIT).getFirst();
      assertThat(e.error()).isEqualTo("There is no object 'nothing' in the bucket '" + bucket + "'");
    }
  }
}
