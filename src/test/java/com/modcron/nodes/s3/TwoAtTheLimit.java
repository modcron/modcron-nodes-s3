// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.time.Duration;
import java.util.Map;

/**
 * The limit test's work, run by {@link LimitTest} in a JVM of its own at 128 MB, the smallest
 * server, in a real engine whose working memory is sized as a server sizes it, against a real
 * MinIO: two streams of 2 GiB at once are put (generator, then S3 put through its stream input),
 * and the two objects are read back at once (S3 get as a stream, then a drain). Every byte must
 * arrive in each, with the SHA-256 the generator made, and nothing may end the JVM.
 *
 * <p>Exits 0 when all that holds, 1 when not, 77 when there is no MinIO binary.
 */
public final class TwoAtTheLimit {
  static final long SIZE = Long.getLong("s3.limit.bytes", 2L << 30);

  private TwoAtTheLimit() {}

  public static void main(String[] args) throws Exception {
    System.out.println("Heap: " + (Runtime.getRuntime().maxMemory() >> 20) + " MB");
    TestMinio minio;
    try {
      minio = TestMinio.start();
    } catch (org.opentest4j.TestAbortedException e) {
      System.out.println("SKIPPED: " + e.getMessage());
      System.exit(77);
      return;
    }
    boolean ok = false;
    try (minio) {
      String bucket = minio.newBucket();
      long work = Math.max(32L << 20, Runtime.getRuntime().maxMemory() / 4) / 2;
      System.out.println("Working memory: " + (work >> 20) + " MiB; each stream " + (SIZE >> 20) + " MiB");
      long t0 = System.nanoTime();
      Map<String, String> sent = new java.util.HashMap<>();
      try (Flows up = new Flows(work)) {
        up.service("store", minio.storage());
        for (String n : new String[] {"a", "b"}) {
          up.node("fire-" + n, "s3-test-fire", Map.of())
              .node("gen-" + n, "s3-test-gen", Map.of("bytes", SIZE))
              .node("put-" + n, "s3", Map.of("storage", "store", "bucket", bucket, "operation", "put object", "key", "big/{{payload.name}}"))
              .wire("fire-" + n, "out", "gen-" + n)
              .pipe("gen-" + n, "stream", "put-" + n, "body")
              .sink("done-" + n, "put-" + n, "out")
              .sink("err-" + n, "put-" + n, "error");
        }
        up.deploy();
        up.fire("fire-a", "{\"name\":\"a\"}");
        up.fire("fire-b", "{\"name\":\"b\"}"); // the two streams run at once
        up.await("done-a", 1, Duration.ofMinutes(20));
        up.await("done-b", 1, Duration.ofMinutes(20));
        System.out.println("Put " + Flows.GOT.size() + " results in " + (System.nanoTime() - t0) / 1_000_000_000 + " s");
        sent.putAll(Flows.GENERATED);
      }
      boolean sizes = minio.size(bucket, "big/a") == SIZE && minio.size(bucket, "big/b") == SIZE;
      System.out.println("Object size ok: " + sizes);
      // read back, twice at once (the same object twice: two streams through the node)
      long t1 = System.nanoTime();
      boolean hashes = true;
      try (Flows down = new Flows(work)) {
        down.service("store", minio.storage()).node("fire", "s3-test-fire", Map.of());
        for (String n : new String[] {"a", "b"}) {
          down.node("get-" + n, "s3", Map.of("storage", "store", "bucket", bucket, "operation", "get object", "key", "big/" + n, "readAs", "stream"))
              .node("drain-" + n, "s3-test-drain", Map.of())
              .wire("fire", "out", "get-" + n)
              .pipe("get-" + n, "stream", "drain-" + n, "in")
              .sink("drained-" + n, "drain-" + n, "out")
              .sink("gerr-" + n, "get-" + n, "error");
        }
        down.deploy();
        down.fire("fire", "{}");
        for (String n : new String[] {"a", "b"}) {
          var d = down.await("drained-" + n, 1, Duration.ofMinutes(20)).getFirst();
          boolean same = d.payload().path("bytes").asLong() == SIZE && d.payload().path("sha256").asString().equals(sent.get(n));
          System.out.println("Read back " + n + ": " + d.payload().path("bytes").asLong() + " bytes, same as sent: " + same);
          hashes &= same;
        }
        System.out.println("Read in " + (System.nanoTime() - t1) / 1_000_000_000 + " s");
      }
      ok = sizes && hashes;
    }
    System.exit(ok ? 0 : 1);
  }
}
