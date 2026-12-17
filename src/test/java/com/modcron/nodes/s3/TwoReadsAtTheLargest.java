// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * The work of {@link LargestReadTest}, run in a JVM of its own at the smallest server's heap, on
 * the image's collector, in a real engine with the memory shares a server has at that heap, against
 * a real MinIO: two S3 nodes at once read two objects of the size given (in MB, the first argument,
 * or {@code share}: the working memory a server at this heap gives its nodes)
 * into attachments, with Largest object at the most the node takes; then two read them as streams,
 * with Part size at the most the node takes, so each object is asked for in one part. Each read
 * must end in its result (the whole object) or in words on an error output, and nothing may end
 * the JVM.
 *
 * <p>With a second argument {@code one}, one node reads one object, alone, the same two ways.
 *
 * <p>Prints one line per read and exits 0 when every read ended so, 1 when not, 77 when there is no
 * MinIO binary; a JVM that ran out of memory exits 3.
 */
public final class TwoReadsAtTheLargest {
  private TwoReadsAtTheLargest() {}

  /** The objects read at once, one by each node. */
  private static List<String> names = List.of("a", "b");

  public static void main(String[] args) throws Exception {
    com.modcron.testing.ServerJvm.requireImageCollector();
    long size;
    if (args[0].equals("share")) {
      try (Flows f = Flows.asServer()) {
        size = f.workBytes; // the working memory a server at this heap gives its nodes
      }
    } else {
      size = Long.parseLong(args[0]) << 20;
    }
    if (args.length > 1 && args[1].equals("one")) {
      names = List.of("a");
    }
    TestMinio minio;
    try {
      minio = TestMinio.start();
    } catch (org.opentest4j.TestAbortedException e) {
      System.out.println("SKIPPED: " + e.getMessage());
      System.exit(77);
      return;
    }
    boolean ok = true;
    try (minio) {
      String bucket = minio.newBucket();
      Map<String, String> sent = new java.util.HashMap<>();
      for (String n : names) {
        // written to a file and sent from it, so this JVM never holds an object itself
        java.nio.file.Path file = java.nio.file.Files.createTempFile("s3-largest-", ".bin");
        try {
          java.security.MessageDigest d = SigV4.digest();
          byte[] block = new byte[64 * 1024];
          java.util.Random random = new java.util.Random(n.hashCode());
          try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(file)) {
            for (long left = size; left > 0; left -= block.length) {
              random.nextBytes(block);
              int len = (int) Math.min(block.length, left);
              out.write(block, 0, len);
              d.update(block, 0, len);
            }
          }
          minio.putFile(bucket, "big/" + n, file);
          sent.put(n, SigV4.Hex.of(d.digest()));
        } finally {
          java.nio.file.Files.deleteIfExists(file);
        }
      }
      System.out.println("Stored " + names.size() + " object(s) of " + (size >> 20) + " MB");
      ok &= intoAttachments(minio, bucket, size);
      ok &= asStreams(minio, bucket, size, sent);
    }
    System.exit(ok ? 0 : 1);
  }

  /** Two reads at once into attachments, Largest object at its most. */
  private static boolean intoAttachments(TestMinio minio, String bucket, long size) throws Exception {
    boolean ok = true;
    try (Flows f = Flows.asServer()) {
      System.out.println(
          "Heap " + (Runtime.getRuntime().maxMemory() >> 20) + " MB, working memory "
              + (f.workBytes >> 20) + " MB; " + names.size() + " object(s) of " + (size >> 20) + " MB at once");
      f.service("store", minio.storage()).node("fire", "s3-test-fire", Map.of());
      for (String n : names) {
        f.node("get-" + n, "s3", Map.of("storage", "store", "bucket", bucket, "operation", "get object", "key", "big/" + n, "largestMib", S3.MAX_LARGEST_MIB))
            .wire("fire", "out", "get-" + n)
            .sink("got-" + n, "get-" + n, "out")
            .sink("err-" + n, "get-" + n, "error");
      }
      f.deploy();
      f.fire("fire", "{}");
      for (String n : names) {
        Flows.Got g = ended(f, List.of("got-" + n, "err-" + n));
        boolean whole = g.error() == null && g.attachments().getOrDefault(n, -1L) == size;
        boolean words = g.error() != null && !g.error().isBlank();
        System.out.println(
            "Attachment " + n + ": " + (g.error() == null ? "the whole object (" + g.attachments() + ")" : "in words: " + g.error()));
        ok &= whole || words;
      }
    }
    return ok;
  }

  /** Two reads at once as streams, Part size at its most (the whole object in one part). */
  private static boolean asStreams(TestMinio minio, String bucket, long size, Map<String, String> sent) throws Exception {
    boolean ok = true;
    try (Flows f = Flows.asServer()) {
      f.service("store", minio.storage()).node("fire", "s3-test-fire", Map.of());
      for (String n : names) {
        f.node("get-" + n, "s3", Map.of("storage", "store", "bucket", bucket, "operation", "get object", "key", "big/" + n, "readAs", "stream", "partSizeMib", S3.MAX_PART_MIB))
            .node("drain-" + n, "s3-test-drain", Map.of())
            .wire("fire", "out", "get-" + n)
            .pipe("get-" + n, "stream", "drain-" + n, "in")
            .sink("drained-" + n, "drain-" + n, "out")
            .sink("derr-" + n, "drain-" + n, "error")
            .sink("gerr-" + n, "get-" + n, "error");
      }
      f.deploy();
      f.fire("fire", "{}");
      for (String n : names) {
        Flows.Got g = ended(f, List.of("drained-" + n, "derr-" + n, "gerr-" + n));
        boolean whole =
            g.error() == null
                && g.payload().path("bytes").asLong() == size
                && g.payload().path("sha256").asString().equals(sent.get(n));
        boolean words = g.error() != null && !g.error().isBlank();
        System.out.println(
            "Stream " + n + ": " + (g.error() == null ? g.payload().path("bytes").asLong() + " bytes, the same as stored: " + whole : "in words: " + g.error()));
        ok &= whole || words;
      }
    }
    return ok;
  }

  /** The first message that reached one of these sinks, waited for at most five minutes. */
  private static Flows.Got ended(Flows f, List<String> sinks) throws InterruptedException {
    long end = System.nanoTime() + Duration.ofMinutes(5).toNanos();
    while (System.nanoTime() < end) {
      for (Flows.Got g : Flows.GOT) {
        if (sinks.contains(g.sink())) {
          return g;
        }
      }
      Thread.sleep(25);
    }
    throw new AssertionError("Nothing reached " + sinks + " in 5 minutes; all that arrived: " + Flows.GOT);
  }
}
