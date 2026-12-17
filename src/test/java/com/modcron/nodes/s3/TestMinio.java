// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;

/**
 * A real S3-compatible server for the tests: a MinIO the tests start on the loopback address and
 * stop. MinIO is GNU AGPL v3 software: it is a test tool only, never in a jar and never in this
 * repository; the tests find its binary (they are skipped, with a note, if there is none) from
 * {@code -Dminio.binary=...}, {@code $MODCRON_TEST_MINIO}, or the PATH.
 *
 * <p>The helpers here talk to it with plain JDK HTTP and {@link SigV4}, not through the plugin's
 * own request code, so what a test checks the plugin did is read by another path.
 */
final class TestMinio implements AutoCloseable {
  static final String ACCESS = "modcron-test-access";
  static final String SECRET = "modcron-test-secret-key-0123456789";

  private static final Pattern KEY = Pattern.compile("<Key>([^<]*)</Key>");

  private final Process process;
  private final Path data;
  private final int port;
  private final HttpClient http = HttpClient.newHttpClient();

  private TestMinio(Process process, Path data, int port) {
    this.process = process;
    this.data = data;
    this.port = port;
  }

  /** The binary, or null. */
  static Path binary() {
    List<String> candidates = new ArrayList<>();
    candidates.add(System.getProperty("minio.binary"));
    candidates.add(System.getenv("MODCRON_TEST_MINIO"));
    String path = System.getenv("PATH");
    if (path != null) {
      for (String d : path.split(":")) {
        candidates.add(d + "/minio");
      }
    }
    for (String c : candidates) {
      if (c != null && !c.isBlank() && Files.isExecutable(Paths.get(c))) {
        return Paths.get(c);
      }
    }
    return null;
  }

  /**
   * The binary; when there is none, the test is skipped in words, or fails when
   * MODCRON_TEST_REQUIRE_SERVERS=1 says the real servers must be there.
   */
  static Path requireBinary() {
    Path bin = binary();
    if (bin == null) {
      if ("1".equals(System.getenv("MODCRON_TEST_REQUIRE_SERVERS"))) {
        throw new AssertionError("MODCRON_TEST_MINIO is not set (MODCRON_TEST_REQUIRE_SERVERS=1)");
      }
      Assumptions.abort("No MinIO binary found (set -Dminio.binary or MODCRON_TEST_MINIO): the S3 tests against a real server are skipped");
    }
    return bin;
  }

  /** Starts a server on a free loopback port with an empty data folder; skips the test if there is no binary. */
  static TestMinio start() throws Exception {
    Path bin = requireBinary();
    Path data = Files.createTempDirectory("modcron-minio-");
    int port = free();
    int console = free();
    ProcessBuilder pb =
        new ProcessBuilder(
            bin.toString(), "server", data.toString(), "--address", "127.0.0.1:" + port,
            "--console-address", "127.0.0.1:" + console);
    pb.environment().put("MINIO_ROOT_USER", ACCESS);
    pb.environment().put("MINIO_ROOT_PASSWORD", SECRET);
    pb.environment().put("MINIO_BROWSER", "off");
    pb.environment().put("MINIO_UPDATE", "off");
    pb.redirectErrorStream(true);
    pb.redirectOutput(data.resolveSibling(data.getFileName() + ".log").toFile());
    Process p = pb.start();
    TestMinio m = new TestMinio(p, data, port);
    Instant end = Instant.now().plusSeconds(60);
    while (true) {
      try {
        HttpResponse<Void> r =
            m.http.send(
                HttpRequest.newBuilder(URI.create(m.endpoint() + "/minio/health/ready")).build(),
                HttpResponse.BodyHandlers.discarding());
        if (r.statusCode() == 200) {
          return m;
        }
      } catch (IOException e) {
        // not up yet
      }
      if (!p.isAlive() || Instant.now().isAfter(end)) {
        m.close();
        throw new AssertionError("MinIO did not start (its output is in " + data + ".log)");
      }
      Thread.sleep(100);
    }
  }

  private static int free() throws IOException {
    try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
      return s.getLocalPort();
    }
  }

  String endpoint() {
    return "http://127.0.0.1:" + port;
  }

  S3Storage storage() {
    return storage("path-style");
  }

  S3Storage storage(String addressing) {
    return new S3Storage(endpoint(), "us-east-1", ACCESS, SECRET, null, addressing, null, true);
  }

  String newBucket() throws Exception {
    String b = "t" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    HttpResponse<byte[]> r = raw("PUT", "/" + b, "", new byte[0]);
    for (int i = 0; i < 100 && r.statusCode() == 503; i++) { // just up, and not yet ready for buckets
      Thread.sleep(200);
      r = raw("PUT", "/" + b, "", new byte[0]);
    }
    if (r.statusCode() != 200) {
      throw new AssertionError("Could not make the bucket " + b + ": " + r.statusCode() + " " + new String(r.body()));
    }
    return b;
  }

  /** One signed request made without the plugin's own code. */
  HttpResponse<byte[]> raw(String method, String path, String query, byte[] body) throws Exception {
    return raw(method, path, query, body, Map.of());
  }

  HttpResponse<byte[]> raw(String method, String path, String query, byte[] body, Map<String, String> extra)
      throws Exception {
    Instant at = Instant.now();
    String hash = SigV4.Hex.of(SigV4.sha256(body));
    Map<String, String> h = new LinkedHashMap<>();
    h.put("host", "127.0.0.1:" + port);
    h.put("x-amz-content-sha256", hash);
    h.put("x-amz-date", SigV4.STAMP.format(at));
    SigV4.Signed s =
        SigV4.sign(method, path, query, h, hash, new SigV4.Credentials(ACCESS, SECRET, null), "us-east-1", "s3", at);
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create(endpoint() + path + (query.isEmpty() ? "" : "?" + query)))
            .method(method, body.length == 0 ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body))
            .header("x-amz-content-sha256", hash)
            .header("x-amz-date", SigV4.STAMP.format(at))
            .header("Authorization", s.authorization());
    extra.forEach(b::header);
    return http.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
  }

  void put(String bucket, String key, byte[] body) throws Exception {
    HttpResponse<byte[]> r = raw("PUT", "/" + bucket + "/" + SigV4.encode(key, true), "", body);
    if (r.statusCode() != 200) {
      throw new AssertionError("PUT " + key + ": " + r.statusCode() + " " + new String(r.body()));
    }
  }

  /**
   * Puts a file as an object, read from the disk as it is sent (never held whole: a small-heap test
   * stores objects as large as its heap allows a node to read).
   */
  void putFile(String bucket, String key, Path file) throws Exception {
    String path = "/" + bucket + "/" + SigV4.encode(key, true);
    Instant at = Instant.now();
    String hash = "UNSIGNED-PAYLOAD";
    Map<String, String> h = new LinkedHashMap<>();
    h.put("host", "127.0.0.1:" + port);
    h.put("x-amz-content-sha256", hash);
    h.put("x-amz-date", SigV4.STAMP.format(at));
    SigV4.Signed s =
        SigV4.sign("PUT", path, "", h, hash, new SigV4.Credentials(ACCESS, SECRET, null), "us-east-1", "s3", at);
    HttpRequest r =
        HttpRequest.newBuilder(URI.create(endpoint() + path))
            .PUT(HttpRequest.BodyPublishers.ofFile(file))
            .header("x-amz-content-sha256", hash)
            .header("x-amz-date", SigV4.STAMP.format(at))
            .header("Authorization", s.authorization())
            .build();
    HttpResponse<String> a = http.send(r, HttpResponse.BodyHandlers.ofString());
    if (a.statusCode() != 200) {
      throw new AssertionError("PUT " + key + ": " + a.statusCode() + " " + a.body());
    }
  }

  /** The object's bytes, or null if there is none. */
  byte[] get(String bucket, String key) throws Exception {
    HttpResponse<byte[]> r = raw("GET", "/" + bucket + "/" + SigV4.encode(key, true), "", new byte[0]);
    return r.statusCode() == 200 ? r.body() : null;
  }

  /** The size of the object, -1 if there is none. */
  long size(String bucket, String key) throws Exception {
    HttpResponse<byte[]> r = raw("HEAD", "/" + bucket + "/" + SigV4.encode(key, true), "", new byte[0]);
    return r.statusCode() == 200 ? r.headers().firstValueAsLong("content-length").orElse(-1) : -1;
  }

  /** The ETag of the object, null if none. */
  String etag(String bucket, String key) throws Exception {
    HttpResponse<byte[]> r = raw("HEAD", "/" + bucket + "/" + SigV4.encode(key, true), "", new byte[0]);
    return r.statusCode() == 200 ? r.headers().firstValue("etag").orElse(null) : null;
  }

  /** The keys in the bucket (up to 1000), in order. */
  List<String> keys(String bucket) throws Exception {
    HttpResponse<byte[]> r = raw("GET", "/" + bucket, "list-type=2", new byte[0]);
    List<String> keys = new ArrayList<>();
    Matcher m = KEY.matcher(new String(r.body(), StandardCharsets.UTF_8));
    while (m.find()) {
      keys.add(m.group(1));
    }
    return keys;
  }

  /** The multipart uploads still open in the bucket: their keys. */
  List<String> openUploads(String bucket) throws Exception {
    HttpResponse<byte[]> r = raw("GET", "/" + bucket, "uploads=", new byte[0]);
    List<String> keys = new ArrayList<>();
    Matcher m = KEY.matcher(new String(r.body(), StandardCharsets.UTF_8));
    while (m.find()) {
      keys.add(m.group(1));
    }
    return keys;
  }

  @Override
  public void close() {
    process.destroy();
    try {
      if (!process.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)) {
        process.destroyForcibly().waitFor();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    try (var walk = Files.walk(data)) {
      walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
      Files.deleteIfExists(data.resolveSibling(data.getFileName() + ".log"));
    } catch (IOException e) {
      // a temp folder left behind is not a test failure
    }
  }
}
