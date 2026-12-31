// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The S3 node against a real S3-compatible server (MinIO, started by the test). */
class MinioTest {
  static TestMinio minio;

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

  static NodeHarness.Builder node(String bucket, Map<String, ?> config) {
    return node(minio.storage(), bucket, config);
  }

  static NodeHarness.Builder node(S3Storage storage, String bucket, Map<String, ?> config) {
    Map<String, Object> c = new HashMap<>();
    c.put("storage", "store");
    c.put("bucket", bucket);
    c.putAll(config);
    return NodeHarness.of(S3.class).config(c).service("store", storage);
  }

  static JsonNode result(Message m) {
    return m.payload().path("s3");
  }

  static byte[] bytes(int n, long seed) {
    byte[] b = new byte[n];
    new Random(seed).nextBytes(b);
    return b;
  }

  // guards a stored web page taken for a proxy's maintenance page
  @Test
  void aStoredWebPageIsReadAsTheObjectWithoutAWarning() throws Exception {
    String bucket = minio.newBucket();
    String html = "<!DOCTYPE html><html><body>stored</body></html>";
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "p.html", "text", html, "contentType", "text/html")).start()) {
      h.send("{}");
      h.next("out");
    }
    for (Map<String, String> way : java.util.List.of(
        Map.of("operation", "get object"), Map.of("operation", "head object"))) {
      Map<String, Object> config = new HashMap<>(way);
      config.put("key", "p.html");
      try (NodeHarness h = node(bucket, config).start()) {
        h.send("{}");
        h.next("out");
        assertThat(h.log().toString()).doesNotContain("check that this is the object");
      }
    }
    Map<String, Object> in = Map.of("storage", "store", "bucket", bucket, "detect", "key order", "start", "every object first", "download", true);
    try (NodeHarness h = NodeHarness.of(S3InTest.TestIn.class).config(in).service("store", minio.storage()).start()) {
      Rounds.advance(h, java.time.Duration.ofSeconds(60));
      assertThat(h.next("out").attachments().get("p.html").copyBytes()).isEqualTo(html.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
  }

  // ---------------------------------------------------------------- put and get

  @Test
  void anAttachmentIsPutAndReadBackWhole() throws Exception {
    String bucket = minio.newBucket();
    byte[] data = bytes(300_000, 1);
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "in/{{payload.name}}.bin", "contentType", "application/x-test", "metadata", Map.of("origin", "{{payload.name}}"))).start()) {
      h.send(h.message("{\"name\":\"first\"}").withAttachment("data", "application/octet-stream", data));
      JsonNode r = result(h.next("out"));
      assertThat(r.path("bucket").asString()).isEqualTo(bucket);
      assertThat(r.path("key").asString()).isEqualTo("in/first.bin");
      assertThat(r.path("size").asLong()).isEqualTo(300_000);
      assertThat(r.path("etag").asString()).isNotBlank();
    }
    assertThat(minio.get(bucket, "in/first.bin")).isEqualTo(data);
    try (NodeHarness h = node(bucket, Map.of("operation", "get object", "key", "in/first.bin")).start()) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(m.attachments().get("first.bin").copyBytes()).isEqualTo(data);
      assertThat(result(m).path("size").asLong()).isEqualTo(300_000);
      assertThat(result(m).path("contentType").asString()).isEqualTo("application/x-test");
      assertThat(result(m).path("metadata").path("origin").asString()).isEqualTo("first");
    }
  }

  @Test
  void aTextIsPutAsUtf8WithKeysThatNeedEncoding() throws Exception {
    String bucket = minio.newBucket();
    String key = "weird name/ü €+&=?~*'()/a b.txt";
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", key, "text", "héllo {{payload.n}}")).start()) {
      h.send("{\"n\":7}");
      assertThat(result(h.next("out")).path("size").asLong()).isEqualTo("héllo 7".getBytes(StandardCharsets.UTF_8).length);
    }
    assertThat(new String(minio.get(bucket, key), StandardCharsets.UTF_8)).isEqualTo("héllo 7");
    try (NodeHarness h = node(bucket, Map.of("operation", "list objects")).start()) {
      h.send("{}");
      assertThat(result(h.next("out")).path("objects").get(0).path("key").asString()).isEqualTo(key);
    }
  }

  @Test
  void anEmptyObjectIsPut() throws Exception {
    String bucket = minio.newBucket();
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "empty", "attachment", "e")).start()) {
      h.send(h.message("{}").withAttachment("e", "text/plain", new byte[0]));
      assertThat(result(h.next("out")).path("size").asLong()).isZero();
    }
    assertThat(minio.size(bucket, "empty")).isZero();
  }

  @Test
  void onlyIfNewRefusesToReplaceInWords() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "k", "old".getBytes());
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "k", "text", "new", "onlyIfNew", true)).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("There is already an object 'k' in the bucket '" + bucket + "'").contains("nothing was stored");
    }
    assertThat(new String(minio.get(bucket, "k"))).isEqualTo("old");
  }

  @Test
  void aLargeAttachmentGoesUpInPartsAndIsWhole() throws Exception {
    String bucket = minio.newBucket();
    byte[] data = bytes(17 * 1024 * 1024 + 123, 2);
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "big.bin", "multipartFromMib", 5, "partSizeMib", 5)).start()) {
      h.send(h.message("{}").withAttachment("data", "application/octet-stream", data));
      JsonNode r = result(h.next("out"));
      assertThat(r.path("parts").asInt()).isEqualTo(4);
      assertThat(r.path("size").asLong()).isEqualTo(data.length);
      assertThat(r.path("etag").asString()).endsWith("-4");
    }
    assertThat(minio.get(bucket, "big.bin")).isEqualTo(data);
    assertThat(minio.openUploads(bucket)).isEmpty();
  }

  @Test
  void aMissingAttachmentOrKeyIsAnErrorInWords() throws Exception {
    String bucket = minio.newBucket();
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "k", "attachment", "nope")).start()) {
      h.send(h.message("{}").withAttachment("data", "text/plain", new byte[] {1}));
      assertThat(h.nextError().error().what()).isEqualTo("The Modcron message has no attachment named 'nope' (it has: data)");
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "{{payload.k}}", "text", "x")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("There is no key");
    }
  }

  @Test
  void anObjectOverTheLimitIsRefusedInWordsAndNotRead() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "big", bytes(2 * 1024 * 1024, 3));
    try (NodeHarness h = node(bucket, Map.of("operation", "get object", "key", "big", "largestMib", 1)).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("is larger than Largest object (1 MB)").contains("read it as a stream");
    }
  }

  // ---------------------------------------------------------------- head, delete, copy, list

  @Test
  void headSaysWhatTheObjectIsAndAMissingOneIsAnErrorOrAResult() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "a/b.txt", "12345".getBytes());
    try (NodeHarness h = node(bucket, Map.of("operation", "head object", "key", "a/b.txt")).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("exists").asBoolean()).isTrue();
      assertThat(r.path("size").asLong()).isEqualTo(5);
      assertThat(r.path("etag").asString()).isNotBlank();
      assertThat(r.path("lastModified").asString()).isNotBlank();
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "head object", "key", "nothing")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no object 'nothing' in the bucket '" + bucket + "'");
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "head object", "key", "nothing", "missingIsNormal", true)).start()) {
      h.send("{}");
      assertThat(result(h.next("out")).path("exists").asBoolean()).isFalse();
    }
  }

  @Test
  void aMissingBucketIsSaidAsSuch() throws Exception {
    try (NodeHarness h = node("no-such-bucket-here", Map.of("operation", "get object", "key", "k")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("no-such-bucket-here");
    }
  }

  @Test
  void deleteRemovesTheObjectAndDeletingWhatIsGoneIsNotAnError() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "d", "x".getBytes());
    try (NodeHarness h = node(bucket, Map.of("operation", "delete object", "key", "d")).start()) {
      h.send("{}");
      assertThat(result(h.next("out")).path("deleted").asBoolean()).isTrue();
      h.send("{}");
      assertThat(result(h.next("out")).path("deleted").asBoolean()).isTrue();
    }
    assertThat(minio.size(bucket, "d")).isEqualTo(-1);
  }

  @Test
  void copyMakesTheObjectUnderAnotherKeyAndAMissingSourceIsSaid() throws Exception {
    String bucket = minio.newBucket();
    String other = minio.newBucket();
    byte[] data = bytes(5000, 4);
    minio.put(bucket, "src/one", data);
    try (NodeHarness h = node(other, Map.of("operation", "copy object", "key", "copy/one", "sourceBucket", bucket, "sourceKey", "src/one")).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("etag").asString()).isNotBlank();
      assertThat(r.path("sourceKey").asString()).isEqualTo("src/one");
    }
    assertThat(minio.get(other, "copy/one")).isEqualTo(data);
    try (NodeHarness h = node(other, Map.of("operation", "copy object", "key", "x", "sourceBucket", bucket, "sourceKey", "gone")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no object 'gone' in the bucket '" + bucket + "'");
    }
  }

  @Test
  void aListFollowsThePagesUpToTheLimitAndSaysWhereToCarryOn() throws Exception {
    String bucket = minio.newBucket();
    for (int i = 0; i < 1250; i++) {
      minio.put(bucket, String.format("many/%05d", i), new byte[] {1});
    }
    minio.put(bucket, "other/x", new byte[] {1});
    try (NodeHarness h = node(bucket, Map.of("operation", "list objects", "prefix", "many/", "mostObjects", 1100)).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("count").asInt()).isEqualTo(1100);
      assertThat(r.path("truncated").asBoolean()).isTrue();
      assertThat(r.path("objects").get(0).path("key").asString()).isEqualTo("many/00000");
      assertThat(r.path("objects").get(1099).path("key").asString()).isEqualTo("many/01099");
      assertThat(r.path("nextAfter").asString()).isEqualTo("many/01099");
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "list objects", "prefix", "many/", "startAfter", "many/01099")).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("count").asInt()).isEqualTo(150);
      assertThat(r.path("truncated").asBoolean()).isFalse();
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "list objects", "delimiter", "/")).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("count").asInt()).isZero();
      assertThat(r.path("prefixes")).extracting(JsonNode::asString).containsExactly("many/", "other/");
    }
  }

  // ---------------------------------------------------------------- presigned addresses

  @Test
  void aPresignedAddressLetsSomeoneWithoutAKeyGetAndPut() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "shared/a b.txt", "shared text".getBytes());
    HttpClient web = HttpClient.newHttpClient();
    try (NodeHarness h = node(bucket, Map.of("operation", "presigned URL", "key", "shared/a b.txt", "expiresSeconds", 120)).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("expiresInSeconds").asLong()).isEqualTo(120);
      String url = r.path("url").asString();
      assertThat(url).doesNotContain(TestMinio.SECRET);
      HttpResponse<String> got = web.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
      assertThat(got.statusCode()).isEqualTo(200);
      assertThat(got.body()).isEqualTo("shared text");
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "presigned URL", "key", "up/new.txt", "method", "PUT")).start()) {
      h.send("{}");
      String url = result(h.next("out")).path("url").asString();
      HttpResponse<String> put = web.send(HttpRequest.newBuilder(URI.create(url)).PUT(HttpRequest.BodyPublishers.ofString("uploaded")).build(), HttpResponse.BodyHandlers.ofString());
      assertThat(put.statusCode()).isEqualTo(200);
    }
    assertThat(new String(minio.get(bucket, "up/new.txt"))).isEqualTo("uploaded");
    try (NodeHarness h = node(bucket, Map.of("operation", "presigned URL", "key", "shared/a b.txt", "expiresSeconds", 1)).start()) {
      h.send("{}");
      String url = result(h.next("out")).path("url").asString();
      Thread.sleep(2500);
      HttpResponse<String> late = web.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
      assertThat(late.statusCode()).isEqualTo(403);
    }
  }

  // ---------------------------------------------------------------- refusals in words

  @Test
  void aWrongSecretKeyIsARefusedSignInInWordsAndNeverShowsTheKey() throws Exception {
    String bucket = minio.newBucket();
    S3Storage wrong = new S3Storage(minio.endpoint(), "us-east-1", TestMinio.ACCESS, "not-the-secret-key-at-all", null, "path-style", null, true);
    try (NodeHarness h = node(wrong, bucket, Map.of("operation", "get object", "key", "k")).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("S3 answered 403 SignatureDoesNotMatch").contains("check them in the S3 storage service");
      assertThat(what).doesNotContain("not-the-secret-key-at-all");
      assertThat(h.log().toString()).doesNotContain("not-the-secret-key-at-all");
    }
    S3Storage unknown = new S3Storage(minio.endpoint(), "us-east-1", "nobody-knows-me", "whatever-secret-key", null, "path-style", null, true);
    try (NodeHarness h = node(unknown, bucket, Map.of("operation", "get object", "key", "k")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("InvalidAccessKeyId").contains("does not know this access key");
    }
  }

  @Test
  void aKeyAnAddressCannotCarryIsRefusedInWordsBeforeAnythingIsSent() throws Exception {
    String bucket = minio.newBucket();
    for (String key : new String[] {"a/../b", "/lead", "back\\slash", "a/./b"}) {
      try (NodeHarness h = node(bucket, Map.of("operation", "get object", "key", "{{payload.k}}")).start()) {
        h.send(h.message("{\"k\":" + tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(key) + "}"));
        assertThat(h.nextError().error().what()).as(key).startsWith("The key '").contains("address cannot carry");
      }
    }
  }

  // ---------------------------------------------------------------- simulate

  @Test
  void simulatingChangesNothingAndReadsLessThanARealRun() throws Exception {
    String bucket = minio.newBucket();
    minio.put(bucket, "keep", "keep this text, it is long enough to be cut in a preview".repeat(10).getBytes());
    try (NodeHarness h = node(bucket, Map.of("operation", "put object", "key", "never", "text", "x")).simulating(true).start()) {
      h.send("{}");
      JsonNode r = result(h.next("out"));
      assertThat(r.path("simulated").asBoolean()).isTrue();
      assertThat(h.log().toString()).contains("would put 1 byte as 'never'");
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "delete object", "key", "keep")).simulating(true).start()) {
      h.send("{}");
      assertThat(result(h.next("out")).path("wouldDelete").asBoolean()).isTrue();
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "copy object", "key", "copied", "sourceKey", "keep")).simulating(true).start()) {
      h.send("{}");
      assertThat(result(h.next("out")).path("simulated").asBoolean()).isTrue();
    }
    try (NodeHarness h = node(bucket, Map.of("operation", "get object", "key", "keep")).simulating(true).start()) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(result(m).path("start").asString()).hasSize(200);
      assertThat(m.attachments()).isEmpty();
    }
    assertThat(minio.keys(bucket)).containsExactly("keep");
  }

  // ---------------------------------------------------------------- the same on virtual-hosted addresses

  @Test
  void theBucketGoesInThePathForPathStyleAndInTheHostForVirtualHosted() throws Exception {
    String bucket = minio.newBucket();
    Addressing.Target path = target(minio.storage("path-style"), bucket, "a b/c");
    assertThat(path.base()).isEqualTo(minio.endpoint());
    assertThat(path.path()).isEqualTo("/" + bucket + "/a%20b/c");
    Addressing.Target virtual = target(minio.storage("virtual-hosted"), bucket, "a b/c");
    assertThat(virtual.base()).isEqualTo("http://" + bucket + ".127.0.0.1:" + minio.endpoint().substring(minio.endpoint().lastIndexOf(':') + 1));
    assertThat(virtual.path()).isEqualTo("/a%20b/c");
    assertThat(virtual.hostHeader()).startsWith(bucket + ".127.0.0.1:");
    Addressing.Target aws = target(new S3Storage("", "eu-west-1", "a", "s", null, "automatic", null, true), "my-bucket", "k");
    assertThat(aws.base()).isEqualTo("https://my-bucket.s3.eu-west-1.amazonaws.com");
    assertThat(aws.hostHeader()).isEqualTo("my-bucket.s3.eu-west-1.amazonaws.com");
    Addressing.Target dotted = target(new S3Storage("", "eu-west-1", "a", "s", null, "automatic", null, true), "my.bucket", "k");
    assertThat(dotted.base()).isEqualTo("https://s3.eu-west-1.amazonaws.com");
    assertThat(dotted.path()).isEqualTo("/my.bucket/k");
    Addressing.Target custom = target(new S3Storage("https://minio.example.com:9000/s3/", "us-east-1", "a", "s", null, "automatic", null, true), "b-1", "k");
    assertThat(custom.base()).isEqualTo("https://minio.example.com:9000/s3");
    assertThat(custom.canonicalPath()).isEqualTo("/s3/b-1/k");
    assertThat(custom.hostHeader()).isEqualTo("minio.example.com:9000");
  }

  static Addressing.Target target(S3Storage s, String bucket, String key) throws Exception {
    return Addressing.of(s, "store").target(bucket, key);
  }
}
