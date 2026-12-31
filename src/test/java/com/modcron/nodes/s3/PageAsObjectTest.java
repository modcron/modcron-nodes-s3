// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.FakeService;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A web page answered with 200 in the service's place is not taken as the object. */
class PageAsObjectTest {
  private static final String PAGE = "<!DOCTYPE html><html><body>Back soon</body></html>";

  FakeService fake;

  @BeforeEach
  void up() throws Exception {
    fake = FakeService.start();
  }

  @AfterEach
  void down() {
    fake.close();
  }

  NodeHarness.Builder node(Map<String, ?> config) {
    Map<String, Object> c = new HashMap<>();
    c.put("storage", "store");
    c.put("bucket", "bkt");
    c.put("key", "k.html");
    c.putAll(config);
    return NodeHarness.of(S3.class)
        .config(c)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true));
  }

  static FakeService.Answer page() {
    return FakeService.Answer.status(200, PAGE).header("Content-Type", "text/html; charset=utf-8");
  }

  private String refusal(Map<String, ?> config) {
    try (NodeHarness h = node(config).start()) {
      h.send("{}");
      return h.nextError().error().what();
    }
  }

  @Test
  void getRefusesAPageWithNoEtag() {
    fake.on("GET", "/bkt/k.html", s -> page());
    assertThat(refusal(Map.of("operation", "get object"))).contains("answered with a web page, not the object");
  }

  @Test
  void headObjectRefusesAPageWithNoEtag() {
    fake.on("HEAD", "/bkt/k.html", s -> page());
    assertThat(refusal(Map.of("operation", "head object"))).contains("answered with a web page, not the object");
  }

  @Test
  void getAsAStreamRefusesAPageAnsweredToTheHead() {
    fake.on("HEAD", "/bkt/k.html", s -> page());
    fake.on("GET", "/bkt/k.html", s -> page());
    assertThat(refusal(Map.of("operation", "get object", "readAs", S3.AS_STREAM)))
        .contains("answered with a web page, not the object");
  }

  @Test
  void anObjectThatIsNotAPageAndHasNoEtagIsRefusedToo() {
    fake.on("GET", "/bkt/k.html", s -> FakeService.Answer.status(200, "busy").header("Content-Type", "text/plain"));
    assertThat(refusal(Map.of("operation", "get object"))).contains("something that is not the object");
  }

  @Test
  void aStoredWebPageIsStillRead() throws Exception {
    fake.on("GET", "/bkt/k.html", s -> page().header("ETag", "\"abc-3\"").header("x-amz-request-id", "R1"));
    try (NodeHarness h = node(Map.of("operation", "get object")).start()) {
      h.send("{}");
      assertThat(h.next("out").attachments().get("k.html").copyBytes()).hasSize(PAGE.length());
    }
  }

  @Test
  void aWebPageWithAnEtagAndNoMarkOfS3IsReadWithAWarning() throws Exception {
    fake.on("GET", "/bkt/k.html", s -> page().header("ETag", "\"abc\""));
    try (NodeHarness h = node(Map.of("operation", "get object")).start()) {
      h.send("{}");
      assertThat(h.next("out").attachments().get("k.html").copyBytes()).hasSize(PAGE.length());
      assertThat(h.log().toString()).contains("check that this is the object");
    }
  }

  private NodeHarness in(ListFeed feed) {
    fake.on("GET", "/bkt", feed::answer);
    Map<String, Object> c = Map.of("storage", "store", "bucket", "bkt", "detect", "key order", "start", "every object first", "download", true);
    return NodeHarness.of(S3InTest.TestIn.class)
        .config(c)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
        .start();
  }

  private void downloadRefusedThenSent(FakeService.Answer wrong, String words) {
    ListFeed feed = new ListFeed();
    feed.add("a", 1_700_000_000_000L, "e-a");
    fake.on("GET", "/bkt/a", s -> wrong);
    try (NodeHarness h = in(feed)) {
      for (int i = 0; i < 8; i++) {
        Rounds.advance(h, java.time.Duration.ofMinutes(20));
      }
      assertThat(h.received("out")).isEmpty();
      assertThat(h.alarm()).isNotNull();
      assertThat(h.alarm().text()).contains(words);
      // the object was not marked as seen: once the service answers with it, it is sent
      fake.clearOverrides();
      fake.on("GET", "/bkt", feed::answer);
      fake.override("GET", "/bkt/a", s -> FakeService.Answer.status(200, "the object").header("ETag", "\"e-a\""));
      Rounds.advance(h, java.time.Duration.ofMinutes(20));
      assertThat(h.received("out")).hasSize(1);
      assertThat(h.alarm()).isNull();
    }
  }

  @Test
  void s3InDoesNotSendAPageWithNoEtagAsTheObject() {
    downloadRefusedThenSent(page(), "answered with a web page, not the object");
  }

  @Test
  void s3InDoesNotSendAPageWithAnEtagOfItsOwnAsTheObject() {
    downloadRefusedThenSent(page().header("ETag", "\"page\""), "not the one in the list");
  }

  private NodeHarness byTime(ListFeed feed) {
    fake.on("GET", "/bkt", feed::answer);
    Map<String, Object> c = Map.of("storage", "store", "bucket", "bkt", "start", "every object first", "download", true);
    return NodeHarness.of(S3InTest.TestIn.class)
        .config(c)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
        .start();
  }

  private static void looks(NodeHarness h, int n) {
    for (int i = 0; i < n; i++) {
      Rounds.advance(h, java.time.Duration.ofMinutes(20));
    }
  }

  @Test
  void s3InByModifiedTimeRefusesAPageAndSendsTheObjectLater() {
    ListFeed feed = new ListFeed().add("a", 1_700_000_000_000L, "e-a");
    fake.on("GET", "/bkt/a", s -> page());
    try (NodeHarness h = byTime(feed)) {
      looks(h, 6);
      assertThat(h.received("out")).isEmpty();
      assertThat(h.alarm()).isNotNull();
      fake.override("GET", "/bkt/a", s -> FakeService.Answer.status(200, "the object").header("ETag", "\"e-a\""));
      looks(h, 3);
      assertThat(h.received("out")).hasSize(1);
      assertThat(h.alarm()).isNull();
    }
  }

  // guards an object replaced between the list and the download: sent once, with the new content
  @Test
  void anObjectChangedSinceTheListIsListedAgainAndSentOnce() {
    ListFeed feed = new ListFeed().add("a", 1_700_000_000_000L, "e-old");
    fake.on("GET", "/bkt/a", s -> FakeService.Answer.status(200, "new content").header("ETag", "\"e-new\""));
    try (NodeHarness h = byTime(feed)) {
      looks(h, 1);
      assertThat(h.received("out")).isEmpty();
      feed.add("a", 1_700_000_001_000L, "e-new");
      looks(h, 6);
      assertThat(h.received("out")).hasSize(1);
      assertThat(h.received("out").getFirst().attachments().get("a").copyBytes()).asString(java.nio.charset.StandardCharsets.UTF_8).isEqualTo("new content");
      assertThat(h.alarm()).isNull();
    }
  }

  // a list that gives an empty ETag has none to compare with
  @Test
  void anEmptyEtagInTheListDoesNotRefuseTheObject() {
    ListFeed feed = new ListFeed().add("a", 1_700_000_000_000L, "");
    fake.on("GET", "/bkt/a", s -> FakeService.Answer.status(200, "content").header("ETag", "\"e\""));
    try (NodeHarness h = byTime(feed)) {
      looks(h, 2);
      assertThat(h.received("out")).hasSize(1);
    }
  }

  @Test
  void aStreamWhoseHeadIsRightRefusesAPartThatIsAPage() throws Exception {
    fake.on("HEAD", "/bkt/k.html", s -> FakeService.Answer.status(200, "").header("ETag", "\"e\"").header("Content-Length", "50000"));
    fake.on("GET", "/bkt/k.html", s -> page());
    try (Flows f = new Flows(0)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
        .node("fire", "s3-test-fire", Map.of())
        .node("s3", "s3", Map.of("storage", "store", "bucket", "bkt", "operation", "get object", "key", "k.html", "readAs", S3.AS_STREAM))
        .node("drain", "s3-test-drain", Map.of("gate", false))
        .wire("fire", "out", "s3")
        .pipe("s3", "stream", "drain", "in")
        .sink("drained", "drain", "out")
        .sink("error", "s3", "error")) {
      f.deploy();
      f.fire("fire", "{}");
      long end = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
      while (!Flows.GOT.toString().contains("not the object") && System.nanoTime() < end) {
        Thread.sleep(100);
      }
      assertThat(Flows.GOT.toString()).contains("answered with a web page, not the object");
      assertThat(Flows.GOT.stream().filter(g -> g.sink().equals("drained"))).isEmpty();
    }
  }
}
