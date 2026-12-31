// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.Sleeper;
import com.modcron.kit.testing.FakeService;
import com.modcron.node.Message;
import com.modcron.node.NodeType;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** S3 In: against a stand-in bucket whose times the test chooses, and against a real MinIO. */
class S3InTest {
  /** S3 In whose waits do not wait. */
  @NodeType(id = "s3-in-test", name = "S3 In", category = "s3")
  public static class TestIn extends S3In {
    @Override
    public Sleeper waits() {
      return d -> {};
    }
  }

  static final long T = 1_700_000_000_000L;
  FakeService fake;
  ListFeed feed;

  @BeforeEach
  void up() throws Exception {
    fake = FakeService.start();
    feed = new ListFeed();
    fake.on("GET", "/bkt", feed::answer);
  }

  @AfterEach
  void down() {
    fake.close();
  }

  NodeHarness.Builder in(Map<String, ?> config) {
    Map<String, Object> c = new HashMap<>();
    c.put("storage", "store");
    c.put("bucket", "bkt");
    c.putAll(config);
    return NodeHarness.of(TestIn.class)
        .config(c)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true));
  }

  static void poll(NodeHarness h) {
    Rounds.advance(h, java.time.Duration.ofSeconds(60));
  }

  static List<String> keys(NodeHarness h) {
    return h.received("out").stream().map(m -> m.payload().path("key").asString()).toList();
  }

  @Test
  void aServiceWithNoSecretKeyYetIsNotSetUpYetInTheStatusNotAnAlarm() {
    var b =
        NodeHarness.of(TestIn.class)
            .config(Map.of("storage", "store", "bucket", "bkt"))
            .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "", null, "path-style", null, true));
    try (NodeHarness h = Rounds.started(b)) {
      poll(h);
      assertThat(h.report().statusText())
          .isEqualTo("S3 is not set up yet: the storage service 'store' needs its secret key.");
      assertThat(h.alarm()).isNull();
      assertThat(h.report().crashes()).isZero();
      assertThat(h.log()).noneMatch(l -> l.contains("Exception") || l.contains("NodeError"));
    }
  }

  @Test
  void theS3NodeSaysTheSameInTheMessagesErrorWhenAKeyIsMissing() {
    for (String[] keys : new String[][] {{"AKTEST", ""}}) { // an empty access key stops at the draft check
      String missing = "secret";
      var b =
          NodeHarness.of(S3.class)
              .config(Map.of("storage", "store", "bucket", "bkt", "operation", "get object", "key", "k"))
              .service("store", new S3Storage(fake.base(), "us-east-1", keys[0], keys[1], null, "path-style", null, true));
      try (NodeHarness h = b.start()) {
        h.send("{}");
        assertThat(h.nextError().error().what())
            .isEqualTo("S3 is not set up yet: the storage service 'store' needs its " + missing + " key.");
      }
    }
  }

  // ---------------------------------------------------------------- by modified time

  // the next tests guard: a trigger that stopped after five failures, or waited as for a busy
  // service, when an operator had something to put right

  private static FakeService.Answer refusal(int status, String code, String message) {
    return FakeService.Answer.status(
            status, "<Error><Code>" + code + "</Code><Message>" + message + "</Message></Error>")
        .header("Content-Type", "application/xml");
  }

  /** Polls well past five failures and returns the alarm that stands. */
  private static String stillTrying(NodeHarness h) {
    for (int i = 0; i < 8; i++) {
      Rounds.advance(h, java.time.Duration.ofMinutes(20));
    }
    assertThat(h.report().crashes()).isZero();
    assertThat(h.alarm()).isNotNull();
    return h.alarm().text();
  }

  /** The service is mended: what came meanwhile is sent and the alarm ends. */
  private void mends(NodeHarness h) {
    fake.clearOverrides();
    feed.add("late", T + 9000);
    Rounds.advance(h, java.time.Duration.ofMinutes(20));
    assertThat(keys(h)).containsExactly("late");
    assertThat(h.alarm()).isNull();
  }

  @ParameterizedTest(name = "{1}")
  @CsvSource({
    "403, InvalidAccessKeyId",
    "403, SignatureDoesNotMatch",
    "403, AccessDenied",
    "403, RequestTimeTooSkewed",
  })
  void aRefusedKeyAsksForTheKeyItsPermissionsAndTheClockAndNeverStops(int status, String code) {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      fake.override("GET", "/bkt", s -> refusal(status, code, "Refused"));
      assertThat(stillTrying(h))
          .contains("needs a change by an operator")
          .contains("key, its permissions and this server's clock");
      // the engine cuts a long alarm at its end: what to check must come before the cut
      assertThat(h.alarm().text().indexOf("server's clock")).isBetween(0, 180);
      mends(h);
    }
  }

  @ParameterizedTest(name = "{1}")
  @CsvSource({"404, NoSuchBucket, there is no bucket 'bkt'", "301, PermanentRedirect, not at this address"})
  void aBucketThatIsNotThereAsksForAChangeAndNeverStops(int status, String code, String words) {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      fake.override("GET", "/bkt", s -> refusal(status, code, "Refused"));
      assertThat(stillTrying(h))
          .contains("needs a change by an operator")
          .containsIgnoringCase(words);
      mends(h);
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({
    "key with a space, AK TEST, http://127.0.0.1:9, path-style, bkt",
    "endpoint without a scheme, AKTEST, example.invalid, path-style, bkt",
    "bucket that cannot be a host name, AKTEST, http://127.0.0.1:9, virtual-hosted, A_bucket",
  })
  void aSettingThatCannotBeUsedAsksForAChange(
      String row, String access, String endpoint, String addressing, String bucket) {
    NodeHarness.Builder b =
        NodeHarness.of(TestIn.class)
            .config(Map.of("storage", "store", "bucket", bucket))
            .service("store", new S3Storage(endpoint, "us-east-1", access, "secret", null, addressing, null, true));
    try (NodeHarness h = Rounds.started(b)) {
      assertThat(stillTrying(h)).contains("needs a change by an operator");
    }
  }

  // guards a key tried for ever against a service that refuses the sign-in itself
  @Test
  void aSignInRefusedWith401IsNotTriedAfterFiveTimes() {
    fake.override("GET", "/bkt", s -> refusal(401, "Unauthorized", "Refused"));
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      for (int i = 0; i < 12; i++) {
        Rounds.advance(h, java.time.Duration.ofMinutes(20));
      }
      assertThat(fake.seen("GET", "/bkt")).hasSize(5);
      assertThat(h.alarm().text()).contains("S3 refused the sign-in 5 times").contains("Correct the secret key").contains("reset the node");
    }
  }

  /** Whether a request carries the signature that this secret key gives. */
  private static boolean signedWith(FakeService.Seen s, String secret) {
    String authorization = s.header("authorization");
    String names = authorization.substring(authorization.indexOf("SignedHeaders=") + 14);
    Map<String, String> signed = new java.util.LinkedHashMap<>();
    for (String name : names.substring(0, names.indexOf(',')).split(";")) {
      signed.put(name, s.header(name));
    }
    java.time.Instant at = java.time.LocalDateTime.parse(s.header("x-amz-date"), java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'"))
        .toInstant(java.time.ZoneOffset.UTC);
    return SigV4.sign(s.method(), s.path(), SigV4.query(s.query()), signed, s.header("x-amz-content-sha256"),
            new SigV4.Credentials("AKTEST", secret, ""), "us-east-1", "s3", at)
        .authorization()
        .equals(authorization);
  }

  // guards a stopped trigger that stays stopped after the key was put right, or signs with the old one again
  @Test
  void aCorrectedKeyIsTriedByItselfAndTheRefusedOneNoMore() {
    feed.add("a", T + 1000);
    fake.override("GET", "/bkt", s -> !signedWith(s, "another-secret-key") ? refusal(401, "Unauthorized", "Refused") : feed.answer(s));
    NodeHarness.Builder b = in(Map.of("start", "every object first"));
    try (NodeHarness h = Rounds.started(b)) {
      for (int i = 0; i < 12; i++) {
        Rounds.advance(h, java.time.Duration.ofMinutes(20));
      }
      assertThat(fake.seen("GET", "/bkt")).hasSize(5);
      b.service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "another-secret-key", null, "path-style", null, true));
      poll(h);
      Rounds.until(() -> keys(h).size() == 1);
      Rounds.quiet();
      // one call since the correction, and it is the one that brought the object
      assertThat(fake.seen("GET", "/bkt")).hasSize(6);
      assertThat(h.alarm()).isNull();
    }
  }

  // guards a list answer with no stop of its own since the kit dropped its default one
  @Test
  void aListAnswerOverTenMegabytesIsRefusedInWords() {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      fake.override(
          "GET",
          "/bkt",
          s -> FakeService.Answer.status(
                  200,
                  "<?xml version=\"1.0\"?><ListBucketResult><!--"
                      + "x".repeat(11 * 1024 * 1024)
                      + "--><IsTruncated>false</IsTruncated></ListBucketResult>")
              .header("Content-Type", "application/xml"));
      poll(h);
      assertThat(h.alarm()).isNotNull();
      assertThat(h.alarm().text()).contains("10 MB");
    }
  }

  // guards advice that sends people to a limit which, set high, can end a small server
  @Test
  void anObjectOverLargestObjectAdvisesAStreamAndNotAHigherLimit() {
    fake.override("GET", "/bkt/big", s -> FakeService.Answer.status(200, "x".repeat(2 * 1024 * 1024)));
    try (NodeHarness h =
        NodeHarness.of(S3.class)
            .config(Map.of("storage", "store", "bucket", "bkt", "key", "big", "largestMib", 1))
            .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
            .start()) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("is larger than Largest object (1 MB)")
          .endsWith("read it as a stream");
    }
  }

  @Test
  void aRequestTimeoutOfTheServiceIsAnOutageNotSomethingToChange() {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      fake.override("GET", "/bkt", s -> refusal(400, "RequestTimeout", "Your socket connection was idle"));
      assertThat(stillTrying(h)).doesNotContain("needs a change by an operator").contains("RequestTimeout");
      mends(h);
    }
  }

  // guards a maintenance page read as an empty bucket: no alarm, and a list of nothing to act on
  private static final String PAGE_OF_A_SITE = "<!DOCTYPE html><html><body>Back soon</body></html>";

  private static FakeService.Answer page(String body) {
    return FakeService.Answer.status(200, body).header("Content-Type", "text/html");
  }

  @Test
  void aWebPageInPlaceOfAListIsAFailedLookNotAnEmptyBucket() {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      fake.override("GET", "/bkt", s -> page(PAGE_OF_A_SITE));
      assertThat(stillTrying(h)).doesNotContain("needs a change by an operator").contains("answered with a web page, not a list");
      mends(h);
    }
  }

  @Test
  void theListOfTheS3NodeRefusesWhatIsNotAList() {
    String[][] cases = {
      {PAGE_OF_A_SITE, "answered with a web page, not a list"},
      {"<Maintenance/>", "something that is not a list (it begins with <Maintenance>)"},
      {"<Error><Code>InternalError</Code><Message>try again</Message></Error>", "InternalError"}
    };
    for (String[] c : cases) {
      fake.clearOverrides();
      fake.override("GET", "/bkt", s -> page(c[0]));
      try (NodeHarness h =
          NodeHarness.of(S3.class)
              .config(Map.of("storage", "store", "bucket", "bkt", "operation", "list objects"))
              .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
              .start()) {
        h.send("{}");
        assertThat(h.nextError().error().what()).contains(c[1]);
      }
    }
  }

  @Test
  void aWebPageInPlaceOfTheResultOfACopyIsNotReportedAsCopied() {
    fake.on("PUT", "/bkt/to", s -> page(PAGE_OF_A_SITE));
    try (NodeHarness h =
        NodeHarness.of(S3.class)
            .config(Map.of("storage", "store", "bucket", "bkt", "operation", "copy object", "key", "to", "sourceKey", "from"))
            .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
            .start()) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("answered with a web page, not the result of a copy")
          .contains("may or may not have been copied");
    }
  }

  private NodeHarness copyAnswered(String body) throws Exception {
    fake.override("PUT", "/bkt/to", s -> FakeService.Answer.status(200, body));
    NodeHarness h =
        NodeHarness.of(S3.class)
            .config(Map.of("storage", "store", "bucket", "bkt", "operation", "copy object", "key", "to", "sourceKey", "from"))
            .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
            .start();
    h.send("{}");
    return h;
  }

  // guards a copy that was made, reported as unsure for the white space that kept its connection open
  @Test
  void whiteSpaceBeforeTheResultOfACopyIsStillACopy() throws Exception {
    try (NodeHarness h =
        copyAnswered("\uFEFF \r\n \n<?xml version=\"1.0\"?>\n \n<CopyObjectResult><ETag>&quot;e1&quot;</ETag></CopyObjectResult>")) {
      assertThat(h.next("out").payload().path("s3").path("etag").asString()).isEqualTo("e1");
    }
  }

  // guards a service that answers a copy with no body: it worked before and must go on working
  @Test
  void anEmptyAnswerToACopyIsStillACopy() throws Exception {
    for (String blank : new String[] {"", " \r\n \n"}) {
      fake.clearOverrides();
      try (NodeHarness h = copyAnswered(blank)) {
        assertThat(h.next("out").payload().path("s3").path("key").asString()).isEqualTo("to");
      }
    }
  }

  @Test
  void plainTextInPlaceOfTheResultOfACopyIsNotReportedAsCopied() throws Exception {
    try (NodeHarness h = copyAnswered("OK")) {
      assertThat(h.nextError().error().what()).contains("something that is not the result of a copy").contains("may or may not have been copied");
    }
  }

  @Test
  void nothingThatIsThereAlreadyIsSentAndWhatComesIsSentOnce() {
    feed.add("a", T + 1000).add("b", T + 2000).add("c", T + 3000);
    try (NodeHarness h = Rounds.started(in(Map.of()))) {
      poll(h);
      assertThat(keys(h)).isEmpty();
      feed.add("d", T + 4000).add("e", T + 5000).add("f", T + 6000);
      poll(h);
      assertThat(keys(h)).containsExactly("d", "e", "f");
      poll(h);
      assertThat(keys(h)).hasSize(3); // nothing again
      Message m = h.received("out").getFirst();
      assertThat(m.payload().path("bucket").asString()).isEqualTo("bkt");
      assertThat(m.payload().path("size").asLong()).isEqualTo(10);
      assertThat(m.payload().path("etag").asString()).isEqualTo("e-d-" + (T + 4000));
    }
  }

  @Test
  void everyObjectFirstSendsWhatIsThereOldestFirstThenGoesOn() {
    feed.add("z", T + 1000).add("y", T + 2000).add("x", T + 3000);
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first")))) {
      poll(h);
      assertThat(keys(h)).containsExactly("z", "y", "x");
      feed.add("w", T + 4000);
      poll(h);
      assertThat(keys(h)).containsExactly("z", "y", "x", "w");
    }
  }

  @Test
  void anObjectReplacedUnderItsKeyIsNewAgain() {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first")))) {
      poll(h);
      feed.add("a", T + 9000, "other-content");
      poll(h);
      assertThat(keys(h)).containsExactly("a", "a");
      assertThat(h.received("out").get(1).payload().path("etag").asString()).isEqualTo("other-content");
    }
  }

  @Test
  void anObjectThatArrivesLateWithAnOlderTimeIsFoundWithinTheWindowAndNotSentTwice() {
    feed.add("a", T + 600_000).add("b", T + 700_000);
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first", "lateMinutes", 10)))) {
      poll(h);
      assertThat(keys(h)).containsExactly("a", "b");
      // an upload of parts began at T + 650 s and ended just now: its time is older than b's
      feed.add("late", T + 650_000);
      poll(h);
      assertThat(keys(h)).containsExactly("a", "b", "late");
      poll(h);
      assertThat(keys(h)).hasSize(3);
      // one older than the window is not looked for
      feed.add("ancient", T + 1000);
      poll(h);
      assertThat(keys(h)).hasSize(3);
    }
  }

  @Test
  void withNoWindowALateArrivalIsMissedAsTheHelpSays() {
    feed.add("a", T + 600_000).add("b", T + 700_000);
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first", "lateMinutes", 0)))) {
      poll(h);
      feed.add("late", T + 650_000);
      poll(h);
      assertThat(keys(h)).containsExactly("a", "b");
    }
  }

  @Test
  void aBurstLargerThanAPageGoesOutWholeInOrderWithNoRepeat() {
    for (int i = 0; i < 250; i++) {
      feed.add(String.format("k%03d", i), T + 1000L * i);
    }
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first")))) {
      poll(h);
      assertThat(keys(h)).hasSize(250);
      assertThat(keys(h).getFirst()).isEqualTo("k000");
      assertThat(keys(h).get(249)).isEqualTo("k249");
      poll(h);
      assertThat(keys(h)).hasSize(250);
    }
  }

  @Test
  void theSavedPlaceSurvivesARestartAsAnUpgradeDoes() {
    feed.add("a", T + 1000);
    try (NodeHarness h = Rounds.started(in(Map.of("start", "every object first")))) {
      poll(h);
      h.restart();
      Rounds.quiet();
      poll(h);
      assertThat(keys(h)).containsExactly("a");
      feed.add("b", T + 2000);
      h.restart();
      Rounds.quiet();
      poll(h);
      assertThat(keys(h)).containsExactly("a", "b");
    }
  }

  @Test
  void onlyTheKeysUnderThePrefixAreWatched() {
    feed.add("in/a", T + 1000).add("out/b", T + 2000);
    try (NodeHarness h = Rounds.started(in(Map.of("prefix", "in/", "start", "every object first")))) {
      poll(h);
      assertThat(keys(h)).containsExactly("in/a");
    }
  }

  // ---------------------------------------------------------------- by key order

  @Test
  void keyOrderSendsTheKeysAfterTheLastOneAndSkipsAnEarlierKey() {
    feed.add("2026-12-08/a", T).add("2026-12-08/b", T + 1);
    try (NodeHarness h = Rounds.started(in(Map.of("detect", "key order")))) {
      poll(h);
      assertThat(keys(h)).isEmpty();
      feed.add("2026-12-09/a", T + 2).add("2026-12-09/b", T + 3).add("2026-12-09/c", T + 4);
      poll(h);
      assertThat(keys(h)).containsExactly("2026-12-09/a", "2026-12-09/b", "2026-12-09/c");
      feed.add("2026-12-08/zzz", T + 5); // sorts before the last one sent: not seen, as the help says
      feed.add("2026-12-10/a", T + 6);
      poll(h);
      assertThat(keys(h)).hasSize(4).endsWith("2026-12-10/a");
      h.restart();
      Rounds.quiet();
      poll(h);
      assertThat(keys(h)).hasSize(4);
    }
  }

  @Test
  void keyOrderWithDownloadHoldsOneObjectAtATimeAndListsAPageOfKeysAtATime() {
    feed.page = 1000; // as S3 gives
    int objects = Integer.getInteger("s3.in.objects", 1000);
    // when object k is read, how many objects read before it have not gone out yet: the most
    java.util.concurrent.atomic.AtomicReference<NodeHarness> harness = new java.util.concurrent.atomic.AtomicReference<>();
    java.util.concurrent.atomic.AtomicInteger mostHeld = new java.util.concurrent.atomic.AtomicInteger();
    for (int i = 0; i < objects; i++) {
      String key = String.format("k%04d", i);
      int k = i;
      feed.add(key, T + i);
      fake.on(
          "GET",
          "/bkt/" + key,
          s -> {
            NodeHarness h = harness.get();
            int out = h == null ? 0 : h.received("out").size();
            mostHeld.accumulateAndGet(k - out, Math::max);
            return com.modcron.kit.testing.FakeService.Answer.status(200, "object " + key).header("Content-Type", "text/plain")
                .header("ETag", "\"e-" + key + "-" + (T + k) + "\"");
          });
    }
    long t0 = System.nanoTime();
    NodeHarness.Builder b = in(Map.of("detect", "key order", "start", "every object first", "download", true));
    try (NodeHarness h = b.start()) {
      harness.set(h);
      Rounds.quiet();
      int polls = 0;
      while (keys(h).size() < objects && polls < 2 * objects) {
        poll(h);
        polls++;
      }
      long lists = fake.seen("GET", "/bkt").size();
      long gets = fake.seen().stream().filter(s -> s.path().startsWith("/bkt/")).count();
      System.out.printf(
          "%d objects: %d list requests, %d object reads, %d polls by hand, %d ms, at most %d objects read and not yet sent%n",
          objects, lists, gets, polls, (System.nanoTime() - t0) / 1_000_000, mostHeld.get());
      assertThat(keys(h)).hasSize(objects).doesNotHaveDuplicates().isSorted();
      for (Message m : h.received("out")) {
        String key = m.payload().path("key").asString();
        assertThat(m.attachments().get(key).size()).isEqualTo(("object " + key).length());
      }
      // a page's objects are all held until it is sent: one object a page, so an object is read
      // only once those before it have gone out (a few may still be on their way to the output; a page of 100 held 99)
      assertThat(mostHeld.get()).isLessThanOrEqualTo(20);
      // one poll reads on past 100 pages of one object each: it does not take a poll for every 100
      assertThat(polls).isLessThan(3);
      // the keys are listed a page of 100 at a time, not one at a time
      assertThat(fake.seen("GET", "/bkt")).allSatisfy(s -> assertThat(s.q("max-keys")).isEqualTo("100"));
      assertThat(lists).isLessThanOrEqualTo(objects / S3In.PAGE + 2);
      assertThat(gets).isEqualTo(objects);
    }
  }

  @Test
  void keyOrderFromTheStartSendsEverythingThenGoesOn() {
    for (int i = 0; i < 230; i++) {
      feed.add(String.format("k%03d", i), T + i);
    }
    try (NodeHarness h = Rounds.started(in(Map.of("detect", "key order", "start", "every object first")))) {
      poll(h);
      assertThat(keys(h).size()).isGreaterThanOrEqualTo(100);
      for (int i = 0; i < 5; i++) {
        poll(h);
      }
      assertThat(keys(h)).hasSize(230).doesNotHaveDuplicates();
    }
  }
}
