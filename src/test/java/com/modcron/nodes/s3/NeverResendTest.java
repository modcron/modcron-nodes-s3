// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.FakeService;
import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What the plugin sends again and what it never does, against a stand-in S3 that loses its answers
 * (the fake reads a request whole, notes it, then drops the connection): a request that may have
 * been received is not sent again, a part of a multipart upload is, and "slow down" (which means the
 * service did nothing) is waited out.
 */
class NeverResendTest {
  static final String XML = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";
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
    c.putAll(config);
    return NodeHarness.of(S3.class)
        .config(c)
        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true));
  }

  static String error(String code, String message) {
    return XML + "<Error><Code>" + code + "</Code><Message>" + message + "</Message><RequestId>r</RequestId></Error>";
  }

  List<FakeService.Seen> asked(String method) {
    return fake.seen().stream().filter(s -> s.method().equals(method)).toList();
  }

  // ---------------------------------------------------------------- one PUT

  @Test
  void aPutWhoseAnswerIsLostIsNeverSentAgainAndSaysSo() throws Exception {
    fake.on("PUT", "/bkt/k", s -> Answer.dropped());
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("may or may not have been stored").contains("not sent again");
    }
    assertThat(asked("PUT")).hasSize(1);
    assertThat(asked("PUT").getFirst().text()).isEqualTo("hello");
  }

  @Test
  void aPutAnsweredWithAServerErrorIsNeverSentAgain() throws Exception {
    fake.on("PUT", "/bkt/k", s -> Answer.status(500, error("InternalError", "We encountered an internal error")));
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("S3 answered 500 InternalError").contains("may or may not have been stored");
    }
    assertThat(asked("PUT")).hasSize(1);
  }

  @Test
  void aPutAnsweredWithAGatewayErrorIsNeverSentAgain() throws Exception {
    for (int status : new int[] {502, 503, 504}) {
      fake.clearOverrides();
      fake.override("PUT", "/bkt/k", s -> Answer.status(status, "gateway"));
      int before = asked("PUT").size();
      try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
        h.send("{}");
        assertThat(h.nextError().error().what()).as("" + status).contains("may or may not have been stored");
      }
      assertThat(asked("PUT")).as("" + status).hasSize(before + 1);
    }
  }

  @Test
  void slowDownMeansNothingWasDoneSoThePutIsAskedAgain() throws Exception {
    AtomicInteger n = new AtomicInteger();
    fake.on("PUT", "/bkt/k", s -> n.incrementAndGet() == 1
        ? Answer.status(503, error("SlowDown", "Please reduce your request rate.")).header("Retry-After", "1")
        : Answer.status(200, "").header("ETag", "\"abc123\""));
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
      h.send("{}");
      Message m = h.next("out");
      assertThat(m.payload().path("s3").path("etag").asString()).isEqualTo("abc123");
    }
    assertThat(asked("PUT")).hasSize(2);
  }

  @Test
  void aThrottledPutIsAskedAgainAfterTheWaitTheServiceGave() throws Exception {
    AtomicInteger n = new AtomicInteger();
    fake.on("PUT", "/bkt/k", s -> n.incrementAndGet() == 1
        ? Answer.status(429, error("TooManyRequests", "slow")).header("Retry-After", "1")
        : Answer.status(200, "").header("ETag", "\"e\""));
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
      h.send("{}");
      h.next("out");
    }
    assertThat(asked("PUT")).hasSize(2);
  }

  @Test
  void aRefusedPutIsNotRepeatedAndSaysNothingWasStored() throws Exception {
    fake.on("PUT", "/bkt/k", s -> Answer.status(403, error("AccessDenied", "Access Denied")));
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "hello")).start()) {
      h.send("{}");
      String what = h.nextError().error().what();
      assertThat(what).contains("S3 answered 403 AccessDenied: Access Denied").contains("The object was not stored").doesNotContain("may or may not");
    }
    assertThat(asked("PUT")).hasSize(1);
  }

  @Test
  void anAnswerToAPutThatCannotBeReadSaysTheObjectMayHaveBeenStored() throws Exception {
    // an answer cut off after its first bytes: the request was sent, its answer could not be read
    try (CutOff cut = CutOff.start();
        NodeHarness h = NodeHarness.of(S3.class)
            .config(Map.of("storage", "store", "bucket", "bkt", "operation", "put object", "key", "k", "text", "hello"))
            .service("store", new S3Storage(cut.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true))
            .start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("may or may not have been stored").doesNotContain("try again");
      assertThat(cut.requests()).isEqualTo(1);
    }
  }

  @Test
  void aCopyWhoseAnswerIsLostIsNeverSentAgainAndACopyThatAnswersAnErrorIsAnError() throws Exception {
    fake.on("PUT", "/bkt/to", s -> Answer.dropped());
    try (NodeHarness h = node(Map.of("operation", "copy object", "key", "to", "sourceKey", "from")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("may or may not have been copied");
    }
    assertThat(asked("PUT")).hasSize(1);
    fake.clearOverrides();
    fake.override("PUT", "/bkt/to", s -> Answer.status(200, error("InternalError", "We encountered an internal error. Please try again.")));
    try (NodeHarness h = node(Map.of("operation", "copy object", "key", "to", "sourceKey", "from")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what()).contains("S3 answered 200 InternalError").contains("the copy was not made");
    }
  }

  // guards an object reported as stored or deleted when a page answered in the service's place

  private static final String PAGE = "<!DOCTYPE html><html><body>Back soon</body></html>";

  @Test
  void aWebPageInPlaceOfTheConfirmationOfAPutIsNotReportedAsStored() {
    fake.on("PUT", "/bkt/k", s -> Answer.status(200, PAGE).header("ETag", "\"e\""));
    try (NodeHarness h = node(Map.of("operation", "put object", "key", "k", "text", "x")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("answered with a web page, not the confirmation of a put")
          .contains("may or may not have been stored");
    }
    assertThat(asked("PUT")).hasSize(1);
  }

  @Test
  void aWebPageInPlaceOfTheConfirmationOfADeleteIsNotReportedAsDeleted() {
    fake.on("DELETE", "/bkt/k", s -> Answer.status(200, PAGE));
    try (NodeHarness h = node(Map.of("operation", "delete object", "key", "k")).start()) {
      h.send("{}");
      assertThat(h.nextError().error().what())
          .contains("answered with a web page, not the confirmation of a delete")
          .contains("may or may not have been deleted");
    }
  }

  @Test
  void anErrorSentWithStatus200ToAPutOrADeleteIsSaidInS3sWords() {
    fake.on("PUT", "/bkt/k", s -> Answer.status(200, error("InternalError", "We encountered an internal error")).header("ETag", "\"e\""));
    fake.on("DELETE", "/bkt/k", s -> Answer.status(200, error("InternalError", "We encountered an internal error")));
    for (String operation : new String[] {"put object", "delete object"}) {
      try (NodeHarness h = node(Map.of("operation", operation, "key", "k", "text", "x")).start()) {
        h.send("{}");
        assertThat(h.nextError().error().what()).contains("S3 answered 200 InternalError: We encountered an internal error").contains("may or may not have been");
      }
    }
  }

  // guards a service that confirms with an empty or blank body: it worked before
  @Test
  void anEmptyAnswerToAPutOrADeleteStillConfirmsIt() {
    for (String blank : new String[] {"", " \r\n"}) {
      fake.clearOverrides();
      fake.override("PUT", "/bkt/k", s -> Answer.status(200, blank).header("ETag", "\"e\""));
      fake.override("DELETE", "/bkt/k", s -> Answer.status(200, blank));
      for (String operation : new String[] {"put object", "delete object"}) {
        try (NodeHarness h = node(Map.of("operation", operation, "key", "k", "text", "x")).start()) {
          h.send("{}");
          assertThat(h.next("out").payload().path("s3").path("key").asString()).isEqualTo("k");
        }
      }
    }
  }

  // ---------------------------------------------------------------- a multipart upload

  static final int MIB = 1024 * 1024;

  /** A stand-in whose parts, start and end are scripted by these hooks. */
  void multipart(java.util.function.Function<FakeService.Seen, Answer> part, java.util.function.Function<FakeService.Seen, Answer> complete) {
    fake.on("POST", "/bkt/big", s -> {
      if (s.query().containsKey("uploads")) {
        return Answer.status(200, XML + "<InitiateMultipartUploadResult><Bucket>bkt</Bucket><Key>big</Key><UploadId>UP1</UploadId></InitiateMultipartUploadResult>");
      }
      return complete.apply(s);
    });
    fake.on("PUT", "/bkt/big", part);
    fake.on("DELETE", "/bkt/big", s -> Answer.status(204, ""));
  }

  Message sendBig(NodeHarness h, int bytes) {
    byte[] data = new byte[bytes];
    new Random(5).nextBytes(data);
    h.send(h.message("{}").withAttachment("data", "application/octet-stream", data));
    return null;
  }

  Map<String, Object> bigConfig() {
    return Map.of("operation", "put object", "key", "big", "multipartFromMib", 5, "partSizeMib", 5);
  }

  @Test
  void aPartWhoseAnswerIsLostIsSentAgainOnItsOwnAndTheUploadIsMadeWhole() throws Exception {
    AtomicInteger two = new AtomicInteger();
    multipart(
        s -> {
          String n = s.q("partNumber");
          if (n.equals("2") && two.incrementAndGet() == 1) {
            return Answer.dropped();
          }
          return Answer.status(200, "").header("ETag", "\"etag" + n + "\"");
        },
        s -> Answer.status(200, XML + "<CompleteMultipartUploadResult><ETag>&quot;final-3&quot;</ETag></CompleteMultipartUploadResult>"));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      Message m = h.next("out");
      assertThat(m.payload().path("s3").path("parts").asInt()).isEqualTo(3);
      assertThat(m.payload().path("s3").path("etag").asString()).isEqualTo("final-3");
    }
    List<FakeService.Seen> parts = asked("PUT");
    assertThat(parts).extracting(s -> s.q("partNumber")).containsExactly("1", "2", "2", "3");
    assertThat(parts.get(1).size()).isEqualTo(parts.get(2).size());
    assertThat(parts.get(1).body()).isEqualTo(parts.get(2).body());
    assertThat(parts.get(0).size()).isEqualTo(5L * MIB);
    assertThat(parts.get(3).size()).isEqualTo(MIB);
    List<FakeService.Seen> posts = asked("POST");
    assertThat(posts).hasSize(2); // the start and the end, each once
    assertThat(posts.get(1).text())
        .contains("<PartNumber>1</PartNumber><ETag>\"etag1\"</ETag>")
        .contains("<PartNumber>3</PartNumber><ETag>\"etag3\"</ETag>");
    assertThat(asked("DELETE")).isEmpty();
  }

  // guards an upload reported as made when a page answered its end
  @Test
  void aWebPageAtTheEndOfAnUploadIsNotReportedAsMade() throws Exception {
    multipart(
        s -> Answer.status(200, "").header("ETag", "\"e\""),
        s -> Answer.status(200, "<html><body>Back soon</body></html>"));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what())
          .contains("answered with a web page, not the result of a multipart upload")
          .contains("may or may not have been completed");
    }
    assertThat(asked("DELETE")).isEmpty();
  }

  @Test
  void whiteSpaceBeforeTheResultOfAnUploadIsStillAnUpload() throws Exception {
    multipart(
        s -> Answer.status(200, "").header("ETag", "\"e\""),
        s -> Answer.status(200, " \r\n \n" + XML + "\n<CompleteMultipartUploadResult><ETag>&quot;final-3&quot;</ETag></CompleteMultipartUploadResult>"));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.next("out").payload().path("s3").path("etag").asString()).isEqualTo("final-3");
    }
  }

  @Test
  void anEmptyAnswerAtTheEndOfAnUploadIsStillAnUpload() throws Exception {
    multipart(s -> Answer.status(200, "").header("ETag", "\"e\""), s -> Answer.status(200, ""));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.next("out").payload().path("s3").path("parts").asInt()).isEqualTo(3);
    }
  }

  @Test
  void plainTextAtTheEndOfAnUploadIsNotReportedAsMade() throws Exception {
    multipart(s -> Answer.status(200, "").header("ETag", "\"e\""), s -> Answer.status(200, "OK"));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what()).contains("something that is not the result of a multipart upload").contains("may or may not have been completed");
    }
    assertThat(asked("DELETE")).isEmpty();
  }

  @Test
  void aPartTheServiceRefusesGivesTheUploadUpSoItsPartsAreNotKept() throws Exception {
    multipart(
        s -> s.q("partNumber").equals("2")
            ? Answer.status(403, error("AccessDenied", "Access Denied"))
            : Answer.status(200, "").header("ETag", "\"e\""),
        s -> Answer.status(500, "never asked"));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what()).contains("S3 answered 403 AccessDenied");
    }
    assertThat(asked("DELETE")).hasSize(1);
    assertThat(asked("DELETE").getFirst().q("uploadId")).isEqualTo("UP1");
    assertThat(asked("POST")).hasSize(1); // only the start: the end was never asked
  }

  @Test
  void aLostAnswerToTheEndOfAnUploadIsNeverSentAgainNorGivenUp() throws Exception {
    multipart(s -> Answer.status(200, "").header("ETag", "\"e\""), s -> Answer.dropped());
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what()).contains("may or may not have been completed").contains("left at the service");
    }
    assertThat(asked("POST")).hasSize(2);
    assertThat(asked("DELETE")).isEmpty(); // the object may be whole: its parts are not thrown away
  }

  @Test
  void anEndThatAnswers200WithAnErrorIsAnErrorAndTheUploadIsGivenUp() throws Exception {
    multipart(
        s -> Answer.status(200, "").header("ETag", "\"e\""),
        s -> Answer.status(200, error("InternalError", "We encountered an internal error. Please try again.")));
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what()).contains("S3 answered 200 InternalError").contains("multipart upload was not made");
    }
    assertThat(asked("DELETE")).hasSize(1);
  }

  @Test
  void aStartWhoseAnswerIsLostIsNeverSentAgainEither() throws Exception {
    fake.on("POST", "/bkt/big", s -> Answer.dropped());
    try (NodeHarness h = node(bigConfig()).start()) {
      sendBig(h, 11 * MIB);
      assertThat(h.nextError().error().what()).contains("may or may not have been started");
    }
    assertThat(asked("POST")).hasSize(1);
    assertThat(asked("PUT")).isEmpty();
  }

  // ---------------------------------------------------------------- what is safe to repeat is

  @Test
  void aGetAndADeleteAreTriedAgainAfterAGatewayErrorOrALostConnection() throws Exception {
    AtomicInteger gets = new AtomicInteger();
    fake.on("GET", "/bkt/g", s -> gets.incrementAndGet() == 1 ? Answer.dropped() : Answer.status(200, "found").header("ETag", "\"x\""));
    try (NodeHarness h = node(Map.of("operation", "get object", "key", "g")).start()) {
      h.send("{}");
      assertThat(h.next("out").attachments().get("g").copyBytes()).isEqualTo("found".getBytes());
    }
    assertThat(asked("GET")).hasSize(2);
    AtomicInteger dels = new AtomicInteger();
    fake.on("DELETE", "/bkt/d", s -> dels.incrementAndGet() == 1 ? Answer.status(503, "busy") : Answer.status(204, ""));
    try (NodeHarness h = node(Map.of("operation", "delete object", "key", "d")).start()) {
      h.send("{}");
      assertThat(h.next("out").payload().path("s3").path("deleted").asBoolean()).isTrue();
    }
    assertThat(asked("DELETE")).hasSize(2);
  }

  @Test
  void aStandInThatGoesSilentEndsInWordsAndHoldsNoWorker() throws Exception {
    fake.on("GET", "/bkt/slow", s -> Answer.silent());
    try (NodeHarness h = node(Map.of("operation", "get object", "key", "slow")).simulating(true).start()) {
      // simulated: one try, no wait; the silent service ends the call at its time limit in words
      h.send("{}");
      assertThat(h.nextError().error().what()).isNotBlank();
    }
  }
}
