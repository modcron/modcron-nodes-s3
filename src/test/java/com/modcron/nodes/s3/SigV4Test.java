// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The signing against the vectors AWS publishes: the Signature Version 4 test suite (the key
 * AKIDEXAMPLE, service "service") and the examples of Amazon S3's own documentation ("Signature
 * Calculations for the Authorization Header", "Authenticating Requests: Using Query Parameters"),
 * which use the key AKIAIOSFODNN7EXAMPLE, the bucket "examplebucket" and the date 24 May 2013.
 */
class SigV4Test {
  static final SigV4.Credentials SUITE =
      new SigV4.Credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", null);
  static final SigV4.Credentials S3DOCS =
      new SigV4.Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", null);
  static final Instant SUITE_TIME = Instant.parse("2015-08-30T12:36:00Z");
  static final Instant S3_TIME = Instant.parse("2013-05-24T00:00:00Z");

  static Map<String, String> headers(String... nv) {
    Map<String, String> m = new LinkedHashMap<>();
    for (int i = 0; i < nv.length; i += 2) {
      m.put(nv[i], nv[i + 1]);
    }
    return m;
  }

  // ---------------------------------------------------------------- the Signature Version 4 test suite

  @Test
  void getVanilla() {
    SigV4.Signed s =
        SigV4.sign(
            "GET", "/", "", headers("host", "example.amazonaws.com", "x-amz-date", "20150830T123600Z"),
            SigV4.EMPTY, SUITE, "us-east-1", "service", SUITE_TIME);
    assertThat(s.canonicalRequest())
        .isEqualTo(
            "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\n"
                + SigV4.EMPTY);
    assertThat(s.stringToSign())
        .isEqualTo(
            "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/service/aws4_request\n"
                + "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63");
    assertThat(s.authorization())
        .isEqualTo(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request,"
                + " SignedHeaders=host;x-amz-date,"
                + " Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31");
  }

  @Test
  void getVanillaQueryOrder() {
    // get-vanilla-query-order-key-case: parameters sorted by name, then value
    String q = SigV4.query(Map.of("Param2", "value2", "Param1", "value1"));
    assertThat(q).isEqualTo("Param1=value1&Param2=value2");
    SigV4.Signed s =
        SigV4.sign(
            "GET", "/", q, headers("host", "example.amazonaws.com", "x-amz-date", "20150830T123600Z"),
            SigV4.EMPTY, SUITE, "us-east-1", "service", SUITE_TIME);
    assertThat(s.signature()).isEqualTo("b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500");
  }

  @Test
  void postVanilla() {
    SigV4.Signed s =
        SigV4.sign(
            "POST", "/", "", headers("host", "example.amazonaws.com", "x-amz-date", "20150830T123600Z"),
            SigV4.EMPTY, SUITE, "us-east-1", "service", SUITE_TIME);
    assertThat(s.signature()).isEqualTo("5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b");
  }

  @Test
  void headerValuesAreTrimmedAndSpacesSquashed() {
    // get-header-value-trim and get-header-value-multiline use the same rule
    SigV4.Signed s =
        SigV4.sign(
            "POST", "/",
            "",
            headers("host", "example.amazonaws.com", "my-header1", "  value1", "my-header2", "\"a   b   c\"",
                "x-amz-date", "20150830T123600Z"),
            SigV4.EMPTY, SUITE, "us-east-1", "service", SUITE_TIME);
    assertThat(s.canonicalRequest()).contains("my-header1:value1\n").contains("my-header2:\"a b c\"\n");
  }

  // ---------------------------------------------------------------- Amazon S3's documentation

  /** GET Object with a Range header (the first 10 bytes of /test.txt). */
  @Test
  void s3GetObject() {
    SigV4.Signed s =
        SigV4.sign(
            "GET", "/test.txt", "",
            headers("host", "examplebucket.s3.amazonaws.com", "range", "bytes=0-9",
                "x-amz-content-sha256", SigV4.EMPTY, "x-amz-date", "20130524T000000Z"),
            SigV4.EMPTY, S3DOCS, "us-east-1", "s3", S3_TIME);
    assertThat(s.canonicalRequest())
        .isEqualTo(
            "GET\n/test.txt\n\nhost:examplebucket.s3.amazonaws.com\nrange:bytes=0-9\n"
                + "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n"
                + "x-amz-date:20130524T000000Z\n\nhost;range;x-amz-content-sha256;x-amz-date\n"
                + "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    assertThat(s.stringToSign())
        .isEqualTo(
            "AWS4-HMAC-SHA256\n20130524T000000Z\n20130524/us-east-1/s3/aws4_request\n"
                + "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972");
    assertThat(s.signature()).isEqualTo("f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
  }

  /** PUT Object: "Welcome to Amazon S3." as test$file.text, with a storage class header. */
  @Test
  void s3PutObject() {
    String body = "Welcome to Amazon S3.";
    String hash = SigV4.Hex.of(SigV4.sha256(body.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    assertThat(hash).isEqualTo("44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
    SigV4.Signed s =
        SigV4.sign(
            "PUT", "/test%24file.text", "",
            headers("date", "Fri, 24 May 2013 00:00:00 GMT", "host", "examplebucket.s3.amazonaws.com",
                "x-amz-content-sha256", hash, "x-amz-date", "20130524T000000Z",
                "x-amz-storage-class", "REDUCED_REDUNDANCY"),
            hash, S3DOCS, "us-east-1", "s3", S3_TIME);
    assertThat(SigV4.encode("/test$file.text", true)).isEqualTo("/test%24file.text");
    assertThat(s.signature()).isEqualTo("98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd");
  }

  /** GET Bucket Lifecycle: a query parameter with no value. */
  @Test
  void s3GetBucketLifecycle() {
    String q = SigV4.query(Map.of("lifecycle", ""));
    assertThat(q).isEqualTo("lifecycle=");
    SigV4.Signed s =
        SigV4.sign(
            "GET", "/", q,
            headers("host", "examplebucket.s3.amazonaws.com", "x-amz-content-sha256", SigV4.EMPTY, "x-amz-date", "20130524T000000Z"),
            SigV4.EMPTY, S3DOCS, "us-east-1", "s3", S3_TIME);
    assertThat(s.signature()).isEqualTo("fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543");
  }

  /** GET Bucket (List Objects): two parameters, sorted. */
  @Test
  void s3ListObjects() {
    String q = SigV4.query(Map.of("prefix", "J", "max-keys", "2"));
    assertThat(q).isEqualTo("max-keys=2&prefix=J");
    SigV4.Signed s =
        SigV4.sign(
            "GET", "/", q,
            headers("host", "examplebucket.s3.amazonaws.com", "x-amz-content-sha256", SigV4.EMPTY, "x-amz-date", "20130524T000000Z"),
            SigV4.EMPTY, S3DOCS, "us-east-1", "s3", S3_TIME);
    assertThat(s.signature()).isEqualTo("34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7");
  }

  /** The presigned URL of the documentation: GET /test.txt, valid for 86400 seconds. */
  @Test
  void s3PresignedUrl() {
    String q =
        SigV4.presign(
            "GET", "examplebucket.s3.amazonaws.com", "/test.txt", Map.of(), S3DOCS, "us-east-1", "s3", 86400, S3_TIME);
    assertThat(q)
        .isEqualTo(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256"
                + "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
                + "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host"
                + "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
  }

  // ---------------------------------------------------------------- encoding

  @Test
  void encodingKeepsOnlyTheUnreservedCharacters() {
    assertThat(SigV4.encode("a b/c~d-e_f.g*h'i(j)k+l", true)).isEqualTo("a%20b/c~d-e_f.g%2Ah%27i%28j%29k%2Bl");
    assertThat(SigV4.encode("a/b", false)).isEqualTo("a%2Fb");
    assertThat(SigV4.encode("é€", false)).isEqualTo("%C3%A9%E2%82%AC");
  }

  @Test
  void theSecretNeverShowsInTheCredentialsText() {
    assertThat(S3DOCS.toString()).doesNotContain("wJalr").contains("AKIAIOSFODNN7EXAMPLE");
  }
}
