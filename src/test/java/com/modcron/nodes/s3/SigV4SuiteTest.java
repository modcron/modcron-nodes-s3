// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URLDecoder;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * The signing against AWS's published Signature Version 4 test suite (in
 * {@code src/test/resources/aws4_testsuite}, with its licence): for every vector there, the
 * canonical request, the string to sign and the Authorization header made here must be AWS's. The
 * path in a vector's canonical request is taken as given (the suite also tests the path rules of
 * other services, such as dot segments; S3 sends its path as it is), but the query, the headers and
 * the payload hash are made here from the request.
 */
class SigV4SuiteTest {
  static final SigV4.Credentials CREDENTIALS =
      new SigV4.Credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", null);

  static Path suite() throws URISyntaxException {
    return Paths.get(SigV4SuiteTest.class.getResource("/aws4_testsuite/NOTICE").toURI()).getParent();
  }

  @Test
  void everyVectorOfTheSuiteSignsAsAwsDoes() throws Exception {
    List<String> failures = new ArrayList<>();
    int checked = 0;
    try (Stream<Path> dirs = Files.list(suite())) {
      for (Path dir : dirs.filter(Files::isDirectory).sorted().toList()) {
        String name = dir.getFileName().toString();
        if (!Files.exists(dir.resolve(name + ".authz"))) {
          continue; // a folder of folders
        }
        checked++;
        try {
          check(dir, name);
        } catch (AssertionError | RuntimeException e) {
          failures.add(name + ": " + e.getMessage());
        }
      }
    }
    assertThat(checked).as("vectors found").isGreaterThanOrEqualTo(20);
    assertThat(failures).as("vectors that did not sign as AWS does").isEmpty();
  }

  static String read(Path dir, String name, String ext) throws IOException {
    return Files.readString(dir.resolve(name + "." + ext), StandardCharsets.UTF_8);
  }

  static void check(Path dir, String name) throws IOException {
    String req = read(dir, name, "req").replace("\r\n", "\n");
    String[] halves = req.split("\n\n", 2);
    String[] lines = halves[0].split("\n");
    String body = halves.length > 1 ? halves[1] : "";
    String[] first = lines[0].split(" ");
    String method = first[0];
    String target = first[1];
    int q = target.indexOf('?');
    String rawQuery = q < 0 ? "" : target.substring(q + 1);
    // headers: a folded line goes on the one before it; the same name twice is joined with commas
    Map<String, String> headers = new LinkedHashMap<>();
    String last = null;
    for (int i = 1; i < lines.length; i++) {
      String l = lines[i];
      if (l.startsWith(" ") || l.startsWith("\t")) {
        headers.put(last, headers.get(last) + " " + l.strip());
        continue;
      }
      int c = l.indexOf(':');
      String n = l.substring(0, c).toLowerCase();
      String v = l.substring(c + 1).strip();
      headers.merge(n, v, (a, b) -> a + "," + b);
      last = n;
    }
    String[] creq = read(dir, name, "creq").split("\n", -1);
    // the query is made here: every pair decoded, then encoded as AWS says, sorted
    List<String[]> pairs = new ArrayList<>();
    if (!rawQuery.isEmpty()) {
      for (String p : rawQuery.split("&")) {
        int e = p.indexOf('=');
        pairs.add(
            new String[] {
              URLDecoder.decode(e < 0 ? p : p.substring(0, e), StandardCharsets.UTF_8),
              e < 0 ? "" : URLDecoder.decode(p.substring(e + 1), StandardCharsets.UTF_8)
            });
      }
    }
    String query = sorted(pairs);
    assertThat(query).as("canonical query").isEqualTo(creq[2]);
    String payload = SigV4.Hex.of(SigV4.sha256(body.getBytes(StandardCharsets.UTF_8)));
    Instant at = LocalDateTime.parse(headers.get("x-amz-date"), java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")).toInstant(ZoneOffset.UTC);
    SigV4.Credentials credentials = CREDENTIALS;
    for (String l : creq) { // a session token the signer adds as a header (the .req does not hold it)
      if (l.startsWith("x-amz-security-token:") && !headers.containsKey("x-amz-security-token")) {
        credentials = new SigV4.Credentials(CREDENTIALS.accessKey(), CREDENTIALS.secretKey(), l.substring(l.indexOf(':') + 1));
      }
    }
    SigV4.Signed s = SigV4.sign(method, creq[1], query, headers, payload, credentials, "us-east-1", "service", at);
    assertThat(s.canonicalRequest()).as("canonical request").isEqualTo(read(dir, name, "creq"));
    assertThat(s.stringToSign()).as("string to sign").isEqualTo(read(dir, name, "sts"));
    assertThat(s.authorization()).as("authorization").isEqualTo(read(dir, name, "authz"));
  }

  private static String sorted(List<String[]> pairs) {
    List<String[]> enc = new ArrayList<>();
    for (String[] p : pairs) {
      enc.add(new String[] {SigV4.encode(p[0], false), SigV4.encode(p[1], false)});
    }
    enc.sort((a, b) -> a[0].equals(b[0]) ? a[1].compareTo(b[1]) : a[0].compareTo(b[0]));
    List<String> out = new ArrayList<>();
    for (String[] p : enc) {
      out.add(p[0] + "=" + p[1]);
    }
    return String.join("&", out);
  }
}
