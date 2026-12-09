// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * AWS Signature Version 4, written out by hand (no AWS SDK): the signature of a request, in its
 * Authorization header, and of a presigned address, in its query. Pure: nothing here reads a clock
 * or a service, so it is checked against the vectors AWS publishes.
 *
 * <p>Nothing the signature is made of is ever logged: the secret key only goes into the key's
 * HMAC chain.
 */
final class SigV4 {
  private SigV4() {}

  static final String ALGORITHM = "AWS4-HMAC-SHA256";

  /** What a signed request says of its body when the body is not signed (a presigned address). */
  static final String UNSIGNED = "UNSIGNED-PAYLOAD";

  static final DateTimeFormatter STAMP =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

  /** The SHA-256 of nothing: the payload hash of a request with no body. */
  static final String EMPTY = hex(sha256(new byte[0]));

  /** The key pair a request is signed with; the secrets stay out of {@code toString}. */
  record Credentials(String accessKey, String secretKey, String sessionToken) {
    @Override
    public String toString() {
      return "Credentials[accessKey=" + accessKey + "]";
    }
  }

  /** A signed request's Authorization header, and the pieces it was made of (for tests). */
  record Signed(
      String authorization,
      String signature,
      String signedHeaders,
      String canonicalRequest,
      String stringToSign) {}

  /**
   * Signs a request.
   *
   * @param canonicalUri the path as it is sent, already percent-encoded (S3 encodes once)
   * @param canonicalQuery the query as it is sent, names and values encoded, sorted ({@link
   *     #query})
   * @param headers the headers to sign, names in lower case; must hold {@code host} and {@code
   *     x-amz-date}
   * @param payloadHash the hex SHA-256 of the body, or {@link #UNSIGNED}
   */
  static Signed sign(
      String method,
      String canonicalUri,
      String canonicalQuery,
      Map<String, String> headers,
      String payloadHash,
      Credentials credentials,
      String region,
      String service,
      Instant at) {
    SortedMap<String, String> sorted = new TreeMap<>();
    headers.forEach((k, v) -> sorted.put(k.toLowerCase(Locale.ROOT), squeeze(v)));
    if (credentials.sessionToken() != null && !credentials.sessionToken().isEmpty()) {
      sorted.putIfAbsent("x-amz-security-token", credentials.sessionToken());
    }
    StringBuilder canonicalHeaders = new StringBuilder();
    StringBuilder names = new StringBuilder();
    for (Map.Entry<String, String> h : sorted.entrySet()) {
      canonicalHeaders.append(h.getKey()).append(':').append(h.getValue()).append('\n');
      if (names.length() > 0) {
        names.append(';');
      }
      names.append(h.getKey());
    }
    String canonicalRequest =
        method
            + "\n"
            + canonicalUri
            + "\n"
            + canonicalQuery
            + "\n"
            + canonicalHeaders
            + "\n"
            + names
            + "\n"
            + payloadHash;
    String scope = DAY.format(at) + "/" + region + "/" + service + "/aws4_request";
    String toSign =
        ALGORITHM
            + "\n"
            + STAMP.format(at)
            + "\n"
            + scope
            + "\n"
            + hex(sha256(canonicalRequest.getBytes(StandardCharsets.UTF_8)));
    String signature = hex(hmac(signingKey(credentials.secretKey(), at, region, service), toSign));
    String authorization =
        ALGORITHM
            + " Credential="
            + credentials.accessKey()
            + "/"
            + scope
            + ", SignedHeaders="
            + names
            + ", Signature="
            + signature;
    return new Signed(authorization, signature, names.toString(), canonicalRequest, toSign);
  }

  /**
   * The query of a presigned address: the given parameters and the signing ones, sorted, with
   * {@code X-Amz-Signature} added last. Only the host is signed (the body is {@link #UNSIGNED}).
   *
   * @param params the request's own query parameters (names and values not yet encoded)
   */
  static String presign(
      String method,
      String host,
      String canonicalUri,
      Map<String, String> params,
      Credentials credentials,
      String region,
      String service,
      long expiresSeconds,
      Instant at) {
    Map<String, String> q = new TreeMap<>(params);
    String scope = DAY.format(at) + "/" + region + "/" + service + "/aws4_request";
    q.put("X-Amz-Algorithm", ALGORITHM);
    q.put("X-Amz-Credential", credentials.accessKey() + "/" + scope);
    q.put("X-Amz-Date", STAMP.format(at));
    q.put("X-Amz-Expires", Long.toString(expiresSeconds));
    q.put("X-Amz-SignedHeaders", "host");
    if (credentials.sessionToken() != null && !credentials.sessionToken().isEmpty()) {
      q.put("X-Amz-Security-Token", credentials.sessionToken());
    }
    String canonicalQuery = query(q);
    Signed s =
        sign(
            method,
            canonicalUri,
            canonicalQuery,
            Map.of("host", host),
            UNSIGNED,
            credentials,
            region,
            service,
            at);
    return canonicalQuery + "&X-Amz-Signature=" + s.signature();
  }

  /** Names and values percent-encoded, sorted by name then value, joined as {@code a=b&c=d}. */
  static String query(Map<String, String> params) {
    List<String[]> pairs = new ArrayList<>();
    for (Map.Entry<String, String> e : params.entrySet()) {
      if (e.getValue() != null) {
        pairs.add(new String[] {encode(e.getKey(), false), encode(e.getValue(), false)});
      }
    }
    pairs.sort((a, b) -> a[0].equals(b[0]) ? a[1].compareTo(b[1]) : a[0].compareTo(b[0]));
    StringBuilder b = new StringBuilder();
    for (String[] p : pairs) {
      if (b.length() > 0) {
        b.append('&');
      }
      b.append(p[0]).append('=').append(p[1]);
    }
    return b.toString();
  }

  /**
   * Percent-encodes as AWS says: letters, digits and {@code - _ . ~} stay, everything else is
   * {@code %XX} in capitals (UTF-8). A {@code /} stays when {@code keepSlash} (a path).
   */
  static String encode(String s, boolean keepSlash) {
    StringBuilder b = new StringBuilder(s.length() + 8);
    for (byte c : s.getBytes(StandardCharsets.UTF_8)) {
      int x = c & 0xff;
      if ((x >= 'A' && x <= 'Z')
          || (x >= 'a' && x <= 'z')
          || (x >= '0' && x <= '9')
          || x == '-'
          || x == '_'
          || x == '.'
          || x == '~'
          || (keepSlash && x == '/')) {
        b.append((char) x);
      } else {
        b.append('%').append(Character.toUpperCase(Character.forDigit(x >> 4, 16)))
            .append(Character.toUpperCase(Character.forDigit(x & 0xf, 16)));
      }
    }
    return b.toString();
  }

  /** A header value with the spaces trimmed and runs of spaces made one, as AWS canonicalises. */
  private static String squeeze(String v) {
    return v.strip().replaceAll("\\s+", " ");
  }

  static byte[] signingKey(String secret, Instant at, String region, String service) {
    byte[] k = hmac(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), DAY.format(at));
    k = hmac(k, region);
    k = hmac(k, service);
    return hmac(k, "aws4_request");
  }

  static byte[] hmac(byte[] key, String data) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(key, "HmacSHA256"));
      return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("HmacSHA256 is not available", e);
    }
  }

  private static String hex(byte[] b) {
    return Hex.of(b);
  }

  static byte[] sha256(byte[] b) {
    return digest().digest(b);
  }

  static MessageDigest digest() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  /** Lower-case hex. */
  static final class Hex {
    private Hex() {}

    static String of(byte[] b) {
      char[] out = new char[b.length * 2];
      for (int i = 0; i < b.length; i++) {
        out[2 * i] = Character.forDigit((b[i] >> 4) & 0xf, 16);
        out[2 * i + 1] = Character.forDigit(b[i] & 0xf, 16);
      }
      return new String(out);
    }
  }
}
