// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * An S3 service's error answers in words: {@code <Error><Code>AccessDenied</Code><Message>Access
 * Denied</Message>...</Error>} becomes "S3 answered 403 AccessDenied: Access Denied", with what to
 * do about the codes people meet most. Never the request id, the host id or anything else the answer
 * carries, and a text that is not an S3 error answer is left to the kit's words.
 */
final class Words {
  private Words() {}

  private static final Pattern ERROR = Pattern.compile("<Error[ >]");

  /** The kit's hook: null leaves the answer to the kit's own words. */
  static String of(int status, String answer) {
    if (answer == null || !ERROR.matcher(answer).find()) {
      return null;
    }
    String code = element(answer, "Code");
    if (code == null) {
      return null;
    }
    String message = element(answer, "Message");
    StringBuilder w = new StringBuilder(S3Api.SERVICE + " answered " + status + " " + code);
    if (message != null && !message.isBlank()) {
      w.append(": ").append(Support.cut(message.strip(), 300));
    }
    String hint = hint(code, answer);
    if (hint != null) {
      w.append(" (").append(hint).append(')');
    }
    return w.toString();
  }

  /** Whether an answer says "slow down": the service did nothing and may be asked again. */
  static boolean slowDown(int status, String answer) {
    if (answer == null) {
      return false;
    }
    String code = element(answer, "Code");
    if (code == null) {
      return false;
    }
    return switch (code) {
      case "SlowDown", "SlowDownWrite", "SlowDownRead", "RequestLimitExceeded", "Throttling",
          "ThrottlingException", "TooManyRequests", "RequestThrottled" -> true;
      default -> false;
    };
  }

  /** The code of an error answer, or null. */
  static String code(String answer) {
    return answer == null ? null : element(answer, "Code");
  }

  private static String hint(String code, String answer) {
    switch (code) {
      case "SignatureDoesNotMatch":
        return "the secret key, the region or the endpoint does not fit the access key: check them"
            + " in the S3 storage service";
      case "InvalidAccessKeyId":
        return "the service does not know this access key: check the S3 storage service's access"
            + " key, and that it is the right service";
      case "InvalidToken", "ExpiredToken":
        return "the session token is wrong or has ended: give the S3 storage service a new one";
      case "RequestTimeTooSkewed":
        return "the clock of this server and the service's differ too much: set this server's"
            + " clock";
      case "AuthorizationHeaderMalformed", "AuthorizationQueryParametersError":
        {
          String region = element(answer, "Region");
          return region != null
              ? "the bucket is in the region " + region + ": set it in the S3 storage service"
              : "the region of the S3 storage service is not the one the bucket is in";
        }
      case "PermanentRedirect", "TemporaryRedirect":
        {
          String endpoint = element(answer, "Endpoint");
          return endpoint != null
              ? "the bucket is at " + endpoint + ": use that endpoint or region in the S3 storage service"
              : "the bucket is at another endpoint or region: check the S3 storage service";
        }
      case "NoSuchBucket":
        {
          String b = element(answer, "BucketName");
          return b != null ? "there is no bucket '" + b + "' for this key" : null;
        }
      case "AccessDenied":
        return "the key is not allowed this action on this bucket or key";
      case "EntityTooLarge":
        return "the object is larger than the service takes in one request or at all";
      case "EntityTooSmall":
        return "a part of a multipart upload other than the last is smaller than 5 MiB";
      case "XAmzContentSHA256Mismatch", "BadDigest":
        return "what the service received is not what was sent";
      default:
        return null;
    }
  }

  /** The text of the first {@code <name>...</name>}, entities decoded, or null. */
  static String element(String xml, String name) {
    Matcher m = Pattern.compile("<" + name + ">([^<]*)</" + name + ">").matcher(xml);
    return m.find() ? decode(m.group(1)) : null;
  }

  private static final Pattern NUMERIC = Pattern.compile("&#(x[0-9a-fA-F]+|[0-9]+);");

  static String decode(String s) {
    if (s.indexOf('&') < 0) {
      return s;
    }
    Matcher m = NUMERIC.matcher(s);
    StringBuilder b = new StringBuilder();
    while (m.find()) {
      String n = m.group(1);
      int cp;
      try {
        cp = n.startsWith("x") ? Integer.parseInt(n.substring(1), 16) : Integer.parseInt(n);
      } catch (NumberFormatException e) {
        cp = 0xFFFD;
      }
      m.appendReplacement(b, Matcher.quoteReplacement(Character.isValidCodePoint(cp) ? new String(Character.toChars(cp)) : "\uFFFD"));
    }
    m.appendTail(b);
    return b.toString()
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&");
  }

  /** Lower-cases a header name. */
  static String lower(String s) {
    return s.toLowerCase(Locale.ROOT);
  }
}
