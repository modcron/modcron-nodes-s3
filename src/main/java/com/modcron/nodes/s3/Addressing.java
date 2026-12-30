// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.node.NodeError;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;

/**
 * Where an S3 storage service's requests go: Amazon's address for a region, or a custom endpoint,
 * and where a bucket's name goes in it, in the path ("path-style") or in the host name
 * ("virtual-hosted"). Pure: it makes addresses and opens no connection.
 */
final class Addressing {
  private final S3Storage settings;
  private final boolean aws;
  private final String scheme;
  private final String endpointHost;
  private final int port;
  private final String endpointPath;

  private Addressing(
      S3Storage settings, boolean aws, String scheme, String host, int port, String endpointPath) {
    this.settings = settings;
    this.aws = aws;
    this.scheme = scheme;
    this.endpointHost = host;
    this.port = port;
    this.endpointPath = endpointPath;
  }

  /** Where a request goes: the base address, the Host header and the path under the base. */
  record Target(String base, String hostHeader, String endpointPath, String path) {
    /** The path as sent and signed: under the endpoint's own path, if it has one. */
    String canonicalPath() {
      return endpointPath + path;
    }
  }

  static Addressing of(S3Storage settings, String serviceName) throws NodeError {
    String endpoint = settings.endpointText();
    if (endpoint.isEmpty()) {
      String region = settings.regionText();
      String host =
          "s3." + region + (region.startsWith("cn-") ? ".amazonaws.com.cn" : ".amazonaws.com");
      return new Addressing(settings, true, "https", host, -1, "");
    }
    URI u;
    try {
      u = new URI(endpoint.replaceAll("/+$", ""));
    } catch (URISyntaxException e) {
      throw new MustChange(
          "The endpoint of the S3 storage service '"
              + serviceName
              + "' is not an address: "
              + e.getReason());
    }
    String s = u.getScheme() == null ? "" : u.getScheme().toLowerCase(Locale.ROOT);
    if (!(s.equals("http") || s.equals("https")) || u.getHost() == null) {
      throw new MustChange(
          "The endpoint of the S3 storage service '"
              + serviceName
              + "' must start with http:// or https://, such as https://minio.example.com:9000");
    }
    if (u.getRawUserInfo() != null || u.getRawQuery() != null || u.getRawFragment() != null) {
      throw new MustChange(
          "The endpoint of the S3 storage service '"
              + serviceName
              + "' has a user, a query or a # in it: give the keys in their own fields");
    }
    return new Addressing(
        settings,
        false,
        s,
        u.getHost().toLowerCase(Locale.ROOT),
        u.getPort(),
        u.getRawPath() == null ? "" : u.getRawPath());
  }

  private boolean virtualHosted(String bucket) throws NodeError {
    return switch (settings.addressingText()) {
      case "virtual-hosted" -> {
        if (!S3Api.DNS_BUCKET.matcher(bucket).matches()) {
          throw new MustChange(
              "The bucket '"
                  + bucket
                  + "' cannot be a host name (lower case letters, digits and hyphens only), so it"
                  + " cannot be addressed virtual-hosted: set the S3 storage service's Addressing"
                  + " to path-style");
        }
        yield true;
      }
      case "path-style" -> false;
      default -> aws && S3Api.DNS_BUCKET.matcher(bucket).matches();
    };
  }

  /** The target of a bucket (key null) or of an object. */
  Target target(String bucket, String key) throws NodeError {
    S3Api.checkBucket(bucket);
    boolean virtual = virtualHosted(bucket);
    String authority = (virtual ? bucket + "." : "") + endpointHost;
    String withPort = port >= 0 ? authority + ":" + port : authority;
    boolean defaultPort =
        port < 0
            || (scheme.equals("https") && port == 443)
            || (scheme.equals("http") && port == 80);
    String hostHeader = defaultPort ? authority : withPort;
    String base = scheme + "://" + withPort + endpointPath;
    StringBuilder p = new StringBuilder();
    if (!virtual) {
      p.append('/').append(SigV4.encode(bucket, false));
    }
    if (key != null) {
      p.append('/').append(SigV4.encode(S3Api.checkKey(key), true));
    } else if (virtual) {
      p.append('/');
    }
    return new Target(base, hostHeader, endpointPath, p.toString());
  }
}
