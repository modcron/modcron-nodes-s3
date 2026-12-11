// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.ServiceType;
import java.util.Locale;

/**
 * An S3 storage service: where the buckets are (Amazon S3 in a region, or the endpoint of an
 * S3-compatible service such as MinIO, Backblaze B2, Cloudflare R2 or Wasabi) and the key pair that
 * signs the requests. The S3 nodes name one; nodes hold no key.
 */
@ServiceType(
    id = "s3-storage",
    name = "S3 storage",
    description =
        "Object storage that speaks S3: Amazon S3, or a service of the same kind such as MinIO,"
            + " Backblaze B2, Cloudflare R2 or Wasabi. It holds the access key and secret key the"
            + " S3 nodes sign their requests with, the region, and for a service that is not"
            + " Amazon's its endpoint. Make a key for Modcron alone, allowed only the buckets and"
            + " actions the flows need.",
    icon = "bucket")
public record S3Storage(
    @Field(
            label = "Endpoint",
            help =
                "Leave empty for Amazon S3 (the address is made from the region). For a service"
                    + " that is not Amazon's, its S3 address, such as https://minio.example.com:9000"
                    + " or https://s3.eu-central-003.backblazeb2.com. Put no key in it: they have"
                    + " their own fields.")
        String endpoint,
    @Field(
            label = "Region",
            defaultValue = "\"us-east-1\"",
            required = true,
            help =
                "The region the requests are signed for, such as eu-west-1. Amazon S3 needs the"
                    + " region the bucket is in. MinIO takes any (us-east-1 is its own default);"
                    + " Cloudflare R2 wants auto; Backblaze B2 wants the one in its endpoint, such"
                    + " as eu-central-003.")
        String region,
    @Field(
            label = "Access key",
            required = true,
            help =
                "The access key id of the key pair, such as AKIA... for Amazon. It names the key"
                    + " and is not secret by itself; the secret key below is.")
        String accessKey,
    @Field(
            label = "Secret key",
            kind = FieldKind.SECRET,
            required = true,
            help =
                "The secret access key. Kept in the server's encrypted secrets file; never shown again, never"
                    + " written to a log line, an error or a Modcron message. A new secret key is"
                    + " used from the next call on, with no reset. A presigned URL made with it"
                    + " works only while this key does.")
        String secretKey,
    @Field(
            label = "Session token",
            kind = FieldKind.SECRET,
            help =
                "Optional. For temporary keys (Amazon's STS, an assumed role): the token that goes"
                    + " with them. Leave empty for ordinary keys. A temporary key ends when its"
                    + " token does, so the service then needs a new one.")
        String sessionToken,
    @Field(
            label = "Addressing",
            kind = FieldKind.SELECT,
            options = {"automatic", "path-style", "virtual-hosted"},
            defaultValue = "\"automatic\"",
            help =
                "Where the bucket's name goes. path-style: in the path (https://host/bucket/key),"
                    + " which MinIO and most self-hosted services want. virtual-hosted: in the host"
                    + " name (https://bucket.host/key), which needs the bucket name in DNS (and,"
                    + " for a service of your own, a wildcard name). automatic: virtual-hosted for"
                    + " Amazon S3 (path-style for a bucket whose name cannot be a host name, such"
                    + " as one with dots), path-style for any other endpoint.")
        String addressing,
    @Field(
            label = "Default bucket",
            help =
                "Optional. The bucket the nodes use when they name none. Nodes may name another.")
        String bucket,
    @Field(
            label = "Check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "true",
            help =
                "On (the default): the server's certificate is checked against the authorities the"
                    + " Modcron server trusts. Off: any certificate is taken, whoever signed it,"
                    + " which lets anyone on the way read or change what is sent (the key itself"
                    + " is never sent, only signatures) - only for a service on a network you trust"
                    + " whose certificate cannot be added to the server's trusted ones, such as a"
                    + " MinIO with a self-signed certificate. Better: add the certificate to"
                    + " modcron.tls.extra-certificates.")
        Boolean checkCertificate) {

  /** Amazon S3's own address for a region. */
  public static final String AWS = "Amazon S3";

  /** The service's endpoint, blank for Amazon S3. */
  public String endpointText() {
    return endpoint == null ? "" : endpoint.strip();
  }

  /** The region, us-east-1 when none is set. */
  public String regionText() {
    return region == null || region.isBlank() ? "us-east-1" : region.strip();
  }

  /** Whether the server's certificate is checked (it is, unless the service says otherwise). */
  public boolean checksCertificates() {
    return !Boolean.FALSE.equals(checkCertificate);
  }

  /** The addressing, automatic when none is set. */
  public String addressingText() {
    return addressing == null || addressing.isBlank() ? "automatic" : addressing.strip().toLowerCase(Locale.ROOT);
  }

  /** Without the keys: for anything printed. */
  @Override
  public String toString() {
    return "S3Storage[endpoint="
        + (endpointText().isEmpty() ? AWS : endpointText())
        + ", region="
        + regionText()
        + "]";
  }
}
