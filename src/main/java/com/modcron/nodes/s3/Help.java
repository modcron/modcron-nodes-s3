// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

/** Help texts the S3 node types share. */
final class Help {
  private Help() {}

  static final String STORAGE =
      "The S3 storage service to use. Create an S3 storage service under Services: it holds the"
          + " access key, the secret key, the region and, for a service that is not Amazon's, the"
          + " endpoint. Nodes hold no key.";

  static final String NOT_TRIED =
      " Not yet tried against a real Amazon S3 or another provider: its tests run against a MinIO"
          + " server and stand-ins.";
}
