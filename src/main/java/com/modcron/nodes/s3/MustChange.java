// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.node.NodeError;

/**
 * A failure that lasts until someone changes a setting or something at the service. S3 In tells it
 * from a passing fault by this type: a new refusal of that sort must be one too, or the trigger's
 * alarm calls it an outage.
 */
class MustChange extends NodeError {
  private static final long serialVersionUID = 1L;

  MustChange(String what) {
    super(what);
  }

  MustChange(String what, Throwable cause) {
    super(what, cause);
  }
}
