// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallHeap;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The limit test: on the smallest server (a 128 MB heap, working memory as a server sizes it), two
 * streams of 2 GiB are put at once and read back at once, through the S3 node and a real MinIO:
 * each arrives whole (its SHA-256 is the one that was sent) and nothing ends the JVM.
 */
class LimitTest {

  @Test
  void twoStreamsOfTwoGbPutAndReadAtOnceOn512Mb() throws Exception {
    TestMinio.requireBinary();
    SmallHeap.Result r = Heap512.run(3600, TwoAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoStreamsOfTwoGibPutAndReadAtOnceOnA128MbHeap() throws Exception {
    TestMinio.requireBinary();
    SmallHeap.Result r = SmallHeap.run("-Xmx128m", 3600, TwoAtTheLimit.class);
    System.out.println(r.output());
    assertThat(r.outOfMemory()).as(r.output()).isFalse();
    assertThat(r.exitCode()).as(r.output()).isZero();
  }
}
