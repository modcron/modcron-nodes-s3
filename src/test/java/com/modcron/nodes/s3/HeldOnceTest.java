// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.FakeService;
import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * An object read into an attachment is read into one array of its length, the working memory
 * reserved for it, and never copied: each further byte of an object costs the read about two bytes
 * of allocation (the HTTP client's own buffers, and the one array the object is held in). Read in
 * chunks and then joined, an object was held twice for a moment while only once was reserved: each
 * further byte cost three, and this test fails.
 *
 * <p>Two reads of different sizes on the smallest server's memory shares, one worker, one message
 * at a time, against a stand-in that sends each object with its length as an S3 service does.
 * Allocated counts the whole JVM, the engine's and the stand-in's own work too: what the two reads
 * share falls out of the difference between them, which is the cost of the bytes alone (a first
 * read, not measured, loads what any read needs).
 */
class HeldOnceTest {
  /** Two objects that fit the smallest server's working memory, reserved as any read. */
  static final long SMALL = 4L << 20;

  static final long LARGE = 14L << 20;

  @Test
  void eachFurtherByteOfAnObjectReadIntoAnAttachmentIsHeldOnce() throws Exception {
    try (FakeService s3 = FakeService.start()) {
      for (long size : new long[] {SMALL, LARGE}) {
        s3.on(
            "GET",
            "/bucket/" + size + ".bin",
            seen ->
                Answer.generated("", size, "")
                    .header("Content-Type", "application/octet-stream")
                    .header("ETag", "\"e" + size + "\"")
                    .withLength());
      }
      try (NodeHarness h =
          NodeHarness.of(S3.class)
              .smallestServer()
              .service(
                  "store",
                  new S3Storage(s3.base(), "us-east-1", "access", "secret-key-of-the-test", null, "path-style", null, true))
              .config(
                  Map.of(
                      "storage", "store",
                      "bucket", "bucket",
                      "operation", S3.GET,
                      "key", "{{payload.key}}",
                      "largestMib", S3.MAX_LARGEST_MIB))
              .start()) {
        // the first read also loads what any read needs (classes, the client): it is not measured
        for (long size : new long[] {SMALL, SMALL, LARGE}) {
          h.send("{\"key\":\"" + size + ".bin\"}");
          var out = h.next("out", Duration.ofSeconds(60));
          assertThat(out.attachments().get(size + ".bin").size()).isEqualTo(size);
        }
        String report = h.allocationReport();
        System.out.println(report);
        var small = h.handlerCalls().get(1);
        var large = h.handlerCalls().get(2);
        assertThat(small.reservedPeak()).as(report).isGreaterThanOrEqualTo(SMALL);
        assertThat(large.reservedPeak()).as(report).isGreaterThanOrEqualTo(LARGE);
        double perByte = (double) (large.allocated() - small.allocated()) / (LARGE - SMALL);
        System.out.printf("Each further byte of an object allocated %.2f bytes%n", perByte);
        // 2: the client's buffers and the one array; held twice it is 3
        assertThat(perByte).as(report).isLessThan(2.5);
      }
    }
  }
}
