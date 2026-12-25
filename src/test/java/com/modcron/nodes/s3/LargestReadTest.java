// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.testing.SmallHeap;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Two reads at once with the largest settings on the smallest server: in a JVM of its own with a
 * 128 MB heap, on the image's collector, with a server's memory shares, two S3 nodes at once read
 * two objects into attachments with Largest object at its most, then as streams with Part size at
 * its most ({@link TwoReadsAtTheLargest}). Each read ends in the whole object or in words, never
 * in the end of the JVM, five times over, for objects that fit the working memory side by side
 * (8 MB each) and for objects each given working memory only alone (24 MB each); and one read
 * alone of an object as large as the server's working memory.
 *
 * <p>That an object is held once while it is read, not twice, is shown by {@link HeldOnceTest}.
 */
class LargestReadTest {
  /** The sizes of the two objects, in MB, each run in its own JVM five times. */
  static final int[] OBJECT_MB = {8, 24};

  @Test
  void twoReadsAtOnceWithTheLargestSettingsEndInTheObjectOrInWordsOn512Mb() throws Exception {
    TestMinio.requireBinary();
    for (int mb : OBJECT_MB) {
      for (int run = 1; run <= 5; run++) {
        SmallHeap.Result r =
            Heap512.run(600, TwoReadsAtTheLargest.class, Integer.toString(mb));
        System.out.println(mb + " MB, run " + run + " of 5:\n" + r.output());
        assertThat(r.outOfMemory()).as(mb + " MB, run " + run + ": " + r.output()).isFalse();
        assertThat(r.exitCode()).as(mb + " MB, run " + run + ": " + r.output()).isZero();
      }
    }
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void twoReadsAtOnceWithTheLargestSettingsEndInTheObjectOrInWordsOnA128MbHeap() throws Exception {
    TestMinio.requireBinary();
    for (int mb : OBJECT_MB) {
      for (int run = 1; run <= 5; run++) {
        SmallHeap.Result r =
            SmallHeap.run(SmallHeap.HEAP, 600, TwoReadsAtTheLargest.class, Integer.toString(mb));
        System.out.println(mb + " MB, run " + run + " of 5:\n" + r.output());
        assertThat(r.outOfMemory()).as(mb + " MB, run " + run + ": " + r.output()).isFalse();
        assertThat(r.exitCode()).as(mb + " MB, run " + run + ": " + r.output()).isZero();
      }
    }
  }

  @Test
  void oneReadOfAnObjectAsLargeAsTheWorkingMemoryEndsInTheObjectOrInWordsOn512Mb() throws Exception {
    TestMinio.requireBinary();
    for (int run = 1; run <= 5; run++) {
      SmallHeap.Result r = Heap512.run(600, TwoReadsAtTheLargest.class, "share", "one");
      System.out.println("One object of the working memory, run " + run + " of 5:\n" + r.output());
      assertThat(r.outOfMemory()).as("run " + run + ": " + r.output()).isFalse();
      assertThat(r.exitCode()).as("run " + run + ": " + r.output()).isZero();
    }
  }

  /** The smaller-server case: best effort. */
  @Tag("below-floor")
  @Test
  void oneReadOfAnObjectAsLargeAsTheWorkingMemoryEndsInTheObjectOrInWordsOnA128MbHeap() throws Exception {
    TestMinio.requireBinary();
    for (int run = 1; run <= 5; run++) {
      SmallHeap.Result r = SmallHeap.run(SmallHeap.HEAP, 600, TwoReadsAtTheLargest.class, "share", "one");
      System.out.println("One object of the working memory, run " + run + " of 5:\n" + r.output());
      assertThat(r.outOfMemory()).as("run " + run + ": " + r.output()).isFalse();
      assertThat(r.exitCode()).as("run " + run + ": " + r.output()).isZero();
    }
  }
}
