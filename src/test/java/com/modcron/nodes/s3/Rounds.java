// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.PollingTrigger;
import com.modcron.testing.NodeHarness;
import java.time.Duration;

/** Waiting, in real time, for S3 In's polls to be over. */
final class Rounds {
  private Rounds() {}

  /** Waits until no poll has ended for a short while and none is under way. */
  static void quiet() {
    long last = PollingTrigger.roundsEnded();
    long quietSince = System.nanoTime();
    long end = quietSince + Duration.ofMinutes(2).toNanos();
    while (System.nanoTime() - quietSince < Duration.ofMillis(200).toNanos()
        || !PollingTrigger.noRoundUnderWay()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("S3 In's polls did not end within 2 min");
      }
      sleep(10);
      long now = PollingTrigger.roundsEnded();
      if (now != last) {
        last = now;
        quietSince = System.nanoTime();
      }
    }
  }

  /** Starts the harness and waits for the poll at start to be over. */
  static NodeHarness started(NodeHarness.Builder b) {
    long before = PollingTrigger.roundsEnded();
    NodeHarness h = b.start();
    h.advance(Duration.ZERO); // the poll at start is a tick of the engine's schedule
    long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
    while (PollingTrigger.roundsEnded() <= before || !PollingTrigger.noRoundUnderWay()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("The poll at start did not end within 2 min");
      }
      sleep(5);
    }
    quiet();
    return h;
  }

  /** Moves the clock on and waits for what it set off. */
  static void advance(NodeHarness h, Duration d) {
    h.advance(d);
    quiet();
  }

  /** Waits, in real time, until done; at most 2 min. */
  static void until(java.util.function.BooleanSupplier done) {
    long end = System.nanoTime() + Duration.ofMinutes(2).toNanos();
    while (!done.getAsBoolean()) {
      if (System.nanoTime() > end) {
        throw new AssertionError("Not done within 2 min");
      }
      sleep(10);
    }
  }

  static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
