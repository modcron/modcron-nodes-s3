// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A large object is read for as long as it keeps coming: the call's time limit bounds only the
 * answer's start, and a body that stops coming is ended in words after the idle limit. Against a
 * stand-in whose object arrives slowly but steadily, over longer than the time limit.
 */
class SteadyGetTest {
  HttpServer server;
  volatile boolean stall;

  @BeforeEach
  void up() throws Exception {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext(
        "/",
        x -> {
          x.getResponseHeaders().add("Content-Type", "application/octet-stream");
          x.getResponseHeaders().add("ETag", "\"steady\"");
          x.sendResponseHeaders(200, 0); // of unknown length
          try (var out = x.getResponseBody()) {
            for (int i = 0; i < 10; i++) {
              out.write(new byte[1024]);
              out.flush();
              Thread.sleep(stall ? 60_000 : 330);
            }
          } catch (Exception e) {
            // the client went
          }
        });
    server.start();
    S3Api.readLimitForTests = Duration.ofSeconds(1);
  }

  @AfterEach
  void down() {
    S3Api.readLimitForTests = null;
    server.stop(0);
  }

  NodeHarness.Builder node() {
    return NodeHarness.of(S3.class)
        .config(Map.of("storage", "store", "bucket", "bkt", "operation", "get object", "key", "big.bin"))
        .service(
            "store",
            new S3Storage(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                "us-east-1",
                "AKTEST",
                "secret-key-for-test",
                null,
                "path-style",
                null,
                true));
  }

  @Test
  void anObjectThatArrivesSteadilyOverLongerThanTheTimeLimitIsReadWhole() throws Exception {
    // 10 KiB over about 3.3 s with a limit of 1 s: every pause is shorter than the limit
    try (NodeHarness h = node().start()) {
      h.send("{}");
      Message m = h.next("out", Duration.ofSeconds(30));
      assertThat(m.attachments().get("big.bin").copyBytes()).hasSize(10 * 1024);
    }
  }

  @Test
  void anObjectThatStopsComingIsEndedInWordsAfterTheIdleLimit() throws Exception {
    stall = true;
    try (NodeHarness h = node().start()) {
      long t0 = System.nanoTime();
      h.send("{}");
      // a read is tried again after a stall (5 tries, with waits between), so the words come after them
      String what = h.next("error", Duration.ofSeconds(90)).error().what();
      assertThat(what).containsIgnoringCase("no more of it came for 1 s");
      assertThat((System.nanoTime() - t0) / 1_000_000).isGreaterThan(900L);
    }
  }
}
