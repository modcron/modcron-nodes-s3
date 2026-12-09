// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.kit.Sleeper;
import com.modcron.kit.testing.PollerMatrix;
import com.modcron.node.NodeType;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The kit's poller matrix against S3 In: outage, refused sign-in, stuck, disabled, first run, upgrade. */
class PollerMatrixTest {

  /** S3 In whose calls do not wait: the matrix's clock stands still while a call waits. */
  @NodeType(id = "s3-in-matrix", name = "S3 In", category = "s3")
  public static class MatrixIn extends S3In {
    @Override
    public Sleeper waits() {
      return d -> {};
    }
  }

  @Test
  void s3InPassesEveryRow() throws Exception {
    ListFeed feed = new ListFeed();
    long[] clock = {1_700_000_000_000L};
    List<PollerMatrix.Row> rows =
        PollerMatrix.of(S3In.class)
            .harness(
                fake ->
                    NodeHarness.of(MatrixIn.class)
                        .config(Map.of("storage", "store", "bucket", "bkt", "lateMinutes", 0))
                        .service("store", new S3Storage(fake.base(), "us-east-1", "AKTEST", "secret-key-for-test", null, "path-style", null, true)))
            .script(
                fake -> {
                  feed.objects.clear(); // each row starts from an empty bucket
                  fake.on("GET", "/bkt", feed::answer);
                })
            .pollCall("GET", "/bkt")
            .newItem(
                fake -> {
                  clock[0] += 1000;
                  String key = "item-" + clock[0];
                  feed.add(key, clock[0]);
                  return key;
                })
            .itemId(m -> m.payload().path("key").asString())
            .run();
    Files.createDirectories(Path.of("target"));
    Files.writeString(Path.of("target", "poller-matrix-s3-in.txt"), PollerMatrix.table(rows));
    assertThat(rows).isNotEmpty();
  }
}
