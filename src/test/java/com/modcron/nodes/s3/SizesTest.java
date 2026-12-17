// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Field;
import java.lang.reflect.RecordComponent;
import org.junit.jupiter.api.Test;

/** Sizes shown to people say KB, MB and GB (of 1,024), never KiB, MiB or GiB. */
class SizesTest {

  @Test
  void sizesInWordsAreBytesThenKbMbAndGb() {
    assertThat(Support.size(1)).isEqualTo("1 byte");
    assertThat(Support.size(1023)).isEqualTo("1023 bytes");
    assertThat(Support.size(1536)).isEqualTo("1.5 KB");
    assertThat(Support.size(8L << 20)).isEqualTo("8 MB");
    assertThat(Support.size(5L << 30)).isEqualTo("5 GB");
  }

  @Test
  void noFieldSaysKibMibOrGib() {
    for (Class<?> config : new Class<?>[] {S3.Config.class, S3In.Config.class, S3Storage.class}) {
      for (RecordComponent c : config.getRecordComponents()) {
        Field f = c.getAnnotation(Field.class);
        if (f == null) {
          continue;
        }
        assertThat(f.label() + " " + f.help())
            .as(config.getSimpleName() + "." + c.getName())
            .doesNotContain("KiB")
            .doesNotContain("MiB")
            .doesNotContain("GiB");
      }
    }
  }
}
