// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.Test;

/** The built plugin jar, as a server gets it: the kit relocated, the licences and descriptors in it. */
class JarIT {
  static Path jar() {
    Path jar = Path.of(System.getProperty("plugin.jar"));
    assertThat(jar).exists();
    return jar;
  }

  static String text(JarFile j, String name) throws Exception {
    ZipEntry e = j.getEntry(name);
    assertThat(e).as(name).isNotNull();
    return new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
  }

  @Test
  void theKitIsRelocatedAndNoOtherLibraryIsInside() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      List<String> classes = j.stream().map(ZipEntry::getName).filter(n -> n.endsWith(".class")).toList();
      assertThat(classes).noneMatch(n -> n.startsWith("com/modcron/kit/"));
      assertThat(classes).contains("com/modcron/nodes/s3/kit/KitHttp.class", "com/modcron/nodes/s3/kit/PollingTrigger.class");
      assertThat(classes).allMatch(n -> n.startsWith("com/modcron/nodes/s3/"));
      assertThat(classes).noneMatch(n -> n.contains("amazonaws") || n.startsWith("software/amazon"));
    }
  }

  @Test
  void theLicenceAndNoticeTravelInTheJarAndNameTheKit() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      assertThat(text(j, "META-INF/LICENSE")).contains("Apache License").contains("Version 2.0");
      String notice = text(j, "META-INF/NOTICE");
      assertThat(notice).contains("Copyright 2026 Luumo Factory Limited").contains("Modcron plugin kit").contains("MinIO");
      assertThat(notice).contains("never in the jar");
      // MinIO (AGPL) is a test tool only: nothing of it is in the jar
      List<String> names = j.stream().map(ZipEntry::getName).toList();
      assertThat(names).noneMatch(n -> n.toLowerCase().contains("minio"));
    }
  }

  @Test
  void theDescriptorsAreThere() throws Exception {
    try (JarFile j = new JarFile(jar().toFile())) {
      var a = j.getManifest().getMainAttributes();
      assertThat(a.getValue("Modcron-Plugin-Id")).isEqualTo("modcron-nodes-s3");
      assertThat(a.getValue("Modcron-Plugin-Version")).isNotBlank();
      assertThat(a.getValue("Modcron-Node-API-Version")).as("the processor writes it, not the manifest").isNull();
      assertThat(text(j, "META-INF/modcron/node-types")).contains("com.modcron.nodes.s3.S3").contains("com.modcron.nodes.s3.S3In");
      assertThat(text(j, "META-INF/modcron/node-api-version")).isNotBlank();
    }
  }
}
