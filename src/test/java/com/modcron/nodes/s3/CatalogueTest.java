// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.Configs;
import com.modcron.node.Problem;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** What the configuration window and bots see of this plugin's types, and their draft checks. */
class CatalogueTest {

  /** A bare "message": not "Modcron message", and not part of a name. */
  static final Pattern BARE_MESSAGE =
      Pattern.compile("(?i)(?<!modcron )(?<![-._])\\bmessages?\\b(?![-._:]|Id)");

  static List<NodeTypeInfo> load() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(S3.class, S3In.class, S3Storage.class).build();
    engine.start();
    try {
      return engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
  }

  @Test
  void everyTypeIsDescribedAndEveryFieldHasHelp() {
    List<NodeTypeInfo> types = load();
    assertThat(types).extracting(NodeTypeInfo::id).containsExactlyInAnyOrder("s3", "s3-in");
    for (NodeTypeInfo t : types) {
      assertThat(t.category()).as(t.id()).isEqualTo("files");
      assertThat(t.description()).as(t.id()).contains("Not yet tried against a real Amazon S3");
      var storage = t.fields().stream().filter(f -> f.name().equals("storage")).findFirst().orElseThrow();
      assertThat(storage.kind()).isEqualTo("service");
      assertThat(storage.serviceType()).isEqualTo("s3-storage");
      assertThat(storage.required()).isTrue();
      for (var f : t.fields()) {
        assertThat(f.label()).as(t.id() + "." + f.name()).isNotBlank();
        assertThat(f.help()).as(t.id() + "." + f.name()).isNotBlank();
        if (f.templates()) {
          assertThat(f.help()).as(t.id() + "." + f.name() + " says {{path}}").contains("{{path}}");
        }
      }
    }
  }

  @Test
  void theServiceHoldsTheKeysAsSecretsAndPrintsNone() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(S3Storage.class).build();
    engine.start();
    try {
      var s = engine.monitor().serviceTypes().stream().filter(x -> x.id().equals("s3-storage")).findFirst().orElseThrow();
      var secrets = s.fields().stream().filter(f -> f.kind().equals("secret")).map(f -> f.name()).toList();
      assertThat(secrets).containsExactly("secretKey", "sessionToken");
      assertThat(s.fields().stream().filter(f -> f.name().equals("secretKey")).findFirst().get().required()).isTrue();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    assertThat(new S3Storage("", "eu-west-1", "AKIAEXAMPLE", "the-secret-key", "the-token", null, null, null).toString())
        .doesNotContain("the-secret-key").doesNotContain("the-token").doesNotContain("AKIAEXAMPLE").contains("Amazon S3").contains("eu-west-1");
  }

  @Test
  void theS3NodeHasAStreamInAndAStreamOutAndS3InIsATrigger() {
    NodeTypeInfo s3 = load().stream().filter(t -> t.id().equals("s3")).findFirst().get();
    assertThat(s3.streamInputs()).containsExactly("body");
    assertThat(s3.streamOutputs()).containsExactly("stream");
    NodeTypeInfo in = load().stream().filter(t -> t.id().equals("s3-in")).findFirst().get();
    assertThat(in.kind()).isEqualTo("trigger");
    assertThat(in.triggerable()).isTrue();
  }

  @Test
  void textsSayWhichMessageTheyMean() {
    for (NodeTypeInfo t : load()) {
      check(t.id(), t.description());
      for (var f : t.fields()) {
        check(t.id() + "." + f.name(), f.label() + " / " + f.help());
      }
    }
  }

  private static void check(String where, String text) {
    var m = BARE_MESSAGE.matcher(text);
    if (m.find()) {
      int at = m.start();
      throw new AssertionError(where + ": a bare 'message' (say Modcron message) in ..." + text.substring(Math.max(0, at - 40), Math.min(text.length(), at + 30)) + "...");
    }
  }

  // ---------------------------------------------------------------- draft checks

  static List<Problem> problems(Map<String, ?> config) {
    Map<String, Object> c = new java.util.HashMap<>(Map.of("storage", "s", "operation", "get object", "key", "k"));
    c.putAll(config);
    return new S3().validate(Configs.build(S3.Config.class, c), null);
  }

  @Test
  void theDraftCheckRefusesWhatCannotWork() {
    assertThat(problems(Map.of())).isEmpty();
    assertThat(problems(Map.of("operation", "frobnicate"))).extracting(Problem::field).contains("operation");
    assertThat(problems(Map.of("key", "a/../b"))).extracting(Problem::field).contains("key");
    assertThat(problems(Map.of("key", "/lead"))).extracting(Problem::field).contains("key");
    assertThat(problems(Map.of("key", ""))).extracting(Problem::field).contains("key");
    assertThat(problems(Map.of("bucket", "x"))).extracting(Problem::field).contains("bucket");
    assertThat(problems(Map.of("bucket", "{{payload.b}}"))).isEmpty();
    assertThat(problems(Map.of("operation", "put object", "partSizeMib", 4))).extracting(Problem::field).contains("partSizeMib");
    assertThat(problems(Map.of("operation", "put object", "partSizeMib", 257))).extracting(Problem::field).contains("partSizeMib");
    assertThat(problems(Map.of("operation", "put object", "multipartFromMib", 4))).extracting(Problem::field).contains("multipartFromMib");
    assertThat(problems(Map.of("operation", "put object", "attachment", "a", "text", "t"))).extracting(Problem::field).contains("text");
    assertThat(problems(Map.of("operation", "put object", "metadata", Map.of("Bad Name", "v")))).extracting(Problem::field).contains("metadata");
    assertThat(problems(Map.of("operation", "get object", "largestMib", 513))).extracting(Problem::field).contains("largestMib");
    assertThat(problems(Map.of("operation", "list objects", "mostObjects", 10001))).extracting(Problem::field).contains("mostObjects");
    assertThat(problems(Map.of("operation", "copy object", "sourceKey", ""))).extracting(Problem::field).contains("sourceKey");
    assertThat(problems(Map.of("operation", "presigned URL", "expiresSeconds", 604801))).extracting(Problem::field).contains("expiresSeconds");
    assertThat(problems(Map.of("resultPath", "flow.x"))).extracting(Problem::field).contains("resultPath");
    assertThat(problems(Map.of("key", "{{bad"))).extracting(Problem::field).contains("key");
  }

  @Test
  void s3InChecksItsNumbersAndBucket() {
    var c = Configs.build(S3In.Config.class, Map.of("storage", "s", "pollSeconds", 1, "lateMinutes", -1, "bucket", "x"));
    assertThat(new S3In().validate(c, null)).extracting(Problem::field).containsExactlyInAnyOrder("pollSeconds", "lateMinutes", "bucket");
    assertThat(new S3In().validate(Configs.build(S3In.Config.class, Map.of("storage", "s")), null)).isEmpty();
  }

  @Test
  void sizesAreSaidInMbAndKbNeverMibOrKib() {
    for (NodeTypeInfo t : load()) {
      org.assertj.core.api.Assertions.assertThat(String.valueOf(t.description()))
          .as(t.id())
          .doesNotContainPattern("[KMG]iB");
      unitsOf(t.id(), t.fields());
    }
  }

  private static void unitsOf(String where, java.util.List<com.modcron.engine.FieldInfo> fields) {
    if (fields == null) {
      return;
    }
    for (var f : fields) {
      org.assertj.core.api.Assertions.assertThat(f.label() + " / " + f.help())
          .as(where + "." + f.name())
          .doesNotContainPattern("[KMG]iB");
      unitsOf(where + "." + f.name(), f.fields());
    }
  }
}
