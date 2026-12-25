// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.testing.SmallHeap;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runs a limit test's {@code main} in a JVM of its own with a 512 MB heap, the smallest Modcron is
 * proven on, and the options the Modcron image gives a server of that heap (the G1 collector). A
 * {@link com.modcron.kit.testing.SmallServer} in it has the working memory a server of that heap has.
 * Running out of memory ends that JVM at once with exit code 3.
 */
final class Heap512 {
  static final List<String> OPTIONS =
      List.of(
          "-Xmx512m",
          "-XX:+UseG1GC",
          "-XX:G1PeriodicGCInterval=300000",
          "-XX:TrimNativeHeapInterval=5000",
          "-XX:+ExitOnOutOfMemoryError");

  private Heap512() {}

  static SmallHeap.Result run(long timeoutSeconds, Class<?> main, String... args) throws Exception {
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.addAll(OPTIONS);
    cmd.add("-cp");
    cmd.add(System.getProperty("java.class.path"));
    cmd.add(main.getName());
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    StringBuilder out = new StringBuilder();
    Thread reader =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    out.append(new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
                  } catch (java.io.IOException e) {
                    out.append("(reading its output failed: ").append(e).append(')');
                  }
                });
    if (!p.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
      p.destroyForcibly();
      p.waitFor();
      reader.join(5000);
      return new SmallHeap.Result(-1, out + "\n(stopped after " + timeoutSeconds + " s)");
    }
    reader.join(5000);
    return new SmallHeap.Result(p.exitValue(), out.toString());
  }
}
