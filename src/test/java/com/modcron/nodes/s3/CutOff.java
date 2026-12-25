// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A server whose answer is cut off: it reads a whole request, then sends a status line and a
 * length of 100 bytes, 3 bytes of body, and closes the line. What a cut line does to a client that
 * had already sent its request: the answer cannot be read, and nothing says whether it was acted on.
 */
final class CutOff implements AutoCloseable {
  private final ServerSocket socket;
  private final AtomicInteger requests = new AtomicInteger();

  private CutOff() throws IOException {
    socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread.ofVirtual().start(this::accept);
  }

  static CutOff start() throws IOException {
    return new CutOff();
  }

  /** The address to give the node as the service's. */
  String base() {
    return "http://127.0.0.1:" + socket.getLocalPort();
  }

  /** How many requests were read whole. */
  int requests() {
    return requests.get();
  }

  private void accept() {
    try {
      while (true) {
        Socket c = socket.accept();
        Thread.ofVirtual().start(() -> answer(c));
      }
    } catch (IOException closed) {
      // the test is over
    }
  }

  private void answer(Socket c) {
    try (c) {
      InputStream in = c.getInputStream();
      long length = -1;
      boolean chunked = false;
      String line;
      while (!(line = line(in)).isEmpty()) {
        String lower = line.toLowerCase(java.util.Locale.ROOT);
        if (lower.startsWith("content-length:")) {
          length = Long.parseLong(line.substring("content-length:".length()).trim());
        } else if (lower.startsWith("transfer-encoding:") && lower.contains("chunked")) {
          chunked = true;
        }
      }
      if (chunked) {
        long size;
        do {
          size = Long.parseLong(line(in).trim().split(";")[0], 16);
          skip(in, size + 2);
        } while (size > 0);
      } else if (length > 0) {
        skip(in, length);
      }
      requests.incrementAndGet();
      c.getOutputStream().write("HTTP/1.1 202 Accepted\r\nContent-Length: 100\r\n\r\nabc".getBytes(StandardCharsets.US_ASCII));
      c.getOutputStream().flush();
    } catch (IOException | RuntimeException cut) {
      // the client went away: nothing to answer
    }
  }

  private static String line(InputStream in) throws IOException {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    int ch;
    while ((ch = in.read()) >= 0 && ch != '\n') {
      if (ch != '\r') {
        b.write(ch);
      }
    }
    if (ch < 0) {
      throw new IOException("closed");
    }
    return b.toString(StandardCharsets.US_ASCII);
  }

  private static void skip(InputStream in, long n) throws IOException {
    byte[] buf = new byte[8192];
    while (n > 0) {
      int r = in.read(buf, 0, (int) Math.min(buf.length, n));
      if (r < 0) {
        throw new IOException("closed");
      }
      n -= r;
    }
  }

  @Override
  public void close() throws IOException {
    socket.close();
  }
}
