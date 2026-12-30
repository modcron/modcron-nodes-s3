// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.node.Logger;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import com.modcron.node.WaitCancelled;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Puts what an input stream gives as one object: a single PUT when it fits in one part, else a
 * multipart upload, a part at a time. One part is held in the node's working memory (reserved first,
 * so a small server makes two uploads take turns), and nothing else of the stream is.
 *
 * <ul>
 *   <li>The single PUT and the start and end of a multipart upload are never sent again once they
 *       may have reached the service ({@link S3Api#once}); a part is tried again, safely, per part.
 *   <li>A multipart upload that fails is given up at the service, so its parts are not kept; one whose
 *       end may or may not have happened is left as it is, since it may have been made whole.
 * </ul>
 */
final class Upload {
  private Upload() {}

  /** How long a node that is being stopped waits for its upload to be given up. */
  private static final Duration WHILE_STOPPING = Duration.ofSeconds(5);

  /** What an upload made. */
  record Result(long size, int parts, String etag, String versionId) {}

  /**
   * @param length the stream's length when known, else -1: checked against the most parts S3 takes
   *     before anything is sent
   */
  static Result run(
      S3Api api,
      NodeMemory memory,
      Logger log,
      InputStream source,
      long length,
      String bucket,
      String key,
      String contentType,
      Map<String, String> metadata,
      boolean onlyIfNew,
      int partSize)
      throws NodeError, IOException {
    if (length >= 0 && (length + partSize - 1) / partSize > S3Api.MAX_PARTS) {
      throw new NodeError(
          "The stream is "
              + Support.size(length)
              + ", which is more than "
              + S3Api.MAX_PARTS
              + " parts of "
              + Support.size(partSize)
              + ", the most S3 takes in one object: raise Part size");
    }
    MemoryLease lease = reserve(memory, partSize);
    boolean handedOver = false;
    try {
      PushbackInputStream in = new PushbackInputStream(source, 1);
      byte[] buffer = new byte[partSize];
      int n = fill(in, buffer);
      if (n < partSize || peekEnds(in)) {
        return single(api, bucket, key, buffer, n, contentType, metadata, onlyIfNew);
      }
      handedOver = true; // the next steps hold and give back the lease part by part
      return multipart(api, memory, log, in, lease, buffer, n, bucket, key, contentType, metadata, partSize);
    } finally {
      if (!handedOver) {
        lease.close();
      }
    }
  }

  private static MemoryLease reserve(NodeMemory memory, int partSize) throws NodeError {
    try {
      return memory.reserve(partSize + 64L * 1024, Duration.ofSeconds(120));
    } catch (Overloaded e) {
      throw new NodeError(
          "There is no working memory for a part of "
              + Support.size(partSize)
              + " just now ("
              + Support.cut(String.valueOf(e.getMessage()), 160)
              + "): lower Part size, or try again when other uploads have finished",
          e);
    }
  }

  /** Whether the stream has ended (a byte that is there is put back). */
  private static boolean peekEnds(PushbackInputStream in) throws IOException {
    int peek = in.read();
    if (peek < 0) {
      return true;
    }
    in.unread(peek);
    return false;
  }

  private static Result single(
      S3Api api,
      String bucket,
      String key,
      byte[] buffer,
      int n,
      String contentType,
      Map<String, String> metadata,
      boolean onlyIfNew)
      throws NodeError {
    S3Api.Body body =
        n == 0
            ? S3Api.Body.none()
            : S3Api.Body.of(buffer, n, SigV4.Hex.of(digest(buffer, n)));
    S3Api.Stored s = api.put(bucket, key, body, contentType, metadata, onlyIfNew);
    return new Result(n, 1, s.etag(), s.versionId());
  }

  private static Result multipart(
      S3Api api,
      NodeMemory memory,
      Logger log,
      PushbackInputStream in,
      MemoryLease firstLease,
      byte[] firstBuffer,
      int first,
      String bucket,
      String key,
      String contentType,
      Map<String, String> metadata,
      int partSize)
      throws NodeError, IOException {
    String id = api.startMultipart(bucket, key, contentType, metadata);
    List<String> etags = new ArrayList<>();
    long total = 0;
    boolean completing = false;
    MemoryLease lease = firstLease;
    byte[] buffer = firstBuffer;
    try {
      int n = first;
      while (n > 0) {
        int number = etags.size() + 1;
        if (number > S3Api.MAX_PARTS) {
          throw new NodeError(
              "The stream is more than "
                  + S3Api.MAX_PARTS
                  + " parts of "
                  + Support.size(partSize)
                  + ", the most S3 takes in one object: raise Part size");
        }
        etags.add(
            api.uploadPart(bucket, key, id, number, buffer, n, SigV4.Hex.of(digest(buffer, n))));
        total += n;
        // a part is held only while it is read and sent, so uploads at once take turns part by part
        lease.close();
        buffer = null;
        if (n < partSize) {
          n = 0;
        } else {
          lease = reserve(memory, partSize);
          buffer = new byte[partSize];
          n = fill(in, buffer);
        }
      }
      completing = true;
      S3Api.Stored s = api.complete(bucket, key, id, etags);
      return new Result(total, etags.size(), s.etag(), s.versionId());
    } catch (NodeError | IOException | RuntimeException e) {
      // The end of the upload may have happened (its answer was lost): the parts stay then, for the
      // service may have made the object. Any other failure gives the upload up.
      boolean unknown = completing && e instanceof S3Api.Unsure;
      if (!unknown) {
        giveUp(api, bucket, key, id, Duration.ofSeconds(60));
        log.info(
            "The multipart upload of '"
                + Support.cut(key, 80)
                + "' failed after "
                + Support.count(etags.size(), "part")
                + " ("
                + Support.size(total)
                + ") and was given up at the service");
      }
      throw e;
    } catch (WaitCancelled e) {
      // The node is stopped or changed, and no request that ends the upload is under way: only a
      // refused one is waited for and tried again. So no object comes of this upload any more, and
      // its parts would stay at the service for nothing. A message that is handled again makes an
      // upload of its own.
      giveUp(api, bucket, key, id, WHILE_STOPPING);
      throw e;
    } finally {
      lease.close();
    }
  }

  /**
   * Gives the upload up from a thread of its own: a stream that failed has usually interrupted the
   * thread that reads it, and a call made on an interrupted thread is ended at once.
   */
  private static void giveUp(S3Api api, String bucket, String key, String id, Duration most) {
    boolean interrupted = Thread.interrupted();
    Thread t = Thread.ofVirtual().start(() -> api.abort(bucket, key, id));
    try {
      t.join(most);
    } catch (InterruptedException e) {
      interrupted = true;
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** Reads until the buffer is full or the stream ends; returns the bytes read. */
  static int fill(InputStream in, byte[] buffer) throws IOException {
    int n = 0;
    while (n < buffer.length) {
      int r = in.read(buffer, n, buffer.length - n);
      if (r < 0) {
        break;
      }
      n += r;
    }
    return n;
  }

  private static byte[] digest(byte[] b, int n) {
    java.security.MessageDigest d = SigV4.digest();
    d.update(b, 0, n);
    return d.digest();
  }
}
