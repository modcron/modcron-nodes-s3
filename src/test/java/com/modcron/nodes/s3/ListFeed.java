// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.kit.testing.FakeService.Seen;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A stand-in bucket for S3 In's tests: a list the test edits (with the modified times it chooses,
 * which a real server never lets one do), answered as ListObjectsV2 does, in pages of two so that
 * paging is always met (or of {@link #page}, up to the max-keys asked for).
 */
final class ListFeed {
  record Obj(String key, long millis, String etag, long size) {}

  final List<Obj> objects = new CopyOnWriteArrayList<>();
  static final int PAGE = 2;

  /** The most keys a page gives. */
  int page = PAGE;

  ListFeed add(String key, long millis) {
    return add(key, millis, "e-" + key + "-" + millis);
  }

  ListFeed add(String key, long millis, String etag) {
    objects.removeIf(o -> o.key().equals(key));
    objects.add(new Obj(key, millis, etag, 10));
    return this;
  }

  Answer answer(Seen s) {
    String prefix = s.q("prefix") == null ? "" : s.q("prefix");
    String after = s.q("start-after");
    List<Obj> all = new ArrayList<>(objects);
    all.sort(Comparator.comparing(Obj::key));
    List<Obj> matching = all.stream().filter(o -> o.key().startsWith(prefix) && (after == null || o.key().compareTo(after) > 0)).toList();
    int from = s.q("continuation-token") == null ? 0 : Integer.parseInt(s.q("continuation-token"));
    int max = Math.min(page, s.q("max-keys") == null ? page : Integer.parseInt(s.q("max-keys")));
    int to = Math.min(matching.size(), from + max);
    StringBuilder b = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>bkt</Name><Prefix>")
        .append(prefix).append("</Prefix><KeyCount>").append(to - from).append("</KeyCount><MaxKeys>").append(max)
        .append("</MaxKeys><EncodingType>url</EncodingType><IsTruncated>").append(to < matching.size()).append("</IsTruncated>");
    for (Obj o : matching.subList(from, to)) {
      b.append("<Contents><Key>").append(SigV4.encode(o.key(), true)).append("</Key><LastModified>")
          .append(Instant.ofEpochMilli(o.millis())).append("</LastModified><ETag>&quot;").append(o.etag())
          .append("&quot;</ETag><Size>").append(o.size()).append("</Size><StorageClass>STANDARD</StorageClass></Contents>");
    }
    if (to < matching.size()) {
      b.append("<NextContinuationToken>").append(to).append("</NextContinuationToken>");
    }
    return Answer.status(200, b.append("</ListBucketResult>").toString()).header("Content-Type", "application/xml");
  }
}
