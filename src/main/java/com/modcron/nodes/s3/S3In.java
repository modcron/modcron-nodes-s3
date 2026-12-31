// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.Page;
import com.modcron.kit.PollingTrigger;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeType;
import com.modcron.node.Problem;
import com.modcron.node.ServiceView;
import com.modcron.node.TriggerHost;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * S3 In: one Modcron message for each new object under a prefix of a bucket, found by listing it
 * again and again (S3 cannot call a server that cannot be reached from outside). It reads the whole
 * prefix at each look, so a narrow prefix is cheap and a wide one is not; the help says so.
 *
 * <p>Two ways to tell what is new ({@link Config#detect}): by the <b>modified time</b> (the default,
 * which finds an object whatever its key, and one replaced under its old key), kept safe against a
 * late arrival (a multipart upload gets the time its upload began, so it can turn up behind a
 * newer object) by looking back over a window and remembering what was sent in it; or by the
 * <b>key order</b>, for keys that grow (a date or a counter in the name), which asks S3 only for
 * the keys after the last one sent.
 *
 * <p>The saved place is written only after the Modcron messages of a page were sent ({@link
 * PollingTrigger}). It says what it was made for (the bucket, the prefix and the way): a changed
 * setting starts again as on a first run, in words in the node log.
 */
@NodeType(
    id = "s3-in",
    name = "S3 In",
    category = "files",
    icon = "bucket",
    takesOutsideInput = true,
    description =
        "Sends a Modcron message for each new object under a prefix of an S3 bucket, found by"
            + " listing the prefix every so often: S3 has no way to tell a server that cannot be"
            + " reached from outside. Each Modcron message is {bucket, key, size, etag, lastModified,"
            + " storageClass}, with the object as an attachment if Download is on. By default an"
            + " object is new when its modified time is later than where the node read to (looking"
            + " back over Late arrivals, since S3 gives an object uploaded in parts the time its"
            + " upload began), and an object replaced under its old key is new again; or, for keys"
            + " that grow (a date or a number in the name), by key order. It reads the whole prefix"
            + " at each look: use a narrow prefix. An object is sent once, and none is skipped, also"
            + " across a restart or an upgrade: the saved place moves on only after the Modcron"
            + " messages were sent. On its first start it sends nothing that is already there (or,"
            + " if asked, every object first). A trigger has no error output: when S3 cannot be"
            + " reached, throttles or answers with a server error, or when something needs a change (a wrong or"
            + " expired key, a permission, this server's clock, a bucket that is not there), it"
            + " raises the node's alarm and keeps trying, and goes on by itself once that is put"
            + " right. It waits longer after each failure, but no longer than the check interval or,"
            + " if more, 1 minute when S3 cannot be reached, 5 minutes when a change is needed and"
            + " 15 minutes when S3 answers that it cannot serve now. Only a refused key that the service"
            + " answers with 401 can end the polling (Amazon S3 itself answers 403), and only with a"
            + " check interval under 150 seconds: the trigger tries 5 times, spread over 16 check"
            + " intervals and about 5 and a half minutes (about 22 minutes at 60 seconds), then"
            + " ends its polling and its alarm stays. Correct the secret key under Settings › Services and it goes"
            + " on by itself, with no reset; if the key was right all along, reset the node. At 150"
            + " seconds or more it does not end its polling at all. Triggered by hand, it looks"
            + " at once."
            + Help.NOT_TRIED)
public class S3In extends PollingTrigger<S3In.Config> {

  static final String BY_TIME = "modified time";
  static final String BY_KEY = "key order";

  static final String FROM_NOW = "from now on";
  static final String FROM_START = "every object first";

  static final int DEFAULT_SECONDS = 60;

  /** Objects sent in one page (one with its attachment when Download is on). */
  static final int PAGE = 100;

  /** The most candidates one look keeps: the oldest; the rest are found at the next look. */
  static final int MAX_CANDIDATES = 10_000;

  /** The most sent objects a place remembers; beyond it the window's floor rises, so none repeats. */
  static final int MAX_SEEN = 20_000;

  /** The most list pages one look reads (1,000 keys each): a larger prefix is refused in words. */
  static final int MAX_LIST_PAGES = 2_000;

  public record Config(
      @Field(
              label = "Storage",
              kind = FieldKind.SERVICE,
              serviceType = "s3-storage",
              required = true,
              help = Help.STORAGE)
          String storage,
      @Field(
              label = "Bucket",
              help = "The bucket to watch. Empty: the S3 storage service's default bucket.")
          String bucket,
      @Field(
              label = "Prefix",
              help =
                  "Only keys that start with this, such as incoming/. Empty: the whole bucket. Each"
                      + " look reads every key under it, so keep it as narrow as you can.")
          String prefix,
      @Field(
              label = "New means",
              kind = FieldKind.SELECT,
              options = {BY_TIME, BY_KEY},
              defaultValue = "\"" + BY_TIME + "\"",
              help =
                  "modified time: an object is new when S3's modified time for it is later than where the"
                      + " node read to, whatever its key; one replaced under its old key is new again."
                      + " key order: an object is new when its key sorts after the last one sent, for"
                      + " keys that grow (2026-12-09/..., 000123.csv): it asks S3 only for the keys after"
                      + " that, so it suits a huge prefix, and misses an object whose key sorts earlier.")
          String detect,
      @Field(
              label = "Late arrivals (minutes)",
              kind = FieldKind.NUMBER,
              defaultValue = "10",
              showWhen = "detect=" + BY_TIME,
              help =
                  "S3 gives an object uploaded in parts the time its upload began, so it can turn up after"
                      + " newer objects have been sent. The node looks back this far from where it read to,"
                      + " and sends what it has not sent yet. From 0 to 10,080 (a week); 0 looks back not at"
                      + " all. A longer window remembers more sent objects (up to 20,000).")
          Integer lateMinutes,
      @Field(
              label = "Start",
              kind = FieldKind.SELECT,
              options = {FROM_NOW, FROM_START},
              defaultValue = "\"" + FROM_NOW + "\"",
              help =
                  "On the first start only (and when the bucket, the prefix or New means is changed):"
                      + " from now on sends nothing that is already there; every object first sends each"
                      + " object there is (oldest first, or in key order), then goes on from there.")
          String start,
      @Field(
              label = "Download",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: the Modcron message has the object's details only (get it later with the S3 node)."
                      + " On: each object up to Largest object is read and put on the Modcron message as an"
                      + " attachment, one object at a time; a larger one stays details only"
                      + " (notDownloaded says why).")
          Boolean download,
      @Field(
              label = "Largest object (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "8",
              showWhen = "download=true",
              help =
                  "The largest object downloaded, from 1 to 512 MB. Objects are downloaded one at a"
                      + " time, each read straight into its attachment and held once, in the server's"
                      + " memory, until its Modcron message is sent.")
          Integer largestMib,
      @Field(
              label = "Check every (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              help =
                  "How often to list the prefix, 5 to 86,400 seconds. Each look costs a request for each"
                      + " 1,000 keys under the prefix.")
          Integer pollSeconds) {}

  private volatile S3Api api;
  private volatile Candidates cache;
  private volatile String toldMismatch;

  /** What a look found and has not sent yet, valid for the place it was found for. */
  private record Candidates(JsonNode place, List<Found> rest) {}

  private record Found(S3Api.Entry e, long millis) {}

  /** Keys in key order a list found and has not sent yet, valid for the place after the last sent. */
  private volatile Listed listed;

  private record Listed(JsonNode place, List<S3Api.Entry> rest, boolean truncated) {}

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    S3Storage s = c.storage() == null ? null : services.service(c.storage(), S3Storage.class);
    return s != null && !s.checksCertificates();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    Integer s = c.pollSeconds();
    if (s != null && (s < 5 || s > 86_400)) {
      problems.add(Problem.error("pollSeconds", "From 5 to 86,400 seconds."));
    }
    Integer late = c.lateMinutes();
    if (late != null && (late < 0 || late > 10_080)) {
      problems.add(Problem.error("lateMinutes", "From 0 to 10,080 minutes (a week)."));
    }
    Integer mib = c.largestMib();
    if (Boolean.TRUE.equals(c.download()) && mib != null && (mib < 1 || mib > 512)) {
      problems.add(Problem.error("largestMib", "From 1 to 512 MB."));
    }
    if (!Support.blank(c.bucket())) {
      try {
        S3Api.checkBucket(c.bucket().strip());
      } catch (NodeError e) {
        problems.add(Problem.error("bucket", e.getMessage()));
      }
    }
    return problems;
  }

  @Override
  protected Duration interval(Config c) {
    return Duration.ofSeconds(c.pollSeconds() == null ? DEFAULT_SECONDS : Math.max(5, c.pollSeconds()));
  }

  @Override
  protected String serviceName(Config c) {
    return S3Api.SERVICE;
  }

  /** The storage service as it is now, which is what the next poll signs in with. */
  @Override
  protected Record signsInWith(TriggerHost<Config> host) throws Exception {
    return S3Api.settings(host, host.config().storage());
  }

  @Override
  protected String credentialName(Config c) {
    return "secret key";
  }

  @Override
  protected void stopping(TriggerHost<Config> host) {
    S3Api a = api;
    api = null;
    cache = null;
    listed = null;
    if (a != null) {
      a.close();
    }
  }

  @Override
  protected String describe(JsonNode place) {
    if (place == null) {
      return "the first run";
    }
    return place.has("after")
        ? "after the key '" + Support.cut(place.path("after").asString(""), 60) + "'"
        : "objects modified after " + Instant.ofEpochMilli(place.path("mark").asLong()) ;
  }

  // ---------------------------------------------------------------- the place

  private static boolean byKey(Config c) {
    return BY_KEY.equals(c.detect());
  }

  private static String prefix(Config c) {
    return c.prefix() == null ? "" : c.prefix().strip();
  }

  /** What a place was made for: a change of bucket, prefix or way starts again. */
  private static String scope(Config c, String bucket) {
    return SigV4.Hex.of(SigV4.sha256((bucket + "\0" + prefix(c) + "\0" + (byKey(c) ? "k" : "t")).getBytes(java.nio.charset.StandardCharsets.UTF_8))).substring(0, 16);
  }

  /** A sent object remembered in the window: a hash of its key and ETag (its time is kept beside it). */
  private static String mark(S3Api.Entry e) {
    return SigV4.Hex.of(SigV4.sha256((e.key() + "\0" + e.etag()).getBytes(java.nio.charset.StandardCharsets.UTF_8))).substring(0, 12);
  }

  private static long millisOf(S3Api.Entry e) {
    try {
      return Instant.parse(e.lastModified()).toEpochMilli();
    } catch (RuntimeException ex) {
      return 0;
    }
  }

  private static ObjectNode timePlace(String scope, long mark, long floor, Map<String, Long> seen) {
    ObjectNode p = Support.F.objectNode();
    p.put("v", 1);
    p.put("scope", scope);
    p.put("mark", mark);
    p.put("floor", floor);
    ArrayNode a = p.putArray("seen");
    seen.forEach((h, t) -> a.add(h + ":" + t));
    return p;
  }

  private static ObjectNode keyPlace(String scope, String after) {
    ObjectNode p = Support.F.objectNode();
    p.put("v", 1);
    p.put("scope", scope);
    p.put("after", after);
    return p;
  }

  // ---------------------------------------------------------------- one look

  @Override
  protected Trouble trouble(Throwable e) {
    // a list is the only call of a look whose "not found" comes this far: the bucket is not there
    if (e instanceof MustChange || e instanceof S3Api.NoSuchObject) {
      return Trouble.OPERATOR_MUST_CHANGE;
    }
    // S3's own time limit for a request comes as a 400, which the kit takes for a refusal
    if (e instanceof CallFailed f && "RequestTimeout".equals(Words.code(f.answer()))) {
      return Trouble.OUTAGE;
    }
    return super.trouble(e);
  }

  @Override
  protected Page poll(Poll<Config> poll) throws Exception {
    try {
      return look(poll);
    } catch (CallFailed f) {
      if (f.status() != 403) {
        throw f;
      }
      // what to do goes first: an alarm is cut short at its end
      throw new MustChange(
          "Check the access key, its permissions and this server's clock: " + f.getMessage(), f);
    }
  }

  private Page look(Poll<Config> poll) throws Exception {
    TriggerHost<Config> host = poll.host();
    Config c = poll.config();
    S3Api a = S3Api.current(api, host, c.storage(), poll.waits());
    api = a;
    String bucket = Support.blank(c.bucket()) ? (a.settings().bucket() == null ? "" : a.settings().bucket().strip()) : c.bucket().strip();
    S3Api.checkBucket(bucket);
    String scope = scope(c, bucket);
    JsonNode place = poll.place();
    if (place != null && !scope.equals(place.path("scope").asString(""))) {
      if (!scope.equals(toldMismatch)) {
        toldMismatch = scope;
        host.log().info("The bucket, prefix or New means changed since the saved place was made: reading as on a first run");
      }
      place = null;
    }
    return byKey(c) ? pollByKey(poll, a, bucket, scope, place) : pollByTime(poll, a, bucket, scope, place);
  }

  private Page pollByKey(Poll<Config> poll, S3Api a, String bucket, String scope, JsonNode place) throws Exception {
    Config c = poll.config();
    String prefix = prefix(c);
    boolean fromStart = S3In.FROM_START.equals(c.start());
    if (place == null && !fromStart) {
      // only what comes after what is there: find the last key
      String last = null;
      String token = null;
      for (int pages = 0; ; pages++) {
        poll.checkNotStopped();
        if (pages >= MAX_LIST_PAGES) {
          throw tooMany();
        }
        S3Api.Listing l = a.listPage(bucket, prefix, null, null, token, S3Api.PAGE);
        if (!l.objects().isEmpty()) {
          last = l.objects().get(l.objects().size() - 1).key();
        }
        if (!l.truncated() || l.next() == null) {
          break;
        }
        token = l.next();
      }
      return Page.last(List.of(), keyPlace(scope, last == null ? "" : last));
    }
    String after = place == null ? "" : place.path("after").asString("");
    poll.checkNotStopped();
    if (!Boolean.TRUE.equals(c.download())) {
      S3Api.Listing l = a.listPage(bucket, prefix, null, after.isEmpty() ? null : after, null, PAGE);
      List<S3Api.Entry> found = l.objects();
      return items(poll, a, bucket, found, found.isEmpty() ? null : found.get(found.size() - 1), place, scope, l.truncated(), null);
    }
    // With Download on, one object a page, as by modified time: a page's objects are all held until
    // it is sent. The keys are still listed a page at a time; the rest wait for the next pages.
    Listed have = listed;
    List<S3Api.Entry> rest;
    boolean truncated;
    if (have != null && !have.rest().isEmpty() && place != null && have.place().equals(place) && !poll.byHand()) {
      rest = have.rest();
      truncated = have.truncated();
    } else {
      S3Api.Listing l = a.listPage(bucket, prefix, null, after.isEmpty() ? null : after, null, PAGE);
      rest = l.objects();
      truncated = l.truncated();
    }
    if (rest.isEmpty()) {
      listed = null;
      return items(poll, a, bucket, rest, null, place, scope, false, null);
    }
    S3Api.Entry first = rest.getFirst();
    List<S3Api.Entry> after1 = new ArrayList<>(rest.subList(1, rest.size()));
    boolean more = !after1.isEmpty() || truncated;
    listed = new Listed(keyPlace(scope, first.key()), after1, truncated);
    return items(poll, a, bucket, List.of(first), first, place, scope, more, null);
  }

  private Page pollByTime(Poll<Config> poll, S3Api a, String bucket, String scope, JsonNode place) throws Exception {
    Config c = poll.config();
    long window = Duration.ofMinutes(c.lateMinutes() == null ? 10 : Math.max(0, c.lateMinutes())).toMillis();
    List<Found> rest;
    long mark;
    long floor;
    Map<String, Long> seen = new HashMap<>();
    if (place == null) {
      mark = 0;
      floor = 0;
    } else {
      mark = place.path("mark").asLong();
      floor = place.path("floor").asLong();
      for (JsonNode s : place.path("seen")) {
        String v = s.asString("");
        int i = v.indexOf(':');
        if (i > 0) {
          try {
            seen.put(v.substring(0, i), Long.parseLong(v.substring(i + 1)));
          } catch (NumberFormatException ignored) {
            // a damaged entry is forgotten: the object it stood for may be sent again, never lost
          }
        }
      }
    }
    Candidates have = cache;
    if (have != null && !have.rest().isEmpty() && place != null && have.place().equals(place) && !poll.byHand()) {
      rest = have.rest();
    } else {
      long from = place == null ? 0 : Math.max(floor, mark - window);
      boolean everything = place == null && S3In.FROM_START.equals(c.start());
      boolean fromNow = place == null && !everything;
      // the oldest MAX_CANDIDATES at or after `from` that are not in `seen`
      PriorityQueue<Found> heap = new PriorityQueue<>(Comparator.<Found>comparingLong(Found::millis).thenComparing(f -> f.e().key()).reversed());
      long newest = 0;
      Map<String, Long> existing = new HashMap<>();
      String token = null;
      for (int pages = 0; ; pages++) {
        poll.checkNotStopped();
        if (pages >= MAX_LIST_PAGES) {
          throw tooMany();
        }
        S3Api.Listing l = a.listPage(bucket, prefix(c), null, null, token, S3Api.PAGE);
        for (S3Api.Entry e : l.objects()) {
          long t = millisOf(e);
          newest = Math.max(newest, t);
          if (fromNow) {
            existing.put(mark(e), t); // remembered below if within the window of the newest
            if (existing.size() > 2 * MAX_SEEN) {
              long cutoff = newest - window;
              existing.values().removeIf(x -> x < cutoff);
            }
            continue;
          }
          if (t < from || seen.containsKey(mark(e))) {
            continue;
          }
          Found f = new Found(e, t);
          if (heap.size() < MAX_CANDIDATES) {
            heap.add(f);
          } else if (heap.comparator().compare(f, heap.peek()) > 0) { // older than the newest kept
            heap.poll();
            heap.add(f);
          }
        }
        if (!l.truncated() || l.next() == null) {
          break;
        }
        token = l.next();
      }
      if (fromNow) {
        long m = newest; // an empty bucket: whatever comes is new, by whatever clock the service keeps
        Map<String, Long> kept = new HashMap<>();
        for (Map.Entry<String, Long> x : existing.entrySet()) {
          if (x.getValue() >= m - window) {
            kept.put(x.getKey(), x.getValue());
          }
        }
        long firstFloor = capSeen(kept, 0);
        return Page.last(List.of(), shrink(scope, m, firstFloor, kept));
      }
      rest = new ArrayList<>(heap);
      rest.sort(Comparator.<Found>comparingLong(Found::millis).thenComparing(f -> f.e().key()));
    }
    List<Found> batch = new ArrayList<>(rest.subList(0, Math.min(rest.size(), Boolean.TRUE.equals(c.download()) ? 1 : PAGE)));
    List<Found> remaining = rest.subList(batch.size(), rest.size());
    long newMark = mark;
    for (Found f : batch) {
      newMark = Math.max(newMark, f.millis());
      seen.put(mark(f.e()), f.millis());
    }
    // forget what is older than the window
    long keepFrom = newMark - window;
    seen.values().removeIf(t -> t < keepFrom);
    long newFloor = Math.max(floor, capSeen(seen, floor));
    ObjectNode next = shrink(scope, newMark, newFloor, seen);
    List<S3Api.Entry> sent = new ArrayList<>();
    batch.forEach(f -> sent.add(f.e()));
    cache = new Candidates(next, new ArrayList<>(remaining));
    Page page = items(poll, a, bucket, sent, null, place, scope, !remaining.isEmpty(), next);
    return page;
  }

  /**
   * Keeps the newest MAX_SEEN of what was sent; returns the floor that follows: nothing older than the
   * oldest kept is read again, so nothing that was dropped is sent twice (or 0 when none was).
   */
  private static long capSeen(Map<String, Long> seen, long floor) {
    if (seen.size() <= MAX_SEEN) {
      return floor;
    }
    List<Long> times = new ArrayList<>(seen.values());
    times.sort(Comparator.reverseOrder());
    long cut = times.get(MAX_SEEN - 1);
    seen.values().removeIf(t -> t < cut);
    return Math.max(floor, cut);
  }

  private static ObjectNode shrink(String scope, long mark, long floor, Map<String, Long> seen) {
    return timePlace(scope, mark, floor, seen);
  }

  private static NodeError tooMany() {
    return new MustChange(
        "The prefix holds more than "
            + (MAX_LIST_PAGES * S3Api.PAGE)
            + " keys, more than one look reads: use a narrower Prefix, or New means: key order");
  }

  /** The Modcron messages of a page, and the place after them. */
  private Page items(Poll<Config> poll, S3Api a, String bucket, List<S3Api.Entry> found, S3Api.Entry last, JsonNode oldPlace, String scope, boolean more, ObjectNode timePlace)
      throws Exception {
    Config c = poll.config();
    List<Page.Item> items = new ArrayList<>();
    long limit = (c.largestMib() == null ? 8 : c.largestMib()) * 1024L * 1024L;
    for (S3Api.Entry e : found) {
      ObjectNode p = Support.F.objectNode();
      p.put("bucket", bucket);
      p.put("key", e.key());
      p.put("size", e.size());
      if (e.lastModified() != null) {
        p.put("lastModified", e.lastModified());
      }
      if (e.etag() != null) {
        p.put("etag", e.etag());
      }
      if (e.storageClass() != null) {
        p.put("storageClass", e.storageClass());
      }
      Page.Item item = null;
      if (Boolean.TRUE.equals(c.download())) {
        String name = e.key().substring(e.key().lastIndexOf('/') + 1);
        if (name.isEmpty()) {
          name = "object";
        }
        if (e.size() > limit) {
          p.put("notDownloaded", "The object is " + Support.size(e.size()) + ", over Largest object (" + Support.size(limit) + ")");
        } else {
          try (KitAnswer r = a.getObject(bucket, e.key(), limit)) {
            // a page with an ETag of its own, or an object changed since the list: tried again
            if (e.etag() != null && !e.etag().isBlank() && !e.etag().equals(S3Api.unquote(r.header("etag")))) {
              throw new NodeError(
                  S3Api.SERVICE + " gave '" + Support.cut(e.key(), 80) + "' with an ETag that is not the one in the list:"
                      + " it changed meanwhile, or this is not the object");
            }
            if (S3Api.maybeAPage(r)) {
              poll.host().log().warn(S3Api.checkThePage(e.key()));
            }
            p.put("attachment", name);
            item = Page.Item.of(e.key() + "|" + e.etag() + "|" + e.lastModified(), p).with(r.attachment(name));
          } catch (S3Api.NoSuchObject gone) {
            continue; // deleted since the list: there is nothing to send
          }
        }
      }
      items.add(item != null ? item : Page.Item.of(e.key() + "|" + e.etag() + "|" + e.lastModified(), p));
    }
    JsonNode place = timePlace != null ? timePlace : keyPlace(scope, last == null ? (oldPlace == null ? "" : oldPlace.path("after").asString("")) : last.key());
    return more ? Page.more(items, place) : Page.last(items, place);
  }
}
