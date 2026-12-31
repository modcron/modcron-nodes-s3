// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.KitHttp;
import com.modcron.kit.KitRequest;
import com.modcron.kit.Sleeper;
import com.modcron.kit.Why;
import com.modcron.node.Attachment;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.TlsTrust;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The S3 API of one S3 storage service, through the kit's {@link KitHttp}, so the house rules hold,
 * with every request signed here ({@link SigV4}, no AWS SDK). What it adds to the kit:
 *
 * <ul>
 *   <li><b>A PUT is never sent again once it may have reached the service.</b> The kit sends only a
 *       GET or HEAD again by its method; {@link #send} marks its requests (a part of a multipart
 *       upload, a DELETE) idempotent so they are; a put of an object, a
 *       copy and the like go through {@link #once}, whose client makes one try, and which tries again
 *       only when the service said it did nothing (slow down, a 429, a connection never made). A part
 *       of a multipart upload is the exception the other way: a part is the same part whichever try
 *       it comes in, so it is tried again, safely, per part.
 *   <li>answers in an S3 service's words ({@link Words}), and a redirect or a 200 that holds an
 *       error (which S3 sends for a copy and for the end of a multipart upload) is an error;
 *   <li>the bucket's place in the address: path-style, or the host name.
 * </ul>
 */
final class S3Api implements AutoCloseable {
  /** The service's name in errors and log lines. */
  static final String SERVICE = "S3";

  /** The most keys S3 gives a list page. */
  static final int PAGE = 1000;

  /** S3's smallest part of a multipart upload but the last. */
  static final long MIN_PART = 5L * 1024 * 1024;

  /** S3's largest part. */
  static final long MAX_PART = 5L * 1024 * 1024 * 1024;

  /** S3's most parts in a multipart upload. */
  static final int MAX_PARTS = 10_000;

  /** The most S3 takes in one PutObject. */
  static final long MAX_SINGLE_PUT = 5L * 1024 * 1024 * 1024;

  /** The longest key S3 takes, in bytes of UTF-8. */
  static final int MAX_KEY_BYTES = 1024;

  /** Tries of a request the service answered "slow down" to: it did nothing, so it is asked again. */
  static final int SLOW_DOWN_TRIES = 5;

  static final Pattern DNS_BUCKET = Pattern.compile("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]");
  static final Pattern ANY_BUCKET = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{1,61}[A-Za-z0-9]");

  /** The clock requests are signed with: the real one (a service checks it), a test may move it. */
  static volatile Supplier<Instant> signingClock = Instant::now;

  private final NodeHost<?> host;
  private final S3Storage settings; // what it was made from
  private final SigV4.Credentials credentials;
  private final Sleeper waits;
  private final String serviceName;
  private final TlsTrust trust;
  private final Addressing addressing;
  private final Map<String, KitHttp> clients = new ConcurrentHashMap<>();

  /** A bound on the clients kept (one per bucket in virtual-hosted style); more are made per call. */
  private static final int KEPT = 16;

  private S3Api(
      NodeHost<?> host, String serviceName, S3Storage settings, Sleeper waits, TlsTrust trust)
      throws NodeError {
    this.host = host;
    this.serviceName = serviceName;
    this.settings = settings;
    this.waits = waits;
    this.trust = trust;
    String access = settings.accessKey() == null ? "" : settings.accessKey().strip();
    String secret = settings.secretKey() == null ? "" : settings.secretKey().strip();
    if (access.isEmpty()) {
      throw new com.modcron.kit.NotSetUp(
          "S3 is not set up yet: the storage service '" + serviceName + "' needs its access key.");
    }
    if (secret.isEmpty()) {
      throw new com.modcron.kit.NotSetUp(
          "S3 is not set up yet: the storage service '" + serviceName + "' needs its secret key.");
    }
    for (String v : List.of(access, secret)) {
      if (v.chars().anyMatch(c -> c <= ' ' || c == 127)) {
        // never the key itself, nor a part of it
        throw new MustChange(
            "A key of the S3 storage service '"
                + serviceName
                + "' has a space or a control character in it: paste the key alone");
      }
    }
    String token = settings.sessionToken() == null ? "" : settings.sessionToken().strip();
    this.credentials = new SigV4.Credentials(access, secret, token);
    this.addressing = Addressing.of(settings, serviceName);
  }

  /** The API of the service a node names, as the service is now (its keys are read at each call). */
  static S3Api of(NodeHost<?> host, String service, Sleeper waits) throws NodeError {
    S3Storage s = settings(host, service);
    return new S3Api(
        host, service, s, waits, s.checksCertificates() ? TlsTrust.VERIFIED : TlsTrust.UNVERIFIED);
  }

  static S3Storage settings(NodeHost<?> host, String service) throws NodeError {
    if (service == null || service.isBlank()) {
      throw new MustChange("Choose an S3 storage service");
    }
    S3Storage s = host.service(service, S3Storage.class);
    if (s == null) {
      throw new MustChange("There is no S3 storage service named '" + service + "'");
    }
    return s;
  }

  /** Whether the client was made from these settings. */
  boolean uses(S3Storage now) {
    return settings.equals(now);
  }

  /**
   * This client if the service's settings are still the ones it was made from, else a new one made
   * from them (and this one closed): a key changed on a running service is used from the next
   * message or poll on, with no reset.
   */
  static S3Api current(S3Api now, NodeHost<?> host, String service, Sleeper waits)
      throws NodeError {
    S3Storage s = settings(host, service);
    if (now != null && now.uses(s)) {
      return now;
    }
    S3Api fresh = of(host, service, waits);
    if (now != null) {
      now.close();
      host.log().info("The S3 storage service '" + service + "' changed: its new settings are used from now on");
    }
    return fresh;
  }

  S3Storage settings() {
    return settings;
  }

  String serviceName() {
    return serviceName;
  }

  boolean simulating() {
    return host.simulating();
  }

  // ---------------------------------------------------------------- where things are

  /** The target of a bucket (key null) or of an object. */
  Addressing.Target target(String bucket, String key) throws NodeError {
    return addressing.target(bucket, key);
  }

  static void checkBucket(String bucket) throws NodeError {
    if (bucket == null || bucket.isBlank()) {
      throw new MustChange("There is no bucket: name one in the node or give the S3 storage service a default bucket");
    }
    if (!ANY_BUCKET.matcher(bucket).matches() || bucket.contains("..")) {
      throw new MustChange(
          "'"
              + Support.cut(bucket, 70)
              + "' is not a bucket name (3 to 63 letters, digits, dots and hyphens, starting and ending"
              + " with a letter or digit)");
    }
  }

  /** The key if the address can carry it, else an error in words. */
  static String checkKey(String key) throws NodeError {
    if (key == null || key.isEmpty()) {
      throw new NodeError("There is no key: name the object");
    }
    if (key.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
      throw new NodeError(
          "The key '" + Support.cut(key, 40) + "' is longer than " + MAX_KEY_BYTES + " bytes, which S3 does not take");
    }
    if (key.startsWith("/")) {
      throw new NodeError(
          "The key '" + Support.cut(key, 60) + "' starts with a /, which an address cannot carry: leave it out");
    }
    if (key.indexOf('\\') >= 0) {
      throw new NodeError(
          "The key '" + Support.cut(key, 60) + "' has a \\ in it, which an address cannot carry safely");
    }
    for (String segment : key.split("/", -1)) {
      if (segment.equals(".") || segment.equals("..")) {
        throw new NodeError(
            "The key '"
                + Support.cut(key, 60)
                + "' has a segment '"
                + segment
                + "', which an address cannot carry safely: rename the object");
      }
    }
    return key;
  }

  // ---------------------------------------------------------------- one request

  /** What a request sends. */
  static final class Body {
    final byte[] bytes;
    final Supplier<InputStream> stream;
    final long length;
    final String sha256;

    private Body(byte[] bytes, Supplier<InputStream> stream, long length, String sha256) {
      this.bytes = bytes;
      this.stream = stream;
      this.length = length;
      this.sha256 = sha256;
    }

    static Body none() {
      return new Body(null, null, 0, SigV4.EMPTY);
    }

    static Body of(byte[] bytes) {
      return new Body(bytes, null, bytes.length, SigV4.Hex.of(SigV4.sha256(bytes)));
    }

    /** The first {@code length} bytes of a buffer, read again for each try. */
    static Body of(byte[] buffer, int length, String sha256) {
      return new Body(null, () -> new ByteArrayInputStream(buffer, 0, length), length, sha256);
    }

    /** A body read as it is sent, which hashes to {@code sha256}; the supplier gives a fresh stream. */
    static Body ofStream(Supplier<InputStream> stream, long length, String sha256) {
      return new Body(null, stream, length, sha256);
    }
  }

  /** A request to the service. */
  record Call(
      String method,
      String bucket,
      String key,
      Map<String, String> query,
      Map<String, String> headers,
      Body body,
      String contentType,
      Duration timeout) {
    Call(String method, String bucket, String key) {
      this(method, bucket, key, Map.of(), Map.of(), Body.none(), null, null);
    }

    Call query(String name, String value) {
      Map<String, String> q = new LinkedHashMap<>(query);
      q.put(name, value);
      return new Call(method, bucket, key, q, headers, body, contentType, timeout);
    }

    Call header(String name, String value) {
      Map<String, String> h = new LinkedHashMap<>(headers);
      h.put(name.toLowerCase(Locale.ROOT), value);
      return new Call(method, bucket, key, query, h, body, contentType, timeout);
    }

    Call body(Body b, String type) {
      return new Call(method, bucket, key, query, headers, b, type, timeout);
    }

    Call timeout(Duration d) {
      return new Call(method, bucket, key, query, headers, body, contentType, d);
    }
  }

  /** The time limit of an object read, when a test sets one (null: the kit's default). */
  static volatile Duration readLimitForTests;

  /** The most bytes of an ordinary answer. */
  @SuppressWarnings("deprecation") // the kit's former default, which the released node had
  private static final long ANSWER_CAP = KitHttp.DEFAULT_ANSWER_CAP;

  /** A client for one read of an object, whose answer may be as large as {@code cap}. */
  private KitHttp capped(String base, long cap) throws NodeError {
    KitHttp.Builder b;
    try {
      b = KitHttp.of(host, base, trust);
    } catch (IllegalArgumentException e) {
      throw new MustChange("The endpoint of the S3 storage service '" + serviceName + "': " + e.getMessage());
    }
    b.service(SERVICE)
        .secret(credentials.secretKey())
        .secret(credentials.accessKey())
        .attachmentCap(cap)
        .errorWords(Words::of);
    Duration limit = readLimitForTests;
    if (limit != null) {
      b.timeout(limit);
    }
    if (!credentials.sessionToken().isEmpty()) {
      b.secret(credentials.sessionToken());
    }
    if (waits != null) {
      b.waits(waits);
    }
    return b.build();
  }

  private KitHttp client(String base, boolean once, boolean[] transientClient) throws NodeError {
    String key = base + (once ? "|once" : "");
    KitHttp have = clients.get(key);
    if (have != null) {
      return have;
    }
    KitHttp.Builder b;
    try {
      b = KitHttp.of(host, base, trust);
    } catch (IllegalArgumentException e) {
      throw new MustChange("The endpoint of the S3 storage service '" + serviceName + "': " + e.getMessage());
    }
    b.service(SERVICE)
        .secret(credentials.secretKey())
        .secret(credentials.accessKey())
        .maxTries(once ? 1 : KitHttp.MAX_TRIES)
        // an ordinary answer (a list, an error, an upload's receipt) stops here; the kit has no stop
        // of its own, and objects are read through clients with their own cap
        .answerCap(ANSWER_CAP)
        .errorWords(Words::of);
    if (credentials.sessionToken() != null && !credentials.sessionToken().isEmpty()) {
      b.secret(credentials.sessionToken());
    }
    if (waits != null) {
      b.waits(waits);
    }
    KitHttp made = b.build();
    if (clients.size() >= KEPT) {
      transientClient[0] = true;
      return made;
    }
    KitHttp raced = clients.putIfAbsent(key, made);
    if (raced != null) {
      made.close();
      return raced;
    }
    return made;
  }

  /**
   * Makes a request by the kit's house rules: sent again on a gateway error or a lost connection
   * (so only for requests safe to repeat: GET, HEAD, DELETE, and the part of a multipart upload).
   */
  KitAnswer send(Call c) throws NodeError {
    return exec(c, false);
  }

  /**
   * Makes a request that is never sent again once it may have reached the service (an object put,
   * a copy, the start and end of a multipart upload). Tried again only when the service did nothing:
   * "slow down" and the like, or a connection never made.
   */
  KitAnswer once(Call c) throws NodeError {
    for (int attempt = 1; ; attempt++) {
      try {
        try {
          return exec(c, true);
        } catch (com.modcron.node.Overloaded noRoom) {
          // sent, and no working memory to read the answer: it may have been carried out
          throw new Unsure(
              "The " + c.method() + " request to " + SERVICE + " was sent and may have been carried out; its answer could not be read ("
                  + Support.cut(String.valueOf(noRoom.getMessage()), 160) + "): check before sending it again",
              noRoom);
        }
      } catch (CallFailed f) {
        if (!askAgain(f) || attempt >= SLOW_DOWN_TRIES || simulating()) {
          throw f;
        }
        Duration wait = f.retryAfter() != null ? f.retryAfter() : Duration.ofSeconds(1L << (attempt - 1));
        if (wait.compareTo(KitHttpLimits.MAX_WAIT) > 0) {
          throw f;
        }
        host.log().info(Words.lower(SERVICE) + " asked to slow down; waiting " + wait.toSeconds() + " s before asking again (nothing had been done)");
        try {
          sleep(wait);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw f;
        }
      }
    }
  }

  private void sleep(Duration d) throws InterruptedException {
    if (waits != null) {
      waits.sleep(d);
    } else {
      host.sleep(d);
    }
  }

  /** The kit's own limits, named for reading. */
  private static final class KitHttpLimits {
    static final Duration MAX_WAIT = KitHttp.MAX_WAIT;
  }

  /**
   * Whether a request that failed may be asked again at once, for it surely did nothing and may
   * succeed next time: a connection never made, a throttle, or the service saying "slow down".
   */
  static boolean askAgain(CallFailed f) {
    return switch (f.kind()) {
      case UNREACHABLE, THROTTLED -> true;
      case UNAVAILABLE -> Words.slowDown(f.status(), f.answer());
      default -> false;
    };
  }

  /**
   * Whether a failed request surely did nothing at the service: a connection never made, the
   * service saying "slow down" or throttling, or refusing it.
   */
  static boolean didNothing(CallFailed f) {
    return switch (f.kind()) {
      case UNREACHABLE, THROTTLED, SIGN_IN_REFUSED, REFUSED, NOT_ON_SERVICE -> true;
      case UNAVAILABLE -> Words.slowDown(f.status(), f.answer());
      default -> false;
    };
  }

  private KitAnswer exec(Call c, boolean once) throws NodeError {
    return exec(c, once, -1);
  }

  /** As above; with {@code cap} above 0 the answer is a file (an object or a part of one) up to that size. */
  private KitAnswer exec(Call c, boolean once, long cap) throws NodeError {
    return exec(c, once, cap, false);
  }

  /**
   * As above; {@code holding}: the caller holds working memory of its own (what it has gathered), so
   * reading the answer never waits for more: it is refused at once, as {@code Overloaded}.
   */
  private KitAnswer exec(Call c, boolean once, long cap, boolean holding) throws NodeError {
    Addressing.Target t = target(c.bucket(), c.key());
    Instant at = signingClock.get();
    Map<String, String> headers = new LinkedHashMap<>();
    headers.put("host", t.hostHeader());
    headers.put("x-amz-content-sha256", c.body().sha256);
    headers.put("x-amz-date", SigV4.STAMP.format(at));
    if (!credentials.sessionToken().isEmpty()) {
      headers.put("x-amz-security-token", credentials.sessionToken());
    }
    for (Map.Entry<String, String> h : c.headers().entrySet()) {
      if (h.getKey().startsWith("x-amz-")) {
        headers.put(h.getKey(), h.getValue());
      }
    }
    String query = SigV4.query(c.query());
    SigV4.Signed signed =
        SigV4.sign(
            c.method(),
            t.canonicalPath(),
            query,
            headers,
            c.body().sha256,
            credentials,
            settings.regionText(),
            "s3",
            at);
    KitRequest r =
        KitRequest.method(c.method(), t.path() + (query.isEmpty() ? "" : "?" + query));
    if (holding) {
      r.holding();
    }
    for (Map.Entry<String, String> h : c.headers().entrySet()) {
      r.header(h.getKey(), h.getValue());
    }
    r.header("x-amz-content-sha256", c.body().sha256);
    r.header("x-amz-date", SigV4.STAMP.format(at));
    if (!credentials.sessionToken().isEmpty()) {
      r.secretHeader("x-amz-security-token", credentials.sessionToken());
    }
    r.secretHeader("Authorization", signed.authorization()).secret(signed.signature());
    Body b = c.body();
    if (b.stream != null) {
      r.body(b.stream, b.length, c.contentType() == null ? "application/octet-stream" : c.contentType());
    } else if (b.bytes != null) {
      r.body(b.bytes, c.contentType() == null ? "application/octet-stream" : c.contentType());
    }
    if (c.timeout() != null) {
      r.timeout(c.timeout());
    }
    if (!once) {
      r.idempotent(); // send(Call) is for requests that are safe to repeat: the kit no longer decides it by the method
    }
    boolean[] transientClient = {false};
    KitHttp http;
    if (cap > 0) {
      r.asAttachment();
      client(t.base(), once, transientClient); // keeps the shared client alive while this one is made and closed
      http = capped(t.base(), cap);
      transientClient[0] = true;
    } else {
      http = client(t.base(), once, transientClient);
    }
    try {
      KitAnswer a = http.send(r);
      if (a.status() >= 300) {
        String redirect = redirectWords(a);
        a.close();
        throw new CallFailedLike(redirect);
      }
      return a;
    } finally {
      if (transientClient[0]) {
        http.close();
      }
    }
  }

  /** A redirect answer (the kit does not follow them) in words. */
  private static String redirectWords(KitAnswer a) {
    String region = a.header("x-amz-bucket-region");
    String where = a.header("location");
    return SERVICE
        + " answered "
        + a.status()
        + ": the bucket is not at this address"
        + (region != null ? " (it is in the region " + region + ": set it in the S3 storage service)" : "")
        + (where != null && region == null ? " (it points to another address: check the S3 storage service's endpoint and region)" : "");
  }

  /** A failure with only words (a redirect). */
  static final class CallFailedLike extends MustChange {
    private static final long serialVersionUID = 1L;

    CallFailedLike(String what) {
      super(what);
    }
  }

  // ---------------------------------------------------------------- object operations

  /** What a service says of an object. */
  record ObjectInfo(
      String bucket,
      String key,
      long size,
      String contentType,
      String etag,
      String lastModified,
      Map<String, String> metadata,
      String versionId,
      String storageClass,
      boolean maybeAPage) {}

  /** No such object (or bucket), in words. */
  static final class NoSuchObject extends NodeError {
    private static final long serialVersionUID = 1L;

    NoSuchObject(String what, Throwable cause) {
      super(what, cause);
    }
  }

  static ObjectInfo info(String bucket, String key, KitAnswer a) {
    Map<String, String> meta = new LinkedHashMap<>();
    for (Map.Entry<String, String> h : a.headers().entrySet()) {
      if (h.getKey().startsWith("x-amz-meta-")) {
        meta.put(h.getKey().substring("x-amz-meta-".length()), h.getValue());
      }
    }
    long size = -1;
    String range = a.header("content-range");
    if (range != null && range.contains("/")) {
      try {
        size = Long.parseLong(range.substring(range.indexOf('/') + 1).strip());
      } catch (NumberFormatException e) {
        size = -1;
      }
    }
    if (size < 0 && a.header("content-length") != null) {
      try {
        size = Long.parseLong(a.header("content-length").strip());
      } catch (NumberFormatException e) {
        size = -1;
      }
    }
    return new ObjectInfo(
        bucket,
        key,
        size,
        a.header("content-type"),
        unquote(a.header("etag")),
        a.header("last-modified"),
        meta,
        a.header("x-amz-version-id"),
        a.header("x-amz-storage-class"),
        maybeAPage(a));
  }

  static String unquote(String etag) {
    if (etag == null) {
      return null;
    }
    String e = etag.strip();
    if (e.startsWith("W/")) {
      e = e.substring(2);
    }
    return e.length() >= 2 && e.startsWith("\"") && e.endsWith("\"") ? e.substring(1, e.length() - 1) : e;
  }

  /**
   * S3 gives an ETag with every object: an answer without one is something else, such as a proxy's
   * maintenance page, and taking it as the object would pass a flow the wrong content.
   */
  private static KitAnswer theObject(KitAnswer a) throws NodeError {
    if (a.header("etag") == null) {
      boolean html = html(a);
      a.close();
      throw new NodeError(
          SERVICE + " answered with " + (html ? "a web page, not" : "something that is not") + " the object"
              + " (it gave no ETag; check the endpoint of the S3 storage service)");
    }
    return a;
  }

  private static boolean html(KitAnswer a) {
    String type = a.header("content-type");
    return type != null && type.strip().toLowerCase(Locale.ROOT).startsWith("text/html");
  }

  /**
   * A web page with an ETag but none of the request marks of S3: it may be a stored page, so it
   * passes, and the node log says to check.
   */
  static boolean maybeAPage(KitAnswer a) {
    return html(a) && a.header("x-amz-request-id") == null && a.header("x-amz-id-2") == null;
  }

  static String checkThePage(String key) {
    return SERVICE + " answered with a web page for '" + Support.cut(key, 80) + "': check that this is the object";
  }

  ObjectInfo head(String bucket, String key) throws NodeError {
    try (KitAnswer a = theObject(send(new Call("HEAD", bucket, key)))) {
      return info(bucket, key, a);
    } catch (CallFailed f) {
      throw notFound(f, bucket, key);
    }
  }

  /** The failure, or a {@link NoSuchObject} in words when the service said there is none. */
  NodeError notFound(CallFailed f, String bucket, String key) {
    if (f.status() == 404) {
      String code = Words.code(f.answer());
      if ("NoSuchBucket".equals(code)) {
        return new NoSuchObject("There is no bucket '" + bucket + "' on this S3 storage service", f);
      }
      return new NoSuchObject(
          "There is no object '" + Support.cut(key, 100) + "' in the bucket '" + bucket + "'", f);
    }
    return f;
  }

  void delete(String bucket, String key) throws NodeError {
    // DELETE is safe to repeat: deleting what is gone is not an error (S3 answers 204 either way)
    try (KitAnswer a = send(new Call("DELETE", bucket, key))) {
      String refusal = unconfirmed(a.text(), "a delete");
      if (refusal != null) {
        throw new NodeError(refusal + ": the object may or may not have been deleted");
      }
    } catch (CallFailed f) {
      if (f.status() == 404 && "NoSuchBucket".equals(Words.code(f.answer()))) {
        throw notFound(f, bucket, key);
      }
      throw f;
    }
  }

  /**
   * S3 confirms a put and a delete with no body. Null for that; else the words for what came
   * instead: a web page taken as done would lose the object a flow then deletes elsewhere.
   */
  private static String unconfirmed(String text, String what) {
    String error = Words.of(200, text);
    return error != null ? error : Xml.refusal(text, "", "the confirmation of " + what);
  }

  /** What a put stored. */
  record Stored(String etag, String versionId) {}

  Stored put(
      String bucket,
      String key,
      Body body,
      String contentType,
      Map<String, String> metadata,
      boolean onlyIfNew)
      throws NodeError {
    Call c = new Call("PUT", bucket, key).body(body, contentType);
    for (Map.Entry<String, String> m : metadata.entrySet()) {
      c = c.header("x-amz-meta-" + m.getKey(), m.getValue());
    }
    if (onlyIfNew) {
      c = c.header("if-none-match", "*");
    }
    try (KitAnswer a = once(c.timeout(uploadTime(body.length)))) {
      String refusal = unconfirmed(a.text(), "a put");
      if (refusal != null) {
        throw new Unsure(refusal + ": the object may or may not have been stored", null);
      }
      return new Stored(unquote(a.header("etag")), a.header("x-amz-version-id"));
    } catch (CallFailed f) {
      throw lost(f, "The object was not stored", "The object may or may not have been stored");
    }
  }

  /** A time limit for sending a body of this length: a minute, and a minute more per 8 MiB. */
  static Duration uploadTime(long bytes) {
    return Duration.ofSeconds(60 + 60 * (Math.max(0, bytes) / (8L * 1024 * 1024)));
  }

  /**
   * A failure of a request that is not sent again: whether it may have been carried out is said
   * after the kit's words.
   */
  static NodeError lost(CallFailed f, String notDone, String maybeDone) {
    if (didNothing(f)) {
      return f.getMessage().contains("not repeated") ? f : withWords(f, f.getMessage() + ". " + notDone + ".");
    }
    String m = f.getMessage();
    return new Unsure(
        m
            + (m.contains("not repeated") ? "" : " (not repeated)")
            + ". "
            + maybeDone
            + ": it is not sent again, so check before sending it once more.",
        f);
  }

  private static NodeError withWords(CallFailed f, String words) {
    return new NodeError(words, f);
  }

  /** A request that was sent and may or may not have been carried out (and is not sent again). */
  static final class Unsure extends NodeError {
    private static final long serialVersionUID = 1L;

    Unsure(String what, Throwable cause) {
      super(what, cause);
    }
  }

  Stored copy(String fromBucket, String fromKey, String bucket, String key)
      throws NodeError {
    checkBucket(fromBucket);
    checkKey(fromKey);
    String source = "/" + SigV4.encode(fromBucket, false) + "/" + SigV4.encode(fromKey, true);
    Call c = new Call("PUT", bucket, key).header("x-amz-copy-source", source);
    try (KitAnswer a = once(c.timeout(Duration.ofMinutes(10)))) {
      String text = a.text();
      failIfError(text, "copy");
      String refusal = Xml.refusal(text, "CopyObjectResult", "the result of a copy");
      if (refusal != null) {
        throw new Unsure(refusal + ": the object may or may not have been copied", null);
      }
      return new Stored(Words.element(text, "ETag") == null ? null : unquote(Words.element(text, "ETag")), a.header("x-amz-version-id"));
    } catch (CallFailed f) {
      if (f.status() == 404) {
        throw notFound(f, fromBucket, fromKey);
      }
      throw lost(f, "Nothing was copied", "The object may or may not have been copied");
    }
  }

  /** S3 sometimes answers 200 with an error in the body (a copy, the end of a multipart upload). */
  void failIfError(String xml, String what) throws NodeError {
    if (xml != null && xml.contains("<Error>")) {
      String words = Words.of(200, xml);
      throw new NodeError(
          (words == null ? SERVICE + " answered 200 with an error" : words)
              + ": the "
              + what
              + " was not made");
    }
  }

  /** An object, whole, in working memory: the caller closes the answer. */
  KitAnswer getObject(String bucket, String key, long cap) throws NodeError {
    Call c = new Call("GET", bucket, key);
    try {
      return theObject(exec(c, false, cap));
    } catch (CallFailed f) {
      throw notFound(f, bucket, key);
    }
  }

  /** A part of an object, held in working memory: the caller closes the answer. */
  KitAnswer getRange(String bucket, String key, long from, long to, String etag) throws NodeError {
    Call c = new Call("GET", bucket, key).header("range", "bytes=" + from + "-" + to);
    // the same object as the first part: If-Match says so (a changed object is a 412)
    if (etag != null) {
      c = c.header("if-match", "\"" + etag + "\"");
    }
    try {
      return theObject(exec(c, false, to - from + 1));
    } catch (CallFailed f) {
      if (f.status() == 412) {
        throw new NodeError(
            "The object '" + Support.cut(key, 100) + "' changed while it was being read (the service answered 412 to a part)", f);
      }
      throw notFound(f, bucket, key);
    }
  }

  /** Lists a bucket, following pages until {@code most} keys or no more. */
  record Listing(List<Entry> objects, List<String> prefixes, boolean truncated, String next) {}

  record Entry(String key, long size, String lastModified, String etag, String storageClass) {}

  /** One page of a list. */
  Listing listPage(
      String bucket, String prefix, String delimiter, String startAfter, String token, int max)
      throws NodeError {
    return listPage(bucket, prefix, delimiter, startAfter, token, max, false);
  }

  /**
   * One page of a list; {@code holding}: the caller holds the objects it has gathered, so the read
   * never waits for working memory (refused at once as {@code Overloaded}).
   */
  Listing listPage(
      String bucket,
      String prefix,
      String delimiter,
      String startAfter,
      String token,
      int max,
      boolean holding)
      throws NodeError {
    Call c =
        new Call("GET", bucket, null)
            .query("list-type", "2")
            .query("encoding-type", "url")
            .query("max-keys", Integer.toString(max));
    if (prefix != null && !prefix.isEmpty()) {
      c = c.query("prefix", prefix);
    }
    if (delimiter != null && !delimiter.isEmpty()) {
      c = c.query("delimiter", delimiter);
    }
    if (startAfter != null && !startAfter.isEmpty()) {
      c = c.query("start-after", startAfter);
    }
    if (token != null) {
      c = c.query("continuation-token", token);
    }
    try (KitAnswer a = exec(c, false, -1, holding)) {
      String text = a.text();
      String error = Words.of(200, text); // an error sent with status 200 is not an empty bucket
      if (error != null) {
        throw new NodeError(error);
      }
      return Xml.listing(text);
    } catch (CallFailed f) {
      if (f.status() == 404) {
        throw notFound(f, bucket, "");
      }
      throw f;
    }
  }

  // ---------------------------------------------------------------- multipart upload

  String startMultipart(String bucket, String key, String contentType, Map<String, String> metadata)
      throws NodeError {
    Call c = new Call("POST", bucket, key).query("uploads", "").body(Body.none(), contentType);
    for (Map.Entry<String, String> m : metadata.entrySet()) {
      c = c.header("x-amz-meta-" + m.getKey(), m.getValue());
    }
    try (KitAnswer a = once(c)) {
      String id = Words.element(a.text(), "UploadId");
      if (id == null || id.isBlank()) {
        throw new NodeError(SERVICE + " answered the start of a multipart upload without an upload id");
      }
      return id;
    } catch (CallFailed f) {
      throw lost(f, "The multipart upload was not started", "The multipart upload may or may not have been started (no part was sent)");
    }
  }

  /** Sends one part, which is tried again if need be: the same part number is the same part. */
  String uploadPart(String bucket, String key, String uploadId, int number, byte[] buffer, int length, String sha256)
      throws NodeError {
    Call c =
        new Call("PUT", bucket, key)
            .query("partNumber", Integer.toString(number))
            .query("uploadId", uploadId)
            .body(Body.of(buffer, length, sha256), "application/octet-stream")
            .timeout(uploadTime(length));
    try (KitAnswer a = send(c)) {
      String etag = a.header("etag");
      if (etag == null) {
        throw new NodeError(SERVICE + " took part " + number + " but gave no ETag for it");
      }
      return etag;
    }
  }

  /** Ends the upload: the object appears whole, or not at all. */
  Stored complete(String bucket, String key, String uploadId, List<String> etags) throws NodeError {
    StringBuilder x = new StringBuilder("<CompleteMultipartUpload>");
    for (int i = 0; i < etags.size(); i++) {
      x.append("<Part><PartNumber>").append(i + 1).append("</PartNumber><ETag>")
          .append(etags.get(i).replace("&", "&amp;").replace("<", "&lt;"))
          .append("</ETag></Part>");
    }
    x.append("</CompleteMultipartUpload>");
    Call c =
        new Call("POST", bucket, key)
            .query("uploadId", uploadId)
            .body(Body.of(x.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)), "application/xml")
            .timeout(Duration.ofMinutes(10));
    try (KitAnswer a = once(c)) {
      String text = a.text();
      failIfError(text, "multipart upload");
      String refusal = Xml.refusal(text, "CompleteMultipartUploadResult", "the result of a multipart upload");
      if (refusal != null) {
        throw new Unsure(refusal + ": the multipart upload may or may not have been completed (its parts are left at the service)", null);
      }
      String etag = Words.element(text, "ETag");
      return new Stored(etag == null ? null : unquote(etag), a.header("x-amz-version-id"));
    } catch (CallFailed f) {
      throw lost(f, "The multipart upload was not completed", "The multipart upload may or may not have been completed (its parts are left at the service)");
    }
  }

  /** Gives up an upload so its parts are not kept (and billed); never fails the caller. */
  void abort(String bucket, String key, String uploadId) {
    try (KitAnswer a = send(new Call("DELETE", bucket, key).query("uploadId", uploadId))) {
    } catch (NodeError | RuntimeException e) {
      host.log().warn("The multipart upload of '" + Support.cut(key, 80) + "' could not be given up (its parts may be kept at the service): " + Why.of(e));
    }
  }

  // ---------------------------------------------------------------- presigned addresses

  /** A presigned address: no request is made. */
  String presign(String method, String bucket, String key, long expiresSeconds, Map<String, String> params)
      throws NodeError {
    Addressing.Target t = target(bucket, key);
    String q =
        SigV4.presign(
            method,
            t.hostHeader(),
            t.canonicalPath(),
            params,
            credentials,
            settings.regionText(),
            "s3",
            expiresSeconds,
            signingClock.get());
    return t.base() + t.path() + "?" + q;
  }

  // ---------------------------------------------------------------- hashing

  /** The hex SHA-256 of what a stream gives, read to its end. */
  static String hash(InputStream in) throws IOException {
    java.security.MessageDigest d = SigV4.digest();
    byte[] buf = new byte[64 * 1024];
    int n;
    while ((n = in.read(buf)) > 0) {
      d.update(buf, 0, n);
    }
    return SigV4.Hex.of(d.digest());
  }

  static String hash(Attachment a) throws NodeError {
    try (InputStream in = a.openStream()) {
      return hash(in);
    } catch (IOException e) {
      throw new NodeError("The attachment '" + a.name() + "' could not be read: " + Why.of(e), e);
    }
  }

  /** The most this client's keys of clients; for tests. */
  int clientsKept() {
    return clients.size();
  }

  @Override
  public void close() {
    for (KitHttp k : clients.values()) {
      k.close();
    }
    clients.clear();
  }

  /** Builds the list of header names a signed request carries, for tests. */
  static List<String> signedHeaderNames(String authorization) {
    int i = authorization.indexOf("SignedHeaders=");
    if (i < 0) {
      return List.of();
    }
    String rest = authorization.substring(i + "SignedHeaders=".length());
    return new ArrayList<>(List.of(rest.substring(0, rest.indexOf(',')).split(";")));
  }
}
