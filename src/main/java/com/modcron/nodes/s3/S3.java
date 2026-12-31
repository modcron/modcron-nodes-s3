// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.kit.CallFailed;
import com.modcron.kit.KitAnswer;
import com.modcron.kit.Why;
import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * S3: one operation on an S3 storage service per Modcron message (or per stream): put, get, delete,
 * list, head, copy, or a presigned URL. A put is never sent again once it may have reached the
 * service (a lost answer is an error that says the object may or may not have been stored); a
 * multipart upload sends its parts one at a time and tries a part again, safely. A large object goes
 * in and out as a stream, at the pace of the slowest node on it, whatever its size.
 */
@NodeType(
    id = "s3",
    name = "S3",
    category = "files",
    icon = "bucket",
    simulateSafe = true,
    streamInputs = {"body"},
    streamOutputs = {"stream"},
    description =
        "Does one thing in S3 storage (Amazon S3, MinIO, Backblaze B2, Cloudflare R2, Wasabi...) for"
            + " each Modcron message: put object (an attachment, or a text; a large one goes up in"
            + " parts), get object (into an attachment, or as a stream of any size on the stream"
            + " output), delete object, list objects (under a prefix, following the pages, up to"
            + " Most objects), head object (its size, type, ETag and metadata), copy object (inside"
            + " the service) or presigned URL (an address that lets someone without a key get or put"
            + " one object until it expires). A stream reaching the stream input 'body' is put as the"
            + " object named by Key (a path in it reads the Modcron message the stream started"
            + " from), in parts of Part size, so a file of any size goes through the smallest"
            + " server; if the stream fails, the object is not made. A put or a copy is never sent"
            + " again once it may have reached the service: if the answer is lost, the error says"
            + " the object may or may not have been stored. A part of a large upload is tried again"
            + " on its own. Anything S3 refuses goes to the error output in its words, such as 'S3"
            + " answered 403 AccessDenied: Access Denied'. The result is written to the result path."
            + " When simulated nothing is changed: a put, a delete and a copy say what they would do,"
            + " a get reads the object's details and its first 200 bytes, a list reads one page of"
            + " 5 objects."
            + Help.NOT_TRIED)
public class S3 implements ProcessNode<S3.Config>, StreamNode<S3.Config> {

  /** Where the result goes when no result path is set. */
  static final String RESULT_PATH = "payload.s3";

  static final String PUT = "put object";
  static final String GET = "get object";
  static final String DELETE = "delete object";
  static final String LIST = "list objects";
  static final String HEAD = "head object";
  static final String COPY = "copy object";
  static final String PRESIGN = "presigned URL";

  static final List<String> OPERATIONS = List.of(PUT, GET, DELETE, LIST, HEAD, COPY, PRESIGN);

  static final String AS_ATTACHMENT = "attachment";
  static final String AS_STREAM = "stream";

  /** The default and largest of Part size, in MiB. */
  static final int DEFAULT_PART_MIB = 5;

  static final int MAX_PART_MIB = 256;

  /** The most Largest object takes, in MB. */
  static final int MAX_LARGEST_MIB = 512;

  /** What a list holds in working memory at most, counted in characters of its JSON. */
  static final long LIST_CHARS = 4L * 1024 * 1024;

  static final int MOST_OBJECTS = 10_000;

  /** The longest a presigned address lasts (S3's own limit: 7 days). */
  static final long MAX_EXPIRES = 604_800;

  /** How much of an object a simulated get shows. */
  static final int PREVIEW_BYTES = 200;

  /** How many objects a simulated list shows. */
  static final int PREVIEW_OBJECTS = 5;

  /** What S3 takes in user metadata, in bytes of header text. */
  static final int MAX_METADATA_BYTES = 2048;

  static final Pattern META_NAME = Pattern.compile("[a-z0-9][a-z0-9._-]{0,63}");

  public record Config(
      @Field(
              label = "Storage",
              kind = FieldKind.SERVICE,
              serviceType = "s3-storage",
              required = true,
              help = Help.STORAGE)
          String storage,
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              options = {PUT, GET, DELETE, LIST, HEAD, COPY, PRESIGN},
              defaultValue = "\"" + GET + "\"",
              help =
                  "What to do. put object: store an attachment or a text as an object. get object:"
                      + " read an object into an attachment, or as a stream. delete object: delete"
                      + " it (deleting what is not there is not an error). list objects: the keys"
                      + " under a prefix. head object: an object's size, type, ETag and metadata,"
                      + " without its content. copy object: copy an object inside the service."
                      + " presigned URL: an address that lets someone without a key get or put one"
                      + " object until it expires. A stream reaching the stream input 'body' is put.")
          String operation,
      @Field(
              label = "Bucket",
              templates = true,
              help =
                  "The bucket. Empty: the S3 storage service's default bucket. May use {{path}}.")
          String bucket,
      @Field(
              label = "Key",
              templates = true,
              showWhen = "operation=" + PUT + "|" + GET + "|" + DELETE + "|" + HEAD + "|" + COPY + "|" + PRESIGN,
              help =
                  "The object's key: its name in the bucket, such as reports/2026/12/summary.csv"
                      + " (the / only looks like folders). No leading /, and no segment that is just"
                      + " . or .. . For put object with a stream, a {{path}} reads the Modcron message"
                      + " the stream started from. For copy object: the key to copy to. May use"
                      + " {{path}}.")
          String key,
      // ---- put
      @Field(
              label = "Attachment",
              showWhen = "operation=" + PUT,
              help =
                  "The name of the attachment to put. Empty: the Modcron message's only attachment,"
                      + " if it has one. Give this or Text, not both. A larger attachment than"
                      + " Multipart from goes up in parts.")
          String attachment,
      @Field(
              label = "Text",
              kind = FieldKind.MULTILINE,
              templates = true,
              showWhen = "operation=" + PUT,
              help =
                  "Text to put as the object's content (UTF-8), instead of an attachment, such as"
                      + " {{payload.report}}. May use {{path}}.")
          String text,
      @Field(
              label = "Content type",
              templates = true,
              showWhen = "operation=" + PUT,
              help =
                  "The media type to store with the object, such as text/csv. Empty: the"
                      + " attachment's, the stream's, or application/octet-stream (text/plain for"
                      + " a text). May use {{path}}.")
          String contentType,
      @Field(
              label = "Metadata",
              kind = FieldKind.KEY_VALUE,
              templates = true,
              showWhen = "operation=" + PUT,
              help =
                  "Optional. Names and values stored with the object (S3 gives them back as x-amz-meta-"
                      + " headers). Names: lower case letters, digits, . _ - ; values: plain"
                      + " ASCII, at most 2 KB in all. May use {{path}}.")
          Map<String, String> metadata,
      @Field(
              label = "Only if new",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=" + PUT,
              help =
                  "On: store the object only if there is none with that key (S3's If-None-Match: *),"
                      + " so nothing is overwritten; if there is one, the Modcron message goes to the error"
                      + " output and nothing is stored. Off: an existing object is replaced. Not every"
                      + " S3-compatible service knows it: one that does not replaces the object.")
          Boolean onlyIfNew,
      @Field(
              label = "Multipart from (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "64",
              showWhen = "operation=" + PUT,
              help =
                  "An attachment larger than this goes up as a multipart upload, a part at a time"
                      + " (a smaller one in one PUT, read from the attachment as it is sent). From 5 to"
                      + " 5120. A stream is always put in parts of Part size, in one PUT if it fits"
                      + " in one part.")
          Integer multipartFromMib,
      @Field(
              label = "Part size (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "5",
              showWhen = "operation=" + PUT + "|" + GET,
              help =
                  "The size of one part, from 5 to 256 MB, held once in the server's working memory."
                      + " Put: a part of a multipart upload, held while it is sent (S3 takes at most"
                      + " 10,000 parts, so 5 MB goes up to about 48 GB). Get as a stream: how much of the"
                      + " object is asked for at a time, held while it is passed on. A smaller part uses"
                      + " less working memory.")
          Integer partSizeMib,
      // ---- get
      @Field(
              label = "Read as",
              kind = FieldKind.SELECT,
              options = {AS_ATTACHMENT, AS_STREAM},
              defaultValue = "\"" + AS_ATTACHMENT + "\"",
              showWhen = "operation=" + GET,
              help =
                  "attachment: the object becomes an attachment of the Modcron message (up to Largest"
                      + " object). stream: the object goes out on the stream output as it is read,"
                      + " any size, at the pace of the slowest node reading it (to File Write or"
                      + " Stream Buffer, say), and nothing goes out on 'out': the result (the object's details) is on the"
                      + " Modcron message the stream starts from. An object that changes while it is read fails the stream.")
          String readAs,
      @Field(
              label = "Largest object (MB)",
              kind = FieldKind.NUMBER,
              defaultValue = "8",
              showWhen = "operation=" + GET,
              help =
                  "The largest object read into an attachment, from 1 to 512 MB: a larger one is"
                      + " refused in words (read it as a stream instead). The object is read straight"
                      + " into its attachment and held once, in the server's working memory: a server with"
                      + " little memory gives one read a small share, more while nothing else holds any. An object the"
                      + " server cannot hold or pass on now is refused in words. Not used when reading as"
                      + " a stream.")
          Integer largestMib,
      @Field(
              label = "Attachment name",
              templates = true,
              showWhen = "operation=" + GET,
              help =
                  "The name of the attachment the object becomes. Empty: the last part of the key, such"
                      + " as summary.csv. May use {{path}}.")
          String attachmentName,
      // ---- list
      @Field(
              label = "Prefix",
              templates = true,
              showWhen = "operation=" + LIST,
              help = "Only keys that start with this, such as reports/2026/. Empty: all. May use {{path}}.")
          String prefix,
      @Field(
              label = "Delimiter",
              templates = true,
              showWhen = "operation=" + LIST,
              help =
                  "Optional, usually /. Keys that have it after the prefix are not listed one by one:"
                      + " they are rolled into 'prefixes' (the folders). May use {{path}}.")
          String delimiter,
      @Field(
              label = "Start after",
              templates = true,
              showWhen = "operation=" + LIST,
              help =
                  "Optional. List only keys that sort after this one, to carry on from where a"
                      + " truncated list ended (its 'nextAfter'). May use {{path}}.")
          String startAfter,
      @Field(
              label = "Most objects",
              kind = FieldKind.NUMBER,
              defaultValue = "1000",
              showWhen = "operation=" + LIST,
              help =
                  "The most objects listed, from 1 to 10,000. The pages of 1,000 are followed until this"
                      + " many or no more; 'truncated' says there were more. The list is held in the"
                      + " server's working memory: one over about 4 MB is refused in words, never cut.")
          Integer mostObjects,
      // ---- copy
      @Field(
              label = "Copy from bucket",
              templates = true,
              showWhen = "operation=" + COPY,
              help = "The bucket of the object to copy. Empty: the same bucket. May use {{path}}.")
          String sourceBucket,
      @Field(
              label = "Copy from key",
              templates = true,
              showWhen = "operation=" + COPY,
              help =
                  "The key of the object to copy (up to 5 GB: S3's limit for a copy in one go)."
                      + " May use {{path}}.")
          String sourceKey,
      // ---- presign
      @Field(
              label = "Method",
              kind = FieldKind.SELECT,
              options = {"GET", "PUT"},
              defaultValue = "\"GET\"",
              showWhen = "operation=" + PRESIGN,
              help =
                  "What the address allows: GET (download the object) or PUT (upload it, with any"
                      + " content).")
          String method,
      @Field(
              label = "Expires in (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "3600",
              showWhen = "operation=" + PRESIGN,
              help =
                  "How long the address works, from 1 second to 7 days (604800). Anyone who has it can"
                      + " do the action until then, with no key: keep it as short as the use allows."
                      + " Temporary keys end sooner than this. The address is in the result and in no"
                      + " log line.")
          Integer expiresSeconds,
      // ---- all
      @Field(
              label = "Missing is normal",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=" + HEAD,
              help =
                  "On: an object that is not there is a result {exists: false}, not an error. Off: it"
                      + " goes to the error output.")
          Boolean missingIsNormal,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"" + RESULT_PATH + "\"",
              help =
                  "Where the result is written: for put, what was stored (key, size, ETag, version);"
                      + " for get and head the object's details; for list the objects; for presigned"
                      + " URL the address. Must be under payload. When simulated, what would be done.")
          String resultPath) {}

  private volatile S3Api api;

  @Override
  public boolean skipsTlsChecks(Config c, ServiceView services) {
    S3Storage s = c.storage() == null ? null : services.service(c.storage(), S3Storage.class);
    return s != null && !s.checksCertificates();
  }

  @Override
  public void stop(NodeHost<Config> host) {
    S3Api a = api;
    api = null;
    if (a != null) {
      a.close();
    }
  }

  // ---------------------------------------------------------------- the draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = operation(c);
    if (!OPERATIONS.contains(op)) {
      problems.add(Problem.error("operation", "Not an operation: choose one of " + String.join(", ", OPERATIONS) + "."));
      return problems;
    }
    Support.checkResultPath(c.resultPath(), problems);
    for (String[] f :
        new String[][] {
          {"bucket", c.bucket()}, {"key", c.key()}, {"text", c.text()}, {"contentType", c.contentType()},
          {"prefix", c.prefix()}, {"delimiter", c.delimiter()}, {"startAfter", c.startAfter()},
          {"sourceBucket", c.sourceBucket()}, {"sourceKey", c.sourceKey()}, {"attachmentName", c.attachmentName()}
        }) {
      Support.checkTemplate(f[0], f[1], problems);
    }
    if (c.metadata() != null) {
      for (Map.Entry<String, String> m : c.metadata().entrySet()) {
        Support.checkTemplate("metadata", m.getValue(), problems);
        if (m.getKey() == null || !META_NAME.matcher(m.getKey().strip()).matches()) {
          problems.add(Problem.error("metadata", "The name '" + Support.cut(String.valueOf(m.getKey()), 40) + "' is not a metadata name (lower case letters, digits, . _ -)."));
        }
      }
    }
    String key = Support.blank(c.key()) ? "" : c.key().strip();
    boolean wantsKey = !op.equals(LIST);
    if (wantsKey && key.isEmpty() && !(op.equals(PUT))) {
      problems.add(Problem.error("key", "Give the object's key."));
    }
    if (!key.isEmpty() && !key.contains("{{")) {
      try {
        S3Api.checkKey(key);
      } catch (NodeError e) {
        problems.add(Problem.error("key", e.getMessage()));
      }
    }
    if (!Support.blank(c.bucket()) && !c.bucket().contains("{{")) {
      try {
        S3Api.checkBucket(c.bucket().strip());
      } catch (NodeError e) {
        problems.add(Problem.error("bucket", e.getMessage()));
      }
    }
    if (op.equals(PUT)) {
      if (!Support.blank(c.attachment()) && !Support.blank(c.text())) {
        problems.add(Problem.error("text", "Give an attachment or a text, not both."));
      }
      range(c.multipartFromMib(), 5, 5120, "multipartFromMib", "Multipart from", problems);
    }
    if (op.equals(PUT) || (op.equals(GET) && AS_STREAM.equals(c.readAs()))) {
      range(c.partSizeMib(), 5, MAX_PART_MIB, "partSizeMib", "Part size", problems);
    }
    if (op.equals(GET)) {
      range(c.largestMib(), 1, MAX_LARGEST_MIB, "largestMib", "Largest object", problems);
    }
    if (op.equals(LIST)) {
      range(c.mostObjects(), 1, MOST_OBJECTS, "mostObjects", "Most objects", problems);
    }
    if (op.equals(COPY) && Support.blank(c.sourceKey())) {
      problems.add(Problem.error("sourceKey", "Give the key of the object to copy."));
    }
    if (op.equals(PRESIGN)) {
      Integer e = c.expiresSeconds();
      if (e != null && (e < 1 || e > MAX_EXPIRES)) {
        problems.add(Problem.error("expiresSeconds", "From 1 second to 7 days (604800)."));
      }
    }
    return problems;
  }

  private static void range(Integer v, int min, int max, String field, String label, List<Problem> problems) {
    if (v != null && (v < min || v > max)) {
      problems.add(Problem.error(field, label + " is from " + min + " to " + max + "."));
    }
  }

  static String operation(Config c) {
    return Support.blank(c.operation()) ? GET : c.operation().strip();
  }

  // ---------------------------------------------------------------- one message

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
    Config c = host.config();
    String op = operation(c);
    // A key changed on the running service (a secret: no deploy, no restart) is used from this
    // message on.
    S3Api a = S3Api.current(api, host, c.storage(), null);
    api = a;
    String bucket = bucket(c.bucket(), in, a);
    try {
      return switch (op) {
        case PUT -> Outputs.to("out", put(in, host, a, bucket));
        case GET -> get(in, host, a, bucket);
        case DELETE -> Outputs.to("out", delete(in, host, a, bucket));
        case LIST -> Outputs.to("out", list(in, host, a, bucket));
        case HEAD -> Outputs.to("out", head(in, host, a, bucket));
        case COPY -> Outputs.to("out", copy(in, host, a, bucket));
        case PRESIGN -> Outputs.to("out", presign(in, host, a, bucket));
        default -> throw new NodeError("Unknown operation '" + op + "'");
      };
    } catch (CallFailed f) {
      throw f;
    }
  }

  private static String bucket(String template, Message in, S3Api a) throws NodeError {
    String b = Support.text(template, in);
    if (b.isEmpty()) {
      b = a.settings().bucket() == null ? "" : a.settings().bucket().strip();
    }
    S3Api.checkBucket(b);
    return b;
  }

  private static String key(Config c, Message in) throws NodeError {
    return S3Api.checkKey(Support.required(c.key(), in, "key"));
  }

  private static String lastPart(String key) {
    int i = key.lastIndexOf('/');
    String n = i < 0 ? key : key.substring(i + 1);
    return n.isEmpty() ? "object" : n;
  }

  private Message preview(Message in, NodeHost<Config> host, ObjectNode p, String line) throws NodeError {
    host.log().info("Simulated: " + line);
    p.put("simulated", true);
    return Support.write(in, host.config().resultPath(), p);
  }

  private static ObjectNode result(String bucket, String key) {
    ObjectNode r = Support.F.objectNode();
    r.put("bucket", bucket);
    if (key != null) {
      r.put("key", key);
    }
    return r;
  }

  // ---------------------------------------------------------------- put

  private Message put(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String key = key(c, in);
    Map<String, String> metadata = metadata(c, in);
    boolean onlyIfNew = Boolean.TRUE.equals(c.onlyIfNew());
    String type = Support.text(c.contentType(), in);
    String text = Support.render(c.text(), in);
    Attachment att = null;
    if (!Support.blank(c.attachment())) {
      String name = Support.text(c.attachment(), in);
      att = in.attachments().get(name);
      if (att == null) {
        throw new NodeError(
            "The Modcron message has no attachment named '"
                + Support.cut(name, 60)
                + "'"
                + (in.attachments().isEmpty() ? " (it has none)" : " (it has: " + String.join(", ", in.attachments().keySet()) + ")"));
      }
    } else if (text.isEmpty()) {
      if (in.attachments().size() == 1) {
        att = in.attachments().values().iterator().next();
      } else {
        throw new NodeError(
            in.attachments().isEmpty()
                ? "There is nothing to put: the Modcron message has no attachment and Text is empty"
                : "The Modcron message has several attachments ("
                    + String.join(", ", in.attachments().keySet())
                    + "): name the one to put in Attachment");
      }
    }
    byte[] bytes = att == null ? text.getBytes(StandardCharsets.UTF_8) : null;
    long size = att == null ? bytes.length : att.size();
    if (type.isEmpty()) {
      type = att == null ? "text/plain; charset=utf-8" : att.contentType() == null || att.contentType().isBlank() ? "application/octet-stream" : att.contentType();
    }
    long multipartFrom = mib(c.multipartFromMib(), 64);
    int part = (int) mib(c.partSizeMib(), DEFAULT_PART_MIB); // in bytes
    boolean multipart = att != null && size > multipartFrom;
    if (a.simulating()) {
      ObjectNode p = result(bucket, key);
      p.put("size", size);
      p.put("contentType", type);
      p.put("wouldPut", multipart ? "in " + ((size + part - 1) / part) + " parts of " + Support.size(part) : "in one request");
      return preview(
          in, host, p,
          "would put " + Support.size(size) + " as '" + Support.cut(key, 80) + "' in the bucket '" + bucket + "' (" + p.path("wouldPut").asString() + "); nothing was sent.");
    }
    long started = System.nanoTime();
    ObjectNode r = result(bucket, key);
    r.put("size", size);
    if (multipart) {
      try (InputStream s = att.openStream()) {
        Upload.Result u = Upload.run(a, host.memory(), host.log(), s, size, bucket, key, type, metadata, onlyIfNew, part);
        r.put("parts", u.parts());
        etag(r, u.etag(), u.versionId());
      } catch (IOException e) {
        throw new NodeError("The attachment '" + att.name() + "' could not be read: " + Why.of(e), e);
      }
    } else {
      if (size > S3Api.MAX_SINGLE_PUT) {
        throw new NodeError("The object is " + Support.size(size) + ", over the 5 GB S3 takes in one request: lower Multipart from");
      }
      S3Api.Body body =
          att == null
              ? S3Api.Body.of(bytes)
              : size == 0 ? S3Api.Body.none() : S3Api.Body.ofStream(att::openStream, size, S3Api.hash(att));
      try {
        S3Api.Stored s = a.put(bucket, key, body, type, metadata, onlyIfNew);
        etag(r, s.etag(), s.versionId());
      } catch (NodeError e) {
        throw already(e, key, bucket);
      }
    }
    host.log().debug("Put " + Support.size(size) + " as '" + Support.cut(key, 80) + "' in the bucket '" + bucket + "' in " + (System.nanoTime() - started) / 1_000_000 + " ms");
    return Support.write(in, c.resultPath(), r);
  }

  private static void etag(ObjectNode r, String etag, String version) {
    if (etag != null) {
      r.put("etag", etag);
    }
    if (version != null) {
      r.put("versionId", version);
    }
  }

  /** A 412 to an Only if new put or copy: there already is one. */
  private static NodeError already(NodeError e, String key, String bucket) {
    Throwable cause = e instanceof CallFailed ? e : e.getCause();
    if (cause instanceof CallFailed f && f.status() == 412) {
      return new NodeError(
          "There is already an object '" + Support.cut(key, 100) + "' in the bucket '" + bucket + "', and Only if new is on: nothing was stored",
          e);
    }
    return e;
  }

  private static long mib(Integer v, int dflt) {
    return (v == null ? dflt : v) * 1024L * 1024L;
  }

  private static Map<String, String> metadata(Config c, Message in) throws NodeError {
    Map<String, String> out = new LinkedHashMap<>();
    long bytes = 0;
    if (c.metadata() != null) {
      for (Map.Entry<String, String> m : c.metadata().entrySet()) {
        String name = m.getKey() == null ? "" : m.getKey().strip().toLowerCase(Locale.ROOT);
        if (!META_NAME.matcher(name).matches()) {
          throw new NodeError("'" + Support.cut(String.valueOf(m.getKey()), 40) + "' is not a metadata name (lower case letters, digits, . _ -)");
        }
        String value = Support.text(m.getValue(), in);
        for (char ch : value.toCharArray()) {
          if (ch < 0x20 || ch > 0x7e) {
            throw new NodeError("The metadata value of '" + name + "' has a character that is not plain ASCII: S3 takes plain ASCII in metadata (put other text in the object itself)");
          }
        }
        bytes += name.length() + value.length() + 11;
        out.put(name, value);
      }
    }
    if (bytes > MAX_METADATA_BYTES) {
      throw new NodeError("The metadata is " + bytes + " bytes, over the " + MAX_METADATA_BYTES + " S3 takes");
    }
    return out;
  }

  // ---------------------------------------------------------------- get

  private Outputs get(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String key = key(c, in);
    boolean stream = AS_STREAM.equals(c.readAs());
    if (a.simulating()) {
      S3Api.ObjectInfo info = a.head(bucket, key);
      ObjectNode p = details(info);
      String first = "";
      if (info.size() > 0) {
        try (KitAnswer r = a.getRange(bucket, key, 0, Math.min(PREVIEW_BYTES, info.size()) - 1, null)) {
          first = printable(r.bytes());
        }
      }
      p.put("start", first);
      return Outputs.to(
          "out",
          preview(
              in, host, p,
              "would get '" + Support.cut(key, 80) + "' (" + Support.size(info.size()) + ") from the bucket '" + bucket + "' " + (stream ? "as a stream" : "into an attachment") + "; it starts: " + first));
    }
    if (stream) {
      return getAsStream(in, host, a, bucket, key);
    }
    long limit = mib(c.largestMib(), 8);
    KitAnswer r;
    try {
      r = a.getObject(bucket, key, limit);
    } catch (CallFailed f) {
      if (f.kind() == CallFailed.Kind.TOO_LARGE) {
        throw new NodeError(
            "The object '" + Support.cut(key, 80) + "' is larger than Largest object (" + Support.size(limit) + "), the most read into a Modcron message: read it as a stream", f);
      }
      throw f;
    }
    try (r) {
      String name = Support.text(c.attachmentName(), in);
      if (name.isEmpty()) {
        name = lastPart(key);
      }
      S3Api.ObjectInfo info = S3Api.info(bucket, key, r);
      warnOfAPage(host.log(), info);
      ObjectNode d = details(info);
      d.put("attachment", name);
      Message out = r.attachTo(in, name);
      return Outputs.to("out", Support.write(out, c.resultPath(), d));
    }
  }

  private static void warnOfAPage(com.modcron.node.Logger log, S3Api.ObjectInfo info) {
    if (info.maybeAPage()) {
      log.warn(S3Api.checkThePage(info.key()));
    }
  }

  private Outputs getAsStream(Message in, NodeHost<Config> host, S3Api a, String bucket, String key) throws Exception {
    Config c = host.config();
    S3Api.ObjectInfo info = a.head(bucket, key);
    warnOfAPage(host.log(), info);
    ObjectNode d = details(info);
    Message origin = Support.write(in, c.resultPath(), d);
    long size = Math.max(0, info.size());
    int part = (int) mib(c.partSizeMib(), DEFAULT_PART_MIB); // in bytes
    String type = info.contentType();
    StreamInfo si = new StreamInfo(lastPart(key), type, size);
    String storage = c.storage();
    return Outputs.none()
        .andStream(
            AS_STREAM,
            origin,
            si,
            out -> {
              // the writer runs on the stream's own thread once the result is accepted: a client of its own
              try (S3Api reader = S3Api.of(host, storage, d2 -> Thread.sleep(d2))) {
                readInto(reader, host.log(), bucket, key, info, part, out);
              }
            });
  }

  /** Writes an object to a stream in parts, each asked for with a range and the object's ETag. */
  static void readInto(S3Api a, com.modcron.node.Logger log, String bucket, String key, S3Api.ObjectInfo info, int part, OutputStream out)
      throws NodeError, IOException {
    long size = info.size();
    long from = 0;
    while (from < size) {
      long to = Math.min(size, from + part) - 1;
      try (KitAnswer r = a.getRange(bucket, key, from, to, info.etag())) {
        byte[] b = r.bytes();
        if (b.length != to - from + 1) {
          throw new NodeError(
              "The object '" + Support.cut(key, 80) + "' did not give the part asked for (bytes " + from + " to " + to + ", got " + b.length + " bytes): it may have changed while it was read");
        }
        out.write(b); // waits while the readers are behind
      }
      from = to + 1;
    }
    log.debug("Streamed " + Support.size(size) + " of '" + Support.cut(key, 80) + "' from the bucket '" + bucket + "'");
  }

  static ObjectNode details(S3Api.ObjectInfo i) {
    ObjectNode d = result(i.bucket(), i.key());
    d.put("size", i.size());
    if (i.contentType() != null) {
      d.put("contentType", i.contentType());
    }
    if (i.etag() != null) {
      d.put("etag", i.etag());
    }
    if (i.lastModified() != null) {
      d.put("lastModified", i.lastModified());
    }
    if (i.versionId() != null) {
      d.put("versionId", i.versionId());
    }
    if (i.storageClass() != null) {
      d.put("storageClass", i.storageClass());
    }
    ObjectNode m = Support.F.objectNode();
    i.metadata().forEach(m::put);
    d.set("metadata", m);
    return d;
  }

  private static String printable(byte[] b) {
    String s = new String(b, StandardCharsets.UTF_8);
    for (char ch : s.toCharArray()) {
      if (ch == 0xFFFD || (ch < 0x20 && ch != '\n' && ch != '\r' && ch != '\t')) {
        return "(" + b.length + " bytes that are not text)";
      }
    }
    return s;
  }

  // ---------------------------------------------------------------- delete, head, copy, presign

  private Message delete(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    String key = key(host.config(), in);
    ObjectNode r = result(bucket, key);
    if (a.simulating()) {
      r.put("wouldDelete", true);
      return preview(in, host, r, "would delete '" + Support.cut(key, 80) + "' from the bucket '" + bucket + "'; nothing was deleted.");
    }
    a.delete(bucket, key);
    r.put("deleted", true);
    return Support.write(in, host.config().resultPath(), r);
  }

  private Message head(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String key = key(c, in);
    try {
      S3Api.ObjectInfo info = a.head(bucket, key);
      warnOfAPage(host.log(), info);
      ObjectNode d = details(info);
      d.put("exists", true);
      return Support.write(in, c.resultPath(), d);
    } catch (S3Api.NoSuchObject e) {
      if (Boolean.TRUE.equals(c.missingIsNormal()) && e.getMessage().startsWith("There is no object")) {
        ObjectNode d = result(bucket, key);
        d.put("exists", false);
        return Support.write(in, c.resultPath(), d);
      }
      throw e;
    }
  }

  private Message copy(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String key = key(c, in);
    String fromKey = S3Api.checkKey(Support.required(c.sourceKey(), in, "key to copy from"));
    String fromBucket = Support.text(c.sourceBucket(), in);
    if (fromBucket.isEmpty()) {
      fromBucket = bucket;
    }
    S3Api.checkBucket(fromBucket);
    ObjectNode r = result(bucket, key);
    r.put("sourceBucket", fromBucket);
    r.put("sourceKey", fromKey);
    if (a.simulating()) {
      return preview(in, host, r, "would copy '" + Support.cut(fromKey, 60) + "' of the bucket '" + fromBucket + "' to '" + Support.cut(key, 60) + "' in the bucket '" + bucket + "'; nothing was copied.");
    }
    S3Api.Stored s = a.copy(fromBucket, fromKey, bucket, key);
    etag(r, s.etag(), s.versionId());
    return Support.write(in, c.resultPath(), r);
  }

  private Message presign(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String key = key(c, in);
    String method = "PUT".equals(c.method()) ? "PUT" : "GET";
    long expires = c.expiresSeconds() == null ? 3600 : c.expiresSeconds();
    if (expires < 1 || expires > MAX_EXPIRES) {
      throw new NodeError("Expires in must be from 1 second to 7 days (604800), not " + expires);
    }
    Instant now = S3Api.signingClock.get();
    String url = a.presign(method, bucket, key, expires, Map.of());
    ObjectNode r = result(bucket, key);
    r.put("url", url);
    r.put("method", method);
    r.put("expiresInSeconds", expires);
    r.put("expiresAt", now.plusSeconds(expires).toString());
    if (a.settings().sessionToken() != null && !a.settings().sessionToken().isBlank()) {
      r.put("note", "The key has a session token: the address stops working when the token expires, whatever its own time");
    }
    return Support.write(in, c.resultPath(), r);
  }

  // ---------------------------------------------------------------- list

  private Message list(Message in, NodeHost<Config> host, S3Api a, String bucket) throws Exception {
    Config c = host.config();
    String prefix = Support.render(c.prefix(), in);
    String delimiter = Support.render(c.delimiter(), in);
    String after = Support.render(c.startAfter(), in);
    int most = c.mostObjects() == null ? 1000 : c.mostObjects();
    if (most < 1 || most > MOST_OBJECTS) {
      throw new NodeError("Most objects must be from 1 to " + MOST_OBJECTS + ", not " + most);
    }
    boolean simulated = a.simulating();
    if (simulated) {
      most = Math.min(most, PREVIEW_OBJECTS);
    }
    ArrayNode objects = Support.F.arrayNode();
    ArrayNode prefixes = Support.F.arrayNode();
    boolean truncated = false;
    String nextAfter = null;
    long chars = 0;
    String token = null;
    int objectsSeen = 0;
    try (MemoryLease lease = host.memory().reserve(1024)) {
      outer:
      while (true) {
        int ask = Math.min(S3Api.PAGE, most - objectsSeen);
        S3Api.Listing page;
        try {
          page = a.listPage(bucket, prefix, delimiter, after, token, Math.max(1, ask), objectsSeen > 0);
        } catch (com.modcron.node.Overloaded busy) {
          if (objectsSeen == 0) {
            throw busy;
          }
          // Objects are held and the read never waits for room while holding them (two lists each holding
          // objects and waiting for the other's would stall for the whole time limit).
          throw new NodeError(
              "The list holds "
                  + Support.count(objectsSeen, "object")
                  + " and the server has no working memory for the next page now ("
                  + busy.getMessage()
                  + "). Nothing was changed: ask for fewer objects (Most objects), a narrower Prefix or a Delimiter,"
                  + " or list again when other nodes have finished",
              busy);
        }
        for (S3Api.Entry e : page.objects()) {
          if (objectsSeen >= most) {
            truncated = true;
            break outer;
          }
          ObjectNode o = Support.F.objectNode();
          o.put("key", e.key());
          o.put("size", e.size());
          if (e.lastModified() != null) {
            o.put("lastModified", e.lastModified());
          }
          if (e.etag() != null) {
            o.put("etag", e.etag());
          }
          if (e.storageClass() != null) {
            o.put("storageClass", e.storageClass());
          }
          long cost = e.key().length() + 150;
          chars += cost;
          if (chars > LIST_CHARS) {
            throw new NodeError(
                "The list is over " + Support.size(LIST_CHARS) + " after " + Support.count(objectsSeen, "object")
                    + ", more than a node holds in working memory: ask for fewer objects (Most objects), a narrower Prefix, or a Delimiter, and list the rest in a second step with Start after");
          }
          lease.grow(MemoryEstimate.jsonText(cost));
          objects.add(o);
          objectsSeen++;
          nextAfter = e.key();
        }
        for (String p : page.prefixes()) {
          chars += p.length() + 20;
          prefixes.add(p);
        }
        if (objectsSeen >= most && page.truncated()) {
          truncated = true;
          break;
        }
        if (!page.truncated() || page.next() == null) {
          break;
        }
        token = page.next();
      }
    }
    ObjectNode r = result(bucket, null);
    r.put("prefix", prefix);
    r.set("objects", objects);
    r.set("prefixes", prefixes);
    r.put("count", objects.size());
    r.put("truncated", truncated);
    if (truncated && nextAfter != null) {
      r.put("nextAfter", nextAfter);
    }
    if (simulated) {
      return preview(in, host, r, "listed the first " + Support.count(objects.size(), "object") + " of the bucket '" + bucket + "' (a simulated list reads one page of at most " + PREVIEW_OBJECTS + ").");
    }
    return Support.write(in, c.resultPath(), r);
  }

  // ---------------------------------------------------------------- a stream in

  /**
   * A stream reaching the stream input 'body' is put as the object named by Key. The message it started
   * from gives {{path}}s their values; the result goes out on 'out'.
   */
  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    Config c = host.config();
    String op = operation(c);
    if (!op.equals(PUT)) {
      throw new NodeError("A stream can only be put, but this node's Operation is '" + op + "': set it to put object (or send the stream to another node)");
    }
    Message origin = in.origin();
    String key = key(c, origin);
    Map<String, String> metadata = metadata(c, origin);
    String type = Support.text(c.contentType(), origin);
    if (type.isEmpty()) {
      type = in.info().contentType() == null ? "application/octet-stream" : in.info().contentType();
    }
    int part = (int) mib(c.partSizeMib(), DEFAULT_PART_MIB); // in bytes
    if (host.simulating()) {
      host.log().info("Simulated: would put the stream" + (in.info().length() >= 0 ? " (" + Support.size(in.info().length()) + ")" : "") + " as '" + Support.cut(key, 80) + "'; nothing was read or sent.");
      return;
    }
    try (S3Api a = S3Api.of(host, c.storage(), d -> Thread.sleep(d))) {
      String bucket = bucket(c.bucket(), origin, a);
      Upload.Result u;
      try {
        u = Upload.run(a, host.memory(), host.log(), in.body(), in.info().length(), bucket, key, type, metadata, Boolean.TRUE.equals(c.onlyIfNew()), part);
      } catch (NodeError e) {
        throw already(e, key, bucket);
      }
      ObjectNode r = result(bucket, key);
      r.put("size", u.size());
      r.put("parts", u.parts());
      etag(r, u.etag(), u.versionId());
      host.send("out", Support.write(origin, c.resultPath(), r));
    }
  }

  /** The operations, for tests. */
  static Set<String> operations() {
    return Set.copyOf(OPERATIONS);
  }

  /** Reads a path, for tests. */
  static JsonNode at(Message m, String path) {
    return Path.parse(path).read(m);
  }
}
