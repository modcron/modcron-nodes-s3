# Modcron S3 storage nodes

Plugin `modcron-nodes-s3` for [Modcron](https://github.com/modcron): put, get, delete, list, head, copy and presign
objects in **Amazon S3 and S3-compatible services** (MinIO, Backblaze B2, Cloudflare R2, Wasabi...), and watch a prefix
for new objects. It signs its requests itself (AWS Signature Version 4) and uses no AWS SDK. Contains none of
Amazon's code; it bundles only Modcron's own plugin kit (Apache-2.0).

## The service: S3 storage
Create one under Services. Fields: **Endpoint** (empty for Amazon S3), **Region**, **Access key**, **Secret key**
(a secret; never shown, logged or put in an error), **Session token** (optional, for temporary keys), **Addressing**
(automatic, path-style or virtual-hosted), **Default bucket** and **Check the server's certificate**. Make a key for
Modcron alone, allowed only what the flows need. A new secret key is used from the next call, with no reset.

| Service | Endpoint | Region | Addressing |
|---|---|---|---|
| Amazon S3 | empty | the bucket's | automatic |
| MinIO | `https://minio.example.com:9000` | any (`us-east-1`) | path-style |
| Cloudflare R2 | `https://<account>.r2.cloudflarestorage.com` | `auto` | path-style |
| Backblaze B2 | `https://s3.<region>.backblazeb2.com` | the one in the endpoint | path-style |
| Wasabi | `https://s3.<region>.wasabisys.com` | its region | automatic |

## The S3 node
**Operation**: put object, get object, delete object, list objects, head object, copy object, presigned URL. The result
goes to the *Result path* (`payload.s3`). Anything S3 refuses goes to the error output in its words ("S3 answered 403
AccessDenied: Access Denied").

- **put**: an attachment or a text. A larger attachment than *Multipart from* (64 MB) goes up in parts. *Only if new*
  refuses to replace. A **stream** reaching the `body` input is put as the object named by *Key* (`{{path}}` reads the
  Modcron message the stream started from), in parts of *Part size* (5 MB, up to 256): a file of any size goes through
  the smallest server, holding one part at a time. A stream that fails leaves no object.
- **get**: into an attachment (up to *Largest object*, 8 MB, at most 512), or **as a stream** on the `stream` output,
  in ranged reads of *Part size* pinned to the object's ETag (an object that changes while it is read fails the stream
  in words). An answer with no ETag, such as a proxy's maintenance page, is an error, not the object (get and head).
  An object, or a part, is read straight into one array and held once in working memory (a server with little
  memory gives one read a small share, more while nothing else holds any); one the server cannot hold or pass on now is
  refused in words.
- **list**: under a prefix, with a delimiter, following the pages of 1,000 up to *Most objects* (10,000), refused in
  words if over about 4 MB, never cut. `nextAfter` says where to carry on.
- **head**, **copy** (inside the service, up to 5 GB), **presigned URL** (GET or PUT, up to 7 days).
- **Never resent:** a put or copy that may have reached S3 is not sent again; the error says it may or may not have been
  stored. "Slow down" and 429 mean S3 did nothing and are waited out. A part of a multipart upload is tried again on
  its own. See [ADR 1](docs/adr/0001-a-put-is-never-sent-again-but-a-part-is.md).
- **A stop in a multipart upload.** If the server is stopped, or a deploy or a plugin update changes the node, while it
  waits to try a part again, the node gives that upload up at the service, so its parts are not kept there. When the
  node starts again, it uploads the object from the beginning. If the stop falls in a request instead, and the upload
  cannot end within the stop wait, the node gives it up too, but the message goes to the error output and the object is
  not uploaded again.
- **Sizes** are in MB, 1,048,576 bytes as everywhere in Modcron; below 1 MB in KB, below 1 KB in exact bytes.
- **Simulate** changes nothing: put, delete and copy say what they would do; get reads the details and the first
  200 bytes; list reads one page of 5.

## S3 In
A Modcron message for each new object under a prefix: `{bucket, key, size, etag, lastModified, storageClass}`, with the
object as an attachment if *Download* is on (one object at a time, up to *Largest object*). By default *new* means a later modified time than where it read to,
looking back over *Late arrivals* (10 minutes) so an upload in parts that finishes late is found; or by *key order*
for keys that grow. It reads the whole prefix at each look: **use a narrow prefix**. Nothing is sent twice or skipped,
also across a restart or an upgrade. See [ADR 2](docs/adr/0002-s3-in-looks-back-over-a-window.md).
With *Download* on, the object's ETag must be the one in the list, and an answer with no ETag is not the object;
else the check fails and is tried again.

**Trouble.** S3 In raises the node's alarm, keeps trying, and goes on by itself once the cause is
gone. That holds when S3 cannot be reached, throttles or answers with a server error, and when something needs a change:
a wrong or expired key, a permission, the server's clock, a bucket that is not there.
Only a refused key that the service answers with 401 can end the polling (Amazon S3 itself answers 403), and only with a
check interval under 150 seconds: *S3 In* tries 5 times, spread over 16 check intervals and about 5 and a half minutes
(about 22 minutes at 60 seconds), then ends its polling and its alarm stays. Correct the secret key under **Settings › Services**
and it goes on by itself, with no reset; if the key was right all along, reset the node. At 150 seconds or more it does not end its
polling at all.

## Not tried against the real providers
The tests run against a real MinIO and stand-ins. Amazon S3, R2, B2 and Wasabi have not been tried; the help says so.

## Build and test
Needs Java 26+, Maven, the Node API and the [plugin kit](https://github.com/modcron/modcron-plugin-kit) in the local
Maven repository. `mvn verify` runs the tests and a check of the built jar. The tests of the real-server kind start a
**MinIO** on the loopback address; MinIO is GNU AGPL v3 and is a **test tool only**: never in the jar or this repository.
They find its binary from `-Dminio.binary=...`, `$MODCRON_TEST_MINIO`, or the PATH, and are **skipped with a note** if
there is none. MinIO no longer publishes binaries: build the last source release (tag
`RELEASE.2025-10-15T17-29-55Z`, `CGO_ENABLED=0 go build -trimpath`).

## Licence
Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). Copyright 2026 Luumo Factory Limited.
