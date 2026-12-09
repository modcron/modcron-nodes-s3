# Glossary

The words the S3 plugin uses in its code, help texts, errors and docs. Modcron's own words (node, trigger, flow,
service, alarm, simulated, stream, working memory, Modcron message) mean what the Modcron Node API says they mean. The
plugin kit's words (saved place, outage, refused sign-in, stuck, no resend once sent, answer cap, try) mean what the
[plugin kit's glossary](https://github.com/modcron/modcron-plugin-kit/blob/main/GLOSSARY.md) says.

**Bucket** — A named container of objects in an S3 storage service. A node names it, or uses the service's default
bucket. _Avoid_: container, folder, drive.

**Endpoint** — The address of an S3-compatible service that is not Amazon's (MinIO, Backblaze B2, Cloudflare R2,
Wasabi...). Empty means Amazon S3, whose address is made from the region. _Avoid_: base URL, host, server.

**Key** — An object's name in its bucket, such as `reports/2026/12/summary.csv`. The `/` only looks like folders: S3 has
none. _Avoid_: path, file name, object name.

**Late arrival** — An object whose modified time is older than one S3 In has already sent, because S3 gives an object
uploaded in parts the time its upload began. S3 In looks back over a window to find them. _Avoid_: straggler, backfill.

**Multipart upload** — An object put as numbered parts, ended by one request that makes it whole (or given up, so its
parts are not kept). Each part is tried again on its own; the start and the end are never sent again once they may have
arrived. _Avoid_: chunked upload, resumable upload.

**Object** — The content stored under a key in a bucket, with its size, content type, ETag, modified time and
metadata. _Avoid_: file, blob.

**Part** — One numbered piece of a multipart upload (5 MiB to 5 GiB, but the last), also the piece a get as a stream asks
for at a time. At most 10,000 to an object. Held in working memory only while it is read and sent. _Avoid_: chunk,
block.

**Presigned URL** — An address with a signature in it that lets anyone with it get or put one object until it expires,
with no key. Made without a request. _Avoid_: signed link, temporary link, share link.

**S3 storage** — The service (`s3-storage`): the endpoint (or Amazon's region), the access key and secret key, the
addressing and an optional default bucket. Nodes name it and hold no key. _Avoid_: account, connection, credentials.

**Signing** — Making each request prove it comes from the key's owner with AWS Signature Version 4, which this plugin
writes itself (no AWS SDK). Only signatures are ever sent, never the secret key. _Avoid_: authentication, login.
