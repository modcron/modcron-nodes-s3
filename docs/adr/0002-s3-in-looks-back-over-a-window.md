# 2. S3 In finds new objects by modified time, looking back over a window

Status: accepted (for the first release).

## Context
S3 cannot call a server that cannot be reached, so S3 In lists a prefix. A listing has no "changes since": only the keys
and their modified times. Keys do not grow (random names), and an object uploaded in parts has the modified time its
upload *began*, so it can appear behind objects already sent.

## Decision
- By default an object is new when its modified time is later than where the node read to, minus a window (10 minutes,
  settable, 0 for none). The saved place holds that time and a short hash of the key and ETag of each object sent inside
  the window, so a late arrival is found and nothing is sent twice. An object replaced under its key has a new ETag and
  time, so it is new again.
- Each look reads the whole prefix. A narrow prefix is cheap; a wide one costs a request per 1,000 keys, and the help
  says so. More than 2 million keys under a prefix is refused in words.
- For keys that grow, "key order" asks S3 only for the keys after the last one sent, and misses an earlier-sorting key.
- The place says what it was made for (bucket, prefix, way); another setting starts as on a first run, in the node log.
- More than 20,000 sent objects inside the window raise a floor under the window instead of growing the place, so none
  repeats, and a late arrival older than the floor is missed.

Rejected: S3 event notifications (need a reachable address and bucket configuration); versioning-based tracking (needs
versioning on); a time with no window (loses uploads in parts).
