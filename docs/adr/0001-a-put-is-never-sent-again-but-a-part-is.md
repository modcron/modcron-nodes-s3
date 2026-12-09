# 1. A put is never sent again, but a part of a multipart upload is

Status: accepted (for the first release).

## Context
HTTP counts PUT as safe to repeat, and the kit's client sends it again after a lost answer. For S3 that is wrong for a
put of an object (it may replace a newer version, or fire a bucket's event twice), a copy, and the start and end of a
multipart upload, and the brief for this plugin says never to resend what may have been received. A part of a multipart
upload is different: the same part number with the same bytes is the same part, whichever try it arrives in.

## Decision
- An object put, a copy, and the start and end of a multipart upload go through a client that makes one try. They are
  tried again only when the service surely did nothing: a connection never made, a 429, or an answer that says "slow
  down". A lost answer or a 5xx says in words that the object may or may not have been stored, and that it was not
  sent again.
- A part is sent through the kit's normal client, which tries it again after a 502, 503, 504 or a lost connection.
- A multipart upload that fails is given up at the service so its parts are not kept; one whose end may or may not have
  happened is left alone, since the object may be whole.

Rejected: sending every PUT again after a lost answer (a second put can undo a newer one); sending nothing again,
parts included (a 5 GiB upload would fail for one lost answer).

## Consequences
A lost answer to a single put leaves the person to check (head object) before putting again. The tests drop the
connection after the stand-in has read the request, and count the requests.
