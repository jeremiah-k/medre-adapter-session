# Session Communities

Session provides one-to-one messages, private groups and server-hosted Communities.
The MEDRE adapter routes one-to-one text and configured Community room text.
A Community is a chat room on a Session Open Group Server (SOGS), with a
native room token and post IDs. Its transport and identity rules differ
from the Session swarm used for one-to-one messages.

## Community client

The adapter's blocking Community client reads text posts from a room's ordered
update feed and submits signed text posts. It takes a room invitation URL with
an explicit server key, derives the server-scoped `15` blinded identity from the
bridge account, and verifies the author signature on received `15` and `25` posts.
The room server assigns the post ID and sequence and can enforce reading,
posting and moderation permissions. A successful submission acknowledges server
acceptance. The client treats lost or unverified submission responses as
uncertain, so routing can avoid blindly repeating a post. HTTP 429 is a known
refusal for throttled posts and certain moderation refusals, and PySOGS sends
no Retry-After with it; write-permission failures answer 403 instead. The
adapter classifies 429 as a retryable refusal and 403 as permanent, so core's
bounded retry budget owns the retry decision.

The connection uses HTTPS with normal certificate verification, through the
configured proxy when present and directly otherwise. Plain HTTP is limited
to literal loopback addresses for local qualification. The Community server
can read the room's content and observe its posting identities.
Official Session clients use onion routing. A dedicated bridge identity keeps
the deployment separate from a personal Session account.

The client checks the sequence of every row. It can advance past the bridge's
own posts, legacy unblinded posts, moderator whispers, edits, and deletes
without checking their signatures. For candidate text posts, an invalid
signature rejects the page. Valid signatures let the client skip unreadable,
unsupported, or oversized content within the 4 MiB HTTP response limit.
A page exceeding that limit returns no sequence boundary. Responses must be
UTF-8 JSON without duplicate keys or non-finite numbers; ambiguous objects
are refused before deriving a cursor or receipt.

The blocking client exposes this boundary to its caller. The request timeout
covers connection and read inactivity. The worker must own the in-flight
request until it exits, including after the caller's wall-clock wait expires.

## Connecting Communities to routes

Each configured room has its own address (the invitation URL with the
explicit server key, carried in a route's `dest_channel`) and its
own durable sequence checkpoint, bound in its metadata to the room origin,
its server key and the bridge account; a checkpoint bound to a different
origin, key or account refuses startup. The first use of a room admits its
retrieved history as `recovered`; the sequence advances only after a
verified page settles as durably admitted, duplicated or filtered. The
room-scoped server post ID is the deduplication identity, so a re-retrieved
page after a restart never double-delivers. Route destinations outside the
configured rooms are refused. A throttled post — HTTP 429, which PySOGS also
answers for other rejected posts — surfaces as a retryable failure and
retries under core's bounded retry budget; the refusal precedes storage, so
the retry cannot double-post. An explicit moderation refusal (the server's
`filtered: true` answer) stays permanent. An uncertain submission response is
classified ambiguous and never retried, and a cancelled wait reports the
settled acceptance through the exact-attempt feedback path — completed with
the room receipt, or failed with an inspect-before-replay error when no
acceptance is known.

Qualify the routes with an isolated PySOGS room and an independent client.
Verify receipt in each direction, restart without replay, and refusal of
writes to an unconfigured room. Add reference-server coverage for
permissions, throttling, and account or server-key changes before enabling
Community routes in release configuration.

## Additional Session capabilities

- **Community message relations and media.** Use the room post ID for replies,
  edits, deletes and reactions. Treat file upload and post association as
  distinct operations, and retain bytes through MEDRE's attachment admission
  path. Keep author captions with their files.
- **One-to-one message relations and attachments.** Qualify Session's message
  and encrypted-file formats against official clients. Keep roster fields and
  read receipts separate from room delivery evidence.
- **Private groups.** Treat group membership, keys and group-swarm recovery as
  their own transport contract. Use supported Session library primitives and
  qualify with group membership changes before routing private group content.
- **Disappearing messages.** Agree on retention and expiry across both ends of
  a route before relaying expiring content. Community text handling suppresses
  messages with expiry timers.
- **Calls.** Session's call signaling and media transport are separate from
  MEDRE's message routing interface.

## Protocol references

- [PySOGS HTTP API](https://github.com/session-foundation/session-pysogs/blob/75d0ef7c01b279d7eeb182cd8f3e45325f8f940c/api.yaml)
- [Session Desktop architecture](https://github.com/session-foundation/session-desktop/blob/dev/ARCHITECTURE.md)
