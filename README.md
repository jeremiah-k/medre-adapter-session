# MEDRE Session adapter (prototype)

A bounded, text-only prototype of a MEDRE adapter for Session Messenger,
built on the [`session-python`](https://pypi.org/project/session-python/1.0.5/)
client library (pinned exactly at 1.0.5, MIT). It carries plain text
between one dedicated bridge identity and an explicit allowlist of
one-to-one peer Session IDs, and to and from configured Session Communities
rooms (SOGS). See the [Communities guide](docs/communities.md) for the room
protocol and its qualification posture.

This is a prototype. Whether it becomes a public bridge is a release
decision that has not been made. Nothing here has been qualified against
the official Session clients; see [what must be qualified](#what-must-be-qualified-before-a-release)
and the [setup guide](docs/setup.md).

## Transport posture: direct transport, no anonymity claim

The inspected library (session-python 1.0.5) makes **direct storage-node
RPCs with TLS certificate verification disabled** (storage nodes present
self-signed certificates by design), and it fetches **seed nodes and file
attachments over plain HTTP**. Official Session clients route these
requests through onion-request circuits instead. The adapter's `proxy`
option (`socks5://`, `socks5h://`, `http://`) is a network configuration
option, not the official routing design: it changes where the TCP
connections originate, not the direct-transport shape of the protocol
traffic.

**This prototype makes no production anonymity claim.** A deployment that
needs the metadata resistance of the official clients must not use this
adapter, because its traffic profile differs from an official client in
observable ways (direct storage-node contact, plain-HTTP seed and file
endpoints, polling cadence, client fingerprint). See
[docs/setup.md](docs/setup.md) for operator guidance and the proxy option.

## What it carries

Plain text, both directions, to allowlisted one-to-one peers and to and
from configured Community rooms:

- **Inbound (peers)**: decrypted data messages from allowlisted senders,
  deduped by swarm message hash. Sync copies of the account's own sends,
  foreign senders, empty bodies, and non-text traffic (typing indicators,
  read receipts, unsends, request responses) are dropped and counted in
  diagnostics.
- **Inbound (rooms)**: signature-verified text posts from configured
  rooms, deduped by the room-scoped server post ID. The bridge's own
  blinded posts, legacy unblinded posts, moderator whispers, edits,
  deletes and reaction updates are skipped by the room client and counted.
- **Outbound**: one rendered text body per delivery, truncated with its
  relay attribution prefix to the configured byte budget. The swarm
  receipt confirms `remote_service` — the message was stored on the
  recipient's swarm; a room receipt confirms server acceptance — the post
  was assigned its native identity — and neither is ever promoted to
  recipient delivery or read evidence.

Everything else stays off: groups, attachments, replies/quotes, reactions,
read receipts, typing indicators, edits, deletes, avatars, profiles.

## Reliability design

The SDK keeps its retrieval cursors in memory and advances them past
messages it failed to parse, so **the adapter owns per-namespace durable
cursors** and advances a checkpoint only after a retrieved batch settles
as durably admitted, duplicated, filtered, or observed non-text. Event
identities derive from the swarm message hash, so a restart that re-retrieves
the 14-day store-and-forward window deduplicates instead of double-delivering.
Community rooms get the same treatment with one durable sequence
checkpoint per room, bound in its metadata to the room origin, its server
key and the bridge account; the checkpoint advances only after a verified
page settles, and the room-scoped server post ID deduplicates a
re-retrieved page.
One poll is bounded by `poll_timeout_seconds` as the swarm request budget;
a poll that outlives the budget is counted as stalled. The loop remains
responsive while the worker retains the outstanding blocking call; no
further poll is queued until that call settles. Cancelling a delivery wait cannot cancel the in-flight blocking
SDK request, so the transport retains the worker until the submission
settles and classifies such a send as **ambiguous** — never as cancelled,
and never retried — reporting the settled receipt as a completed hand-off
when the drain observes it.

## Secrets

The account seed (13-word mnemonic) is a total-identity secret with no
rotation. It reaches the adapter only through MEDRE's environment override
convention, `MEDRE_ADAPTER__<INSTANCE>__MNEMONIC`, where `<INSTANCE>` is
the adapter's instance token: `MEDRE_ADAPTER__SESSION__MNEMONIC` for an
instance named `session`, `MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC` for
one named `session_bridge`. The seed is never stored in
plain configuration, never logged, never echoed in diagnostics or SDK
error text, and the adapter never generates or provisions an identity.
Create the bridge identity in the official Session app, never reuse a
personal identity, and treat the mnemonic in process memory as the trust
root. See [docs/setup.md](docs/setup.md).

Proxy URLs may contain credentials and are also secret fields. Before core
registration, qualify MEDRE's generic environment-provenance and support-bundle
redaction for `mnemonic` and `proxy`; the adapter's own redaction does not
control those core paths.

## Test tiers

- **SDK-free default tier** (`pytest -m "not sdk"`): the bulk of the
  suite — config, canonical mapping, durable admission, cursors,
  checkpoints, transport worker, stalled-poll bound, send classification,
  renderer, fake, registration — runs against a scripted fake client with
  no SDK installed.
- **Offline SDK tier** (`pytest -m sdk`): exercise the pinned
  `session-python==1.0.5` client against an in-process fake swarm, and check
  Community HTTP requests and author signatures with synthetic identities.
  This tier runs without sockets.
- **Live tier**: not run here. The owner would need to provide (1) a
  dedicated bridge mnemonic from an identity created in the official
  Session app, supplied through the environment override; (2) the
  account's own Session ID for configuration sanity; (3) a second device
  or app instance as an independent peer for send, receive and receipt
  observation; (4) optionally a SOCKS5 proxy. No adapter code path creates
  accounts, and no live test is included in this repository.

## What must be qualified before a release

All of the following are unqualified in this prototype:

1. **Real receipt by the official app** — an official Session client
   displaying messages the bridge sent, and displaying bridge-sent text
   as expected by a human recipient.
2. **Delivery** — independent recipient observation that a message stored
   on the recipient's swarm is actually retrieved and rendered by the
   official client (swarm storage alone is not delivery).
3. **Durable cursors across real restarts** — that adapter-owned
   checkpoints survive process restarts against a real swarm without
   duplicating or skipping messages, including messages the SDK cannot
   parse.
4. **Cancellation and ambiguous sends** — that a cancelled or timed-out
   delivery behaves as designed against real blocking requests, including
   the honest classification of an attempt whose outcome stayed unknown.
5. **Client fingerprint** — how the direct-transport traffic profile
   differs from an official client, and whether that difference is
   acceptable for a public bridge at all.

## Examples

Complete reference configurations pairing Session with the other transports
live in [bridge configuration examples](examples/README.md), including the
Matrix pairings
[examples/matrix-session.yaml](examples/matrix-session.yaml) and
[examples/matrix-community.yaml](examples/matrix-community.yaml).

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for package tests and release
validation. Configuration, entry-point discovery, and the fake adapter
import without the SDK; only the client module imports `session_python`.
