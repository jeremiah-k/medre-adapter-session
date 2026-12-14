# Session adapter prototype: bounded text-only first cut

- Add the `medre.adapters.session` package: declarative plugin entry point
  with channel-addressed peers and signed Community rooms, SDK-free
  `SessionConfig` with a peer or room allowlist and a secret account seed, canonical mapping by
  swarm message hash, durable ingress with adapter-owned per-namespace
  cursors and checkpoints, the single-SDK-worker transport with the
  stalled-poll bound and the ambiguous-send classification, the relay
  attribution renderer, the network-free fake, and the stopped-state
  declaration.
- Retrieval settles as a bounded ordered prefix: the client drives the raw
  swarm retrieval and classifies each record itself, so a batch and its
  checkpoint never extend past the first record the client cannot decrypt
  or parse, observed non-text hashes anchor the checkpoint, and each poll
  that stops at an unresolved record advances the transport's
  `unresolved_polls` diagnostic and reads degraded until the record
  expires from the swarm store.
- First-cut limits: plain text to allowlisted one-to-one peers and
  configured Community rooms. No private groups, attachments, replies,
  reactions, read receipts, typing
  indicators, edits, or deletes. No account creation and no live tier; the
  adapter never contacts Session in any test.
- The transport posture is stated plainly: session-python 1.0.5 makes
  direct storage-node RPCs with certificate verification disabled plus
  plain-HTTP seed and file requests; official clients use onion requests;
  the proxy option is a network option, not the official routing design;
  no anonymity claim is made.
- Runtime dependencies are `medre>=0.3.2` and `session-python==1.0.5`.
- CI runs the SDK-free lane (`pytest -m "not sdk"` with released medre and
  no SDK installed) and the sdk lane against session-python 1.0.5, offline
  against the in-process fake swarm.
