# Set up a Session route (prototype)

This guide describes a prototype adapter. The transport carries plain text
between one dedicated bridge identity and explicitly allowlisted one-to-one
peers or configured Community rooms. It has not been qualified against the official Session clients; the
repository README lists what a release would have to qualify first.

1. Create a dedicated bridge identity in the official Session app. Never
   reuse a personal identity for the bridge: the mnemonic is the account's
   total-identity secret, there is no rotation, and the mnemonic held in
   the bridge process's memory is the trust root. Send one message in each
   direction with every peer you plan to allowlist, so both sides hold the
   conversation and message requests do not gate delivery.

2. Create a private working directory. Set `ADAPTER_WHEEL` to the absolute
   path of the adapter wheel. To build it from a source checkout, run
   `python -m pip wheel --no-deps --wheel-dir dist .` in that checkout.

   ```sh
   python3.12 -m venv .venv
   . .venv/bin/activate
   python -m pip install "medre>=0.3.2" "$ADAPTER_WHEEL" medre-adapter-matrix
   ```

   Installing the wheel installs the pinned SDK (`session-python==1.0.5`)
   and its dependencies. The `medre` requirement resolves from the package
   index with the floor this adapter declares in its metadata
   (`medre>=0.3.2`); pip installs a released core that satisfies it. The
   example route below bridges Matrix and Session: `medre-adapter-matrix`
   is a separate distribution installed alongside from the package index —
   the Session wheel does not provide the Matrix side, and the Matrix
   adapter's own setup guide covers the account and credential its side of
   the route needs. Use `adapter_kind: fake` configurations to exercise
   the route without the SDK.

3. Copy [the example route](../examples/matrix-session.yaml) into the
   working directory and replace the Matrix homeserver, user and room, and
   the `peers` allowlist with the Session IDs (66 characters, starting
   `05`) of the bridge's peers — or configure `rooms` with Community
   invitation URLs, each carrying its room token and an explicit server
   public key (the [community example](../examples/matrix-community.yaml)
   shows that variant) — and set each route's `dest_channel` to the same
   Session ID or room URL. `dest_channel` is the only addressing form: the
   adapter declares no structured destination kinds, so the `session_id`
   and `community` destination kinds are refused while the configuration
   loads.
   Peer messages are admitted only from allowlisted Session IDs. Community
   posts are admitted from configured rooms after the room-client
   signature and text filters; room membership is not a peer allowlist.
   Deliveries to unconfigured peers or rooms are refused.

   The Matrix side of the route needs a working Matrix account before the
   route can start: a homeserver the account can reach, the room listed
   in `room_allowlist` joined by that account, and the account credential
   the Matrix adapter requires, supplied per the Matrix adapter's own
   setup guide. A route whose Matrix adapter cannot authenticate refuses
   to start even though the Session side is fully configured.

4. Supply the account seed through the environment, never in the config
   file. The token follows the adapter instance name in the route file
   (the example instance is `session_bridge`):

   ```sh
   umask 077
   read -rs MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC
   export MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC
   ```

   The adapter refuses to start without it, never logs it, and never
   writes it to configuration, diagnostics or error text. Startup never
   generates a mnemonic and never creates an account.

5. Start the route and verify it with one text message from each side:

   ```sh
   medre run --config matrix-session.yaml
   ```

   Run `medre config check --config matrix-session.yaml` before starting.
   For a Community route, substitute `matrix-community.yaml` in both
   commands. A peer swarm receipt (`remote_service`) records storage
   acceptance; a Community receipt at the same level records room-server
   post acceptance. Neither proves recipient delivery or reading.
   Independently observe receipt in an official client before claiming
   recipient delivery; this prototype has not qualified that boundary.

## Transport posture

The pinned library makes direct storage-node RPCs with certificate
verification disabled (storage nodes present self-signed certificates by
design) and fetches seeds and file attachments over plain HTTP. Official
Session clients use onion requests. The optional `proxy` setting
(`socks5://`, `socks5h://`, `http://`) moves where the connections
originate; it does not turn this adapter into the official routing design.
This prototype makes no anonymity claim. A deployment that requires the
official clients' metadata resistance must not use it.

## Knobs

- `poll_interval_seconds` (default 5) and `poll_max_delay_seconds`
  (default 60): bounded-rate polling with backoff and jitter after
  failures.
- `poll_timeout_seconds` (default 30): bounds the poll wait. A stalled
  SDK call retains its worker until it returns. Discovery and failover
  can outlive the timeout for an individual request.
- `send_timeout_seconds` (default 30): bounds the delivery wait before
  a short drain. Acknowledgment from the recipient's swarm is recorded
  even if the sender's sync copy fails. If submission remains uncertain
  after the drain, MEDRE suppresses automatic retry.
- `max_text_bytes` (default 8192, range 50..65536): the outbound byte
  budget including the attribution prefix.
- `namespaces` (default `[0, 2, 3, 4, 5]`): the swarm namespaces polled,
  each with its own durable cursor.

For first-release acceptance, see [Session qualification](qualification.md).
