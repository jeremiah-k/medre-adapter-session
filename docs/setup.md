# Set up a Session route (prototype)

This guide describes a prototype adapter. The transport carries plain text
between one dedicated bridge identity and explicitly allowlisted one-to-one
peers or configured Community rooms. It has not been qualified against the
official Session clients; the repository README lists what a release would
have to qualify first.

The bridge relays between two adapters. This guide sets up the Session side
first; any installed MEDRE adapter can be the other side. Matrix appears
below only as a worked example of that second side.

## Prepare the bridge identity

Create a dedicated bridge identity in the official Session app. Never reuse
a personal identity for the bridge: the mnemonic is the account's
total-identity secret, there is no rotation, and the mnemonic held in the
bridge process's memory is the trust root. Send one message in each
direction with every peer you plan to allowlist, so both sides hold the
conversation and message requests do not gate delivery.

## Install the adapter

The adapter is a prototype distribution with no package-index release, so
install it from this checkout. Core (`medre`) installs from the package
index: the adapter's metadata declares a `medre>=0.3.2` floor, and
installing the adapter also brings its pinned SDK (`session-python==1.0.5`)
and dependencies. This adapter itself supports Python 3.11–3.15; the
examples use Python 3.12, which also covers common pairing adapters such as
Matrix.

### Locked deployment project (recommended)

Declare the deployment in a `pyproject.toml` with the path of this
checkout, commit the resolved `uv.lock`, and sync from it:

```toml
[project]
name = "my-session-bridge"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
  "medre",
  "medre-adapter-session",
]

[tool.uv.sources]
medre-adapter-session = { path = "/absolute/path/to/medre-adapter-session" }
```

```sh
uv lock
uv sync --locked
```

Run the `medre` commands below through the project environment
(`uv run --locked medre ...`), or activate `.venv` and call `medre`
directly.

### Persistent `medre` command with a source catalog

Install core once as a uv tool, then add the adapter to the same tool
environment through a source catalog:

```sh
uv tool install --python 3.12 medre
medre init --sources session-sources.yaml
```

Edit the created catalog and add a `session` alias under `adapters` naming
this checkout:

```yaml
adapters:
  session: medre-adapter-session @ file:///absolute/path/to/medre-adapter-session
```

```sh
medre adapters install session --sources session-sources.yaml
```

A `file://` URL to a built wheel works the same way; the build command is
in [CONTRIBUTING](../CONTRIBUTING.md). Git sources, index versions and
pinning are covered in MEDRE's [adapter installation
reference](https://github.com/jeremiah-k/medre/blob/main/docs/ops/adapter-installation.md).

Verify either route with `medre adapters`: the `session` transport must be
listed with its SDK installed.

## Author the Session connection settings

Session declares no guided native setup form: in an interactive terminal,
this command reports that no provider-declared setup prompts exist and
defers to this guide, writing no file:

```sh
medre config native --transport session --adapter-id session_bridge --output session-check.yaml
```

Settings are authored in a private YAML file, `connections.yaml`. Create it
with the bridge instance:

```yaml
runtime:
  name: session-bridge

storage:
  backend: sqlite

adapters:
  session:
    session_bridge:
      peers:
        - "05aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
```

`peers` lists the allowlisted Session IDs (66 characters, starting `05`) of
the bridge's peers. For Community rooms, configure `rooms` with invitation
URLs instead, each carrying its room token and an explicit server public
key; the [Communities guide](communities.md) covers the room protocol and
[the community example](../examples/matrix-community.yaml) shows the
configuration shape. Peer messages are admitted only from allowlisted
Session IDs. Community posts are admitted from configured rooms after the
room-client signature and text filters; room membership is not a peer
allowlist. Deliveries to unconfigured peers or rooms are refused. The
optional `proxy` setting is described under [Transport posture](#transport-posture).

## Supply the account seed

The account seed reaches the adapter only through the environment, never
in the config file. The token follows the adapter instance name in the
route file (`MEDRE_ADAPTER__<INSTANCE>__MNEMONIC`); the example instance
`session_bridge` uses:

```sh
umask 077
read -rs MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC
export MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC
```

The adapter refuses to start without it, never logs it, and never writes
it to configuration, diagnostics or error text. Startup never generates a
mnemonic and never creates an account.

## Add the second adapter

Install the second adapter's distribution the same way as above, before
configuring: a configuration naming an uninstalled provider is refused.
Adapters that declare guided setup prompts author their connection block
offline. Matrix, for example, prompts for its homeserver, user ID and
access token:

```sh
medre config native --transport matrix --adapter-id matrix_bridge --config connections.yaml --output bridge.yaml
```

This reads the Session-side file, prompts for the provider-declared
values, validates the result, and writes it as a new file (guided commands
never overwrite). Extend the pattern to any second adapter: one with no
native prompts has its connection block authored in the same file, exactly
as this guide did for Session, following its own setup guide for the
account and credential it needs. The second adapter's account must work
before the route starts — for the Matrix example, a reachable homeserver,
the room joined by that account, and its credential. A route whose other
adapter cannot authenticate refuses to start even though the Session side
is fully configured.

## Build the route

```sh
medre config bridge --config bridge.yaml --source matrix_bridge --dest session_bridge --map '!room:example.org' '05aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' --direction bidirectional --output route.yaml
```

`--source` and `--dest` name the adapter instances, `--map` pairs the two
sides' conversation addresses, and `--direction` controls message flow
(`bidirectional`, `source_to_dest`, `dest_to_source`). Run the command
without these flags in a terminal to choose instances, direction and
context pairs from prompted lists instead; each pair is validated as it is
entered. A context is the platform's conversation address: on the Session
side that is the peer Session ID or the room invitation URL, exactly as
configured above; on the Matrix side, the room. The adapter declares no
structured destination kinds, so a route addressing Session through the
`session_id` or `community` destination kinds is refused while the
configuration loads. For a Community route, use the room invitation URL as
the Session context.

## Start and verify

Run `medre config check --config route.yaml` before starting, then:

```sh
medre run --config route.yaml
```

Verify the route with one text message from each side. A peer swarm
receipt (`remote_service`) records storage acceptance; a Community receipt
at the same level records room-server post acceptance. Neither proves
recipient delivery or reading. Independently observe receipt in an
official client before claiming recipient delivery; this prototype has not
qualified that boundary.

## Optional worked examples

[examples/matrix-session.yaml](../examples/matrix-session.yaml) and
[examples/matrix-community.yaml](../examples/matrix-community.yaml) are
complete, optional reference configurations pairing Session with Matrix.
They show the finished shape of a two-adapter file for operators who
prefer editing a full example over the guided commands; copy one into a
private file and replace its placeholders (it cannot be used directly with
`medre run`). The guided flow above does not need them.

The [examples index](../examples/README.md) lists every pairing, including
one-to-one mesh files and larger multi-adapter reference configurations.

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
