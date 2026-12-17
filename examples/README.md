# MEDRE bridge configuration examples

Copy-and-edit templates for private MEDRE bridge files. Every file is a
complete multi-adapter configuration in the shape `medre run` accepts:
replace the placeholder hosts, rooms, channels, and peer IDs with your own
values, then validate the private copy with `medre config check` and
`medre routes plan` before starting the bridge. No file carries secrets or
credentials: supply tokens, keys, and seeds through environment overrides or
the provisioning steps in the [Session setup guide](../docs/setup.md). The
adapter [README](../README.md) covers the transport posture and the seed
override convention.

The values are illustrative placeholders — placeholder hosts, sample
channel addresses, sample peer IDs — not live endpoints. Session IDs are
local to your own bridge identity; substitute the allowlisted peers you
actually provision. No example carries the account seed: it reaches the
adapter only through the `MEDRE_ADAPTER__<INSTANCE>__MNEMONIC` environment
override described in the setup guide.

## Choosing an example

Pick the file that names your adapter pair. Multi-adapter files carry one
bidirectional route for every adapter pair in the file; use them as the
reference shape when a bridge spans more than two transports.

## Mesh and off-grid pairs

| File                                               | Bridge               | Purpose                                              |
| -------------------------------------------------- | -------------------- | ---------------------------------------------------- |
| [meshtastic-session.yaml](meshtastic-session.yaml) | Meshtastic ↔ Session | LoRa mesh radio traffic to allowlisted Session peers |
| [meshcore-session.yaml](meshcore-session.yaml)     | MeshCore ↔ Session   | MeshCore radio traffic to allowlisted Session peers  |
| [bitchat-session.yaml](bitchat-session.yaml)       | Bitchat ↔ Session    | Bluetooth mesh chat to allowlisted Session peers     |
| [lxmf-session.yaml](lxmf-session.yaml)             | LXMF ↔ Session       | Reticulum LXMF traffic to allowlisted Session peers  |

## Matrix pairings

| File                                           | Bridge                       | Purpose                                                                         |
| ---------------------------------------------- | ---------------------------- | ------------------------------------------------------------------------------- |
| [matrix-session.yaml](matrix-session.yaml)     | Matrix ↔ Session             | One Matrix room to allowlisted Session peers                                    |
| [matrix-community.yaml](matrix-community.yaml) | Matrix ↔ Session Communities | One Matrix room to a Session Communities (SOGS) room through its invitation URL |

`matrix-community.yaml` keeps its established template form: replace the
example homeserver, user ID, room ID, and Community invitation URL in a
private copy, and supply `MEDRE_ACCESS_TOKEN` through the environment. The
access token is an environment placeholder, so the file is a template
rather than a ready-to-run configuration.

## Multi-adapter reference configurations

| File                                                                                               | Adapters                                       | Purpose                                                   |
| -------------------------------------------------------------------------------------------------- | ---------------------------------------------- | --------------------------------------------------------- |
| [meshtastic-meshcore-session.yaml](meshtastic-meshcore-session.yaml)                               | Meshtastic, MeshCore, Session                  | Two radio transports into one Session bridge identity     |
| [meshtastic-meshcore-bitchat-session.yaml](meshtastic-meshcore-bitchat-session.yaml)               | Meshtastic, MeshCore, Bitchat, Session         | Complete route graph across two radios and Bitchat        |
| [matrix-meshtastic-meshcore-bitchat-session.yaml](matrix-meshtastic-meshcore-bitchat-session.yaml) | Matrix, Meshtastic, MeshCore, Bitchat, Session | Complete route graph across five transports               |
| [meshtastic-meshcore-bitchat-lxmf-session.yaml](meshtastic-meshcore-bitchat-lxmf-session.yaml)     | Meshtastic, MeshCore, Bitchat, LXMF, Session   | Complete route graph across two radios, Bitchat, and LXMF |

## Transport notes

- Bitchat examples depend on the temporary LitChat 0.2.0 headless backend on
  a Linux host with BlueZ; see the
  [Bitchat adapter README](https://github.com/jeremiah-k/medre-adapter-bitchat).
  Native Witchat support is still in development.
- Matrix examples run with `encryption_mode: plaintext` for simplicity. To
  bridge encrypted rooms, follow the
  [Matrix setup guide](https://github.com/jeremiah-k/medre-adapter-matrix/blob/main/docs/setup.md)
  and switch the mode to `e2ee_required`.
- The Session Communities room protocol and its qualification posture are
  described in the [Communities guide](../docs/communities.md).
- Partner adapter guides:
  [Meshtastic](https://github.com/jeremiah-k/medre-adapter-meshtastic),
  [MeshCore](https://github.com/jeremiah-k/medre-adapter-meshcore),
  [Bitchat](https://github.com/jeremiah-k/medre-adapter-bitchat),
  [LXMF](https://github.com/jeremiah-k/medre-adapter-lxmf),
  [Matrix](https://github.com/jeremiah-k/medre-adapter-matrix).
