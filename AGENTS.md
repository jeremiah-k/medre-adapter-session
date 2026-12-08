# Repository guidelines

Runtime code lives under `src/medre/adapters/session`. Keep configuration,
entry-point discovery, the fake, and every shared module independent of
`session_python`: only the client module may import the SDK. Platform
behavior belongs to the SDK-marked tests against the in-process fake swarm,
never to ad-hoc network runs; no test may contact Session seeds, storage
nodes, or file servers. Read [CONTRIBUTING.md](CONTRIBUTING.md) for package
tests and release validation.

Use the committed executable launcher for quality checks:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Run `.trunk/trunk upgrade` when refreshing tools, then fix and check before
committing. Python policy lives in `pyproject.toml`, and tool versions live
in `.trunk/trunk.yaml`. Preserve published schema bytes and upstream
launcher bytes.

Test lanes: the SDK-free lane (`python -m pytest -m "not sdk"`) must pass in
an environment without `session-python` — importing the plugin, config,
renderer, fake, protocols or session must never import it. The `sdk` marker
runs only in an environment with `session-python==1.0.5`, offline against
the monkeypatched fake swarm in `tests/session_helpers/`.

The account seed (mnemonic) is a total-identity secret. It reaches the
adapter only through the `MEDRE_ADAPTER__SESSION__MNEMONIC` environment
override, never through committed configuration, logs, diagnostics, or SDK
exception text; redact secrets and sanitize SDK exceptions and tracebacks
before they reach diagnostics. Never commit or collect a production
mnemonic, and never create a Session account from tests or adapter code.
Keep identities, local state, `.zcode/`, `.core/` and generated reports
outside Git. Keep each commit focused on one concern.
