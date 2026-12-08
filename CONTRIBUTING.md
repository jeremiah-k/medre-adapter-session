# Development

## Scope and qualification

The adapter is a bounded, text-only prototype: plain text between one
bridge identity and an allowlisted peer list. Groups, attachments,
replies, reactions, read receipts, typing indicators, edits and deletes
stay out of scope, and no live tier exists in this repository. The
released-wheel qualification owns the `session-python` boundary; the
README lists what a release must qualify beyond these suites.

## Quality gate

Use the committed launcher for formatting and linting:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

CI runs the same all-file check. Run `.trunk/trunk upgrade` only for an
intentional toolchain refresh; inspect the pin changes, then rerun both
checks. Tool versions are owned by `.trunk/trunk.yaml`; Python policy
is owned by `pyproject.toml`. Renovate
tracks the inline upstream-source annotations on external pins;
preserve them when editing. Local `.zcode/`, `.core/`, reports and
caches stay out of Git.

## Released-wheel tests

Use a clean environment for each supported interpreter (3.11–3.15).
Build and install without the SDK first, then qualify the pinned SDK:

```bash
python -m pip wheel --no-deps --wheel-dir dist .
python -m pip install 'medre==0.3.2' 'pytest==9.2.0' 'pytest-asyncio==1.5.0' 'pytest-timeout==2.4.0'
python -m pip install --no-deps dist/*.whl
python -m pytest -m 'not sdk'
python -m pip install 'session-python==1.0.5' dist/*.whl
python -m pip check
python -m pytest -m sdk
```

The default lane must pass in an environment without `session-python`
installed: importing the plugin, config, renderer, fake, protocols or
session never imports the SDK, and a subprocess import guard pins that.
The sdk lane runs offline against the in-process fake swarm; no test in
this repository contacts Session seeds, storage nodes, file servers, or
any other Session endpoint, and no account is ever created.

Before any release, qualify both directions against the real transport
with an independent recipient through the official app, including
restart-durable cursors, cancellation behavior, and support-bundle
redaction. Record actual tested versions and evidence; SDK-free and
offline-SDK tests are not transport qualification.
