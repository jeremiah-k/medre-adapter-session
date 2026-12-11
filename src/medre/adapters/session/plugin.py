"""Declarative entry point for the Session adapter (registration stays light)."""

from medre.adapter_spec import (
    AdapterSample,
    AdapterSpec,
    NativeSetupInstructions,
    NativeSetupStep,
    SymbolRef,
)


def sample_config() -> AdapterSample:
    from .config import SAMPLE_PEER

    return AdapterSample(
        config={"peers": [SAMPLE_PEER]},
        channel=SAMPLE_PEER,
    )


def adapter_spec() -> AdapterSpec:
    package = "medre.adapters.session"
    return AdapterSpec(
        transport="session",
        # Declared literally; reading the core constant would hide API mismatches.
        api_version=1,
        config=SymbolRef(f"{package}.config", "SessionConfig"),
        runtime_config=SymbolRef(f"{package}.config", "SessionRuntimeConfig"),
        adapter=SymbolRef(f"{package}.adapter", "SessionAdapter"),
        fake_adapter=SymbolRef(f"{package}.fake", "FakeSessionAdapter"),
        renderer_factory=SymbolRef(f"{package}.renderer", "build_session_renderer"),
        dependency_probe=None,
        distribution="session-python",
        import_names=("session_python",),
        sdk_import_roots=("session_python",),
        native_namespace_reader=SymbolRef(f"{package}.events", "namespace"),
        versioned_namespace_reader=SymbolRef(f"{package}.events", "versioned"),
        attribution_projector=SymbolRef(f"{package}.events", "attribution"),
        # Routes address this adapter through dest_channel alone: a peer
        # Session ID or a configured room invitation URL. No structured
        # destination kinds are declared, so core rejects the session_id
        # and community dest_destination kinds on a session route at
        # config time; core's channel kind keeps its own addressing.
        destinations=(),
        native_setup_instructions=NativeSetupInstructions(
            title="Session bridge identity and allowlisted peers",
            summary=(
                "Create a dedicated bridge identity in the official Session "
                "app (never reuse a personal identity), exchange messages "
                "once with each allowlisted peer so both sides hold the "
                "conversation, and supply the identity's 13-word mnemonic "
                "through the bridge environment as "
                "MEDRE_ADAPTER__SESSION__MNEMONIC — replace SESSION with "
                "this adapter's instance token when the configured instance "
                "is named differently. The mnemonic is the "
                "account's total-identity secret: it is never stored in "
                "configuration, never logged, and never created by the "
                "adapter."
            ),
            steps=(
                NativeSetupStep(
                    "medre run --config matrix-session.yaml",
                    "Start the route after following the adapter setup guide and checking the configuration.",
                    "Verify the route with a text message from each side; "
                    "swarm storage proves transport hand-off only and never "
                    "recipient delivery or read evidence.",
                ),
            ),
        ),
        sample_config=SymbolRef(f"{package}.plugin", "sample_config"),
        stopped_state_declaration=SymbolRef(
            f"{package}.stopped_declaration", "declaration"
        ),
        support_endpoint_fields=(
            "display_name",
            "peers",
            "rooms",
        ),
        support_secret_fields=("mnemonic", "proxy"),
    )
