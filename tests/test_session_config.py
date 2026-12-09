"""Configuration model and addressing validation (SDK-free)."""

import dataclasses

import pytest
from conftest import PEER, PEER_OTHER, PEER_UPPER, TEST_MNEMONIC, make_config
from session_helpers.fake_client import ROOM_URL

from medre.adapters.session.config import (
    MAX_TEXT_BYTES_DEFAULT,
    TEXT_BYTES_LIMIT,
    SessionConfig,
    parse_session_id,
)


class TestAddressValidation:
    def test_accepts_a_well_formed_session_id(self):
        assert parse_session_id(PEER) == PEER

    def test_rejects_non_strings_and_wrong_shapes(self):
        for bad in (
            None,
            42,
            "",
            "05",
            "05zz" + "aa" * 30,
            "0500" + "aa" * 30,
            "ab" * 33,
            PEER + "aa",
        ):
            with pytest.raises(ValueError):
                parse_session_id(bad)


class TestDestinationAddressing:
    """Routes address the session adapter through dest_channel alone.

    The adapter declares no structured destination kinds, so the
    ``session_id`` and ``community`` destination kinds — the
    destination-hash addressing some earlier examples showed — are
    refused while the configuration loads, never at delivery time.
    """

    @staticmethod
    def _route_data(kind: str, destination_hash: str) -> dict:
        return {
            "runtime": {"name": "probe"},
            "adapters": {"session": {"session_bridge": {"peers": [PEER]}}},
            "routes": {
                "session_peer": {
                    "source_adapters": ["matrix_bridge"],
                    "dest_adapters": ["session_bridge"],
                    "source_room": "!room:example.org",
                    "directionality": "bidirectional",
                    "policy": {"allowed_event_types": ["message.text"]},
                    "dest_destination": {
                        "kind": kind,
                        "destination_hash": destination_hash,
                    },
                }
            },
        }

    def _refused_at_load(self, tmp_path, kind: str, destination_hash: str) -> None:
        from medre.config.errors import ConfigValidationError
        from medre.config.loader import parse_runtime_config
        from medre.config.paths import MedrePaths

        paths = MedrePaths(
            config_dir=tmp_path,
            config_file=tmp_path / "medre.yaml",
            state_dir=tmp_path / "state",
            data_dir=tmp_path / "data",
            cache_dir=tmp_path / "cache",
            log_dir=tmp_path / "log",
            database_path=tmp_path / "state" / "medre.db",
        )
        with pytest.raises(ConfigValidationError) as exc_info:
            parse_runtime_config(self._route_data(kind, destination_hash), paths)
        assert "not a known destination kind" in str(exc_info.value)

    def test_a_session_id_destination_kind_is_rejected_at_config_time(self, tmp_path):
        self._refused_at_load(tmp_path, "session_id", PEER)

    def test_a_community_destination_kind_is_rejected_at_config_time(self, tmp_path):
        self._refused_at_load(tmp_path, "community", ROOM_URL)


class TestConfigShape:
    def test_valid_config_validates_and_returns_itself(self):
        config = make_config().validate()
        assert config.adapter_id == "session-test"
        assert config.peers == (PEER,)
        assert config.namespaces == (0, 2, 3, 4, 5)
        assert config.poll_interval_seconds == 5.0
        assert config.poll_timeout_seconds == 30.0
        assert config.max_text_bytes == MAX_TEXT_BYTES_DEFAULT

    def test_peers_or_rooms_are_required(self):
        with pytest.raises(ValueError, match="at least one"):
            make_config(peers=()).validate()
        # A rooms-only configuration is a valid shape: the account can
        # serve Communities without any one-to-one peer.
        assert make_config(peers=(), rooms=(ROOM_URL,)).validate().rooms == (ROOM_URL,)

    def test_every_peer_must_be_a_session_id(self):
        with pytest.raises(ValueError):
            make_config(peers=("not-a-session-id",)).validate()

    def test_duplicate_peers_are_rejected_regardless_of_case(self):
        with pytest.raises(ValueError, match="twice"):
            make_config(peers=(PEER, PEER)).validate()
        with pytest.raises(ValueError, match="twice"):
            make_config(peers=(PEER, PEER_UPPER)).validate()

    def test_rooms_accept_invitation_urls_with_explicit_keys(self):
        config = make_config(peers=(), rooms=(ROOM_URL,)).validate()
        assert config.rooms == (ROOM_URL,)
        assert config.is_room(ROOM_URL) is True
        assert config.is_room("http://127.0.0.1/other?public_key=" + "ee" * 32) is False

    def test_rooms_reject_urls_without_keys_or_bad_shapes(self):
        for bad in (
            "https://example.org/room",
            "http://example.org/room?public_key=" + "ee" * 32,
            "http://127.0.0.1/room",
            "not-a-url",
            42,
            None,
        ):
            with pytest.raises(ValueError):
                make_config(peers=(), rooms=(bad,)).validate()

    def test_duplicate_rooms_are_rejected(self):
        other_spelling = "HTTP://127.0.0.1/interop?public_key=" + "EE" * 32
        with pytest.raises(ValueError, match="twice|one room"):
            make_config(peers=(), rooms=(ROOM_URL, other_spelling)).validate()

    def test_numeric_knobs_are_range_checked(self):
        for name in (
            "connect_timeout_seconds",
            "poll_interval_seconds",
            "poll_max_delay_seconds",
            "poll_timeout_seconds",
            "send_timeout_seconds",
        ):
            with pytest.raises(ValueError):
                make_config(**{name: 0}).validate()
            with pytest.raises(ValueError):
                make_config(**{name: -1.0}).validate()
            # An integer too large for a float bounds no wait: it is
            # rejected as the field's own ValueError, not an overflow.
            with pytest.raises(ValueError):
                make_config(**{name: 10**400}).validate()
        with pytest.raises(ValueError):
            make_config(
                poll_max_delay_seconds=1.0, poll_interval_seconds=2.0
            ).validate()

    def test_max_text_bytes_is_range_checked(self):
        with pytest.raises(ValueError):
            make_config(max_text_bytes=49).validate()
        with pytest.raises(ValueError):
            make_config(max_text_bytes=TEXT_BYTES_LIMIT + 1).validate()

    def test_namespaces_are_positive_distinct_integers(self):
        with pytest.raises(ValueError):
            make_config(namespaces=()).validate()
        with pytest.raises(ValueError):
            make_config(namespaces=(0, 0)).validate()
        with pytest.raises(ValueError):
            make_config(namespaces=(-1,)).validate()

    def test_proxy_accepts_only_supported_schemes(self):
        assert make_config(proxy="").validate().proxy == ""
        for scheme in ("socks5://host:1080", "socks5h://host:1080", "http://host:8080"):
            assert make_config(proxy=scheme).validate().proxy == scheme
        for bad in ("ftp://host", "https://host", "host:1080", "socks4://host"):
            with pytest.raises(ValueError):
                make_config(proxy=bad).validate()

    def test_proxy_requires_a_host(self):
        # A supported scheme without a host names no proxy at all.
        for bad in ("http:///proxy", "socks5://", "http://"):
            with pytest.raises(ValueError, match="host"):
                make_config(proxy=bad).validate()

    def test_proxy_rejects_an_unusable_port(self):
        for bad in (
            "socks5://proxyhost:70000",
            "http://proxyhost:notaport",
            "socks5h://proxyhost:-1",
        ):
            with pytest.raises(ValueError, match="unusable port") as exc_info:
                make_config(proxy=bad).validate()
            # The URL itself may carry credentials and never enters the error.
            assert "proxyhost" not in str(exc_info.value)

    def test_proxy_accepts_an_explicit_valid_port(self):
        assert make_config(proxy="socks5://proxyhost:1080").validate().proxy == (
            "socks5://proxyhost:1080"
        )
        assert make_config(proxy="http://proxyhost").validate().proxy == (
            "http://proxyhost"
        )

    def test_from_dict_builds_a_validated_config(self):
        config = SessionConfig.from_dict(
            {
                "adapter_id": "session-test",
                "peers": [PEER],
                "display_name": "MEDRE",
            }
        )
        assert isinstance(config, SessionConfig)
        assert config.adapter_id == "session-test"
        assert config.peers == (PEER,)
        assert config.display_name == "MEDRE"

    def test_config_is_frozen(self):
        config = make_config()
        with pytest.raises(dataclasses.FrozenInstanceError):
            config.peers = (PEER_OTHER,)  # type: ignore[misc]


class TestSecretHandling:
    def test_mnemonic_is_hidden_from_repr(self):
        rendered = repr(make_config())
        assert "mnemonic" not in rendered
        assert "fuzzy" not in rendered

    def test_mnemonic_is_hidden_from_diag_and_startup_facts(self):
        config = make_config().validate()
        facts = config.startup_info()
        rendered = str(facts)
        assert "fuzzy" not in rendered
        assert PEER in rendered

    def test_proxy_startup_fact_carries_no_userinfo(self):
        config = make_config(
            proxy="http://alice:s3cret@proxy.example.org:8080"
        ).validate()
        rows = config.startup_info()["rows"][0]
        proxy_row = next(row for row in rows if row["name"] == "proxy")
        assert "s3cret" not in proxy_row["value"]
        assert "alice" not in proxy_row["value"]
        assert "proxy.example.org:8080" in proxy_row["value"]
        assert proxy_row["value"].startswith("http://")
        # The full URL stays on the config for the client.
        assert config.proxy == "http://alice:s3cret@proxy.example.org:8080"

    def test_validate_credentials_refuses_to_start_without_a_mnemonic(self):
        with pytest.raises(RuntimeError, match="mnemonic"):
            make_config(mnemonic="").validate_credentials()

    def test_validate_credentials_passes_with_a_mnemonic(self):
        make_config().validate_credentials()

    def test_validate_credentials_names_the_instance_override(self):
        unit = make_config(adapter_id="session_bridge", mnemonic="")
        with pytest.raises(
            RuntimeError, match="MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC"
        ):
            unit.validate_credentials()


class TestSeedBoundary:
    """The seed reaches the adapter only through the environment override."""

    def test_wrapper_rejects_a_mnemonic_configuration_key(self):
        from medre.adapters.session.config import SessionRuntimeConfig

        with pytest.raises(
            Exception, match="MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC"
        ) as exc_info:
            SessionRuntimeConfig.from_dict(
                "session_bridge", {"peers": [PEER], "mnemonic": TEST_MNEMONIC}
            )
        assert "configuration" in str(exc_info.value)

    def test_wrapper_loads_config_without_a_seed(self):
        from medre.adapters.session.config import SessionRuntimeConfig

        wrapper = SessionRuntimeConfig.from_dict(
            "session_bridge", {"peers": [PEER], "display_name": "MEDRE"}
        )
        assert wrapper.adapter_id == "session_bridge"
        assert wrapper.enabled is True
        assert wrapper.adapter_kind == "real"
        # The declared wrapper type is what loads: core consumers type the
        # value as the generic wrapper, and this subclass satisfies them.
        assert type(wrapper) is SessionRuntimeConfig
        assert isinstance(wrapper.config, SessionConfig)
        assert wrapper.config.peers == (PEER,)
        assert wrapper.config.mnemonic == ""

    def test_wrapper_construction_matches_the_env_override_shape(self):
        # Core's environment override machinery rebuilds the wrapper with
        # the generic wrapper's four fields; the seed-free wrapper must
        # accept exactly that construction.
        from medre.adapters.session.config import SessionRuntimeConfig

        rebuilt = SessionRuntimeConfig(
            adapter_id="session_bridge",
            enabled=True,
            adapter_kind="real",
            config=make_config(),
        )
        assert rebuilt.adapter_id == "session_bridge"
        assert rebuilt.config is not None

    def test_spec_routes_yaml_through_the_seed_free_wrapper(self):
        from medre.adapters.session.config import SessionRuntimeConfig
        from medre.adapters.session.plugin import adapter_spec

        spec = adapter_spec()
        assert spec.runtime_config is not None
        assert spec.runtime_config.load() is SessionRuntimeConfig

    def test_deployment_loader_refuses_a_yaml_seed(self, tmp_path):
        from medre.config.loader import parse_runtime_config
        from medre.config.paths import MedrePaths

        paths = MedrePaths(
            config_dir=tmp_path,
            config_file=tmp_path / "medre.yaml",
            state_dir=tmp_path / "state",
            data_dir=tmp_path / "data",
            cache_dir=tmp_path / "cache",
            log_dir=tmp_path / "log",
            database_path=tmp_path / "state" / "medre.db",
        )
        data = {
            "runtime": {"name": "probe"},
            "adapters": {
                "session": {"session_bridge": {"peers": [PEER], "mnemonic": "words"}}
            },
        }
        with pytest.raises(Exception, match="MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC"):
            parse_runtime_config(data, paths)
        # The same deployment loads cleanly once the key is gone; the seed
        # then arrives only through the environment override machinery.
        data["adapters"]["session"]["session_bridge"].pop("mnemonic")
        config = parse_runtime_config(data, paths)
        adapter = dict(config.adapters.groups())["session"]["session_bridge"]
        assert isinstance(adapter.config, SessionConfig)
        assert adapter.config.mnemonic == ""

    def test_environment_override_still_supplies_the_seed(self, tmp_path, monkeypatch):
        from medre.config.env import apply_env_overrides
        from medre.config.loader import parse_runtime_config
        from medre.config.paths import MedrePaths

        paths = MedrePaths(
            config_dir=tmp_path,
            config_file=tmp_path / "medre.yaml",
            state_dir=tmp_path / "state",
            data_dir=tmp_path / "data",
            cache_dir=tmp_path / "cache",
            log_dir=tmp_path / "log",
            database_path=tmp_path / "state" / "medre.db",
        )
        monkeypatch.setenv("MEDRE_ADAPTER__SESSION_BRIDGE__MNEMONIC", "env words")
        config = parse_runtime_config(
            {
                "runtime": {"name": "probe"},
                "adapters": {"session": {"session-bridge": {"peers": [PEER]}}},
            },
            paths,
        )
        config = apply_env_overrides(config, paths)
        adapter = dict(config.adapters.groups())["session"]["session-bridge"]
        assert adapter.config.mnemonic == "env words"

    def test_from_dict_rejects_a_seed_too(self):
        with pytest.raises(Exception, match="MEDRE_ADAPTER__SESSION__MNEMONIC"):
            SessionConfig.from_dict({"peers": [PEER], "mnemonic": TEST_MNEMONIC})


class TestAllowlist:
    def test_is_allowed_compares_case_insensitively(self):
        config = make_config().validate()
        assert config.is_allowed(PEER)
        assert config.is_allowed(PEER_UPPER)
        assert not config.is_allowed(PEER_OTHER)


def test_authenticated_proxy_is_not_present_in_config_repr():
    config = make_config(proxy="http://alice:proxy-secret@proxy.example.invalid:8080")
    assert "proxy-secret" not in repr(config)
    assert "alice:" not in repr(config)
