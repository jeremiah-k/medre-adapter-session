"""Configuration model and addressing validation (SDK-free)."""

import dataclasses

import pytest
from conftest import PEER, PEER_OTHER, PEER_UPPER, make_config
from medre.config.routes import RouteDestinationConfig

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

    def test_destination_spec_validator_accepts_a_session_id_hash(self):
        from medre.adapters.session.config import destination_validator

        assert (
            destination_validator(
                RouteDestinationConfig(kind="session_id", destination_hash=PEER)
            )
            is None
        )

    def test_destination_spec_validator_rejects_foreign_kinds_and_names(self):
        from medre.adapters.session.config import destination_validator

        with pytest.raises(ValueError):
            destination_validator(RouteDestinationConfig(kind="channel"))
        with pytest.raises(ValueError):
            destination_validator(
                RouteDestinationConfig(
                    kind="session_id",
                    destination_name=PEER,
                )
            )
        with pytest.raises(ValueError):
            destination_validator(
                RouteDestinationConfig(kind="session_id", destination_hash="nope")
            )


class TestConfigShape:
    def test_valid_config_validates_and_returns_itself(self):
        config = make_config().validate()
        assert config.adapter_id == "session-test"
        assert config.peers == (PEER,)
        assert config.namespaces == (0, 2, 3, 4, 5)
        assert config.poll_interval_seconds == 5.0
        assert config.poll_timeout_seconds == 30.0
        assert config.max_text_bytes == MAX_TEXT_BYTES_DEFAULT

    def test_peers_are_required(self):
        with pytest.raises(ValueError, match="at least one"):
            make_config(peers=()).validate()

    def test_every_peer_must_be_a_session_id(self):
        with pytest.raises(ValueError):
            make_config(peers=("not-a-session-id",)).validate()

    def test_duplicate_peers_are_rejected_regardless_of_case(self):
        with pytest.raises(ValueError, match="twice"):
            make_config(peers=(PEER, PEER)).validate()
        with pytest.raises(ValueError, match="twice"):
            make_config(peers=(PEER, PEER_UPPER)).validate()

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

    def test_validate_credentials_refuses_to_start_without_a_mnemonic(self):
        with pytest.raises(RuntimeError, match="mnemonic"):
            make_config(mnemonic="").validate_credentials()

    def test_validate_credentials_passes_with_a_mnemonic(self):
        make_config().validate_credentials()


class TestAllowlist:
    def test_is_allowed_compares_case_insensitively(self):
        config = make_config().validate()
        assert config.is_allowed(PEER)
        assert config.is_allowed(PEER_UPPER)
        assert not config.is_allowed(PEER_OTHER)
