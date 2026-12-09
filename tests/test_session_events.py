"""Canonical event identity and mapping (SDK-free)."""

from datetime import UTC, datetime

from conftest import NOW, PEER
from medre.core.events.kinds import EventKind
from session_helpers.fake_client import OWN_ID, message

from medre.adapters.session.events import (
    attribution,
    message_event,
    namespace,
    versioned,
)


def event_for(hash_: str = "swarm-hash-1", **overrides):
    base = {
        "adapter_id": "session-test",
        "peer": PEER,
        "msg": message(hash_, body="hello there", sender=OWN_ID),
        "timestamp": NOW,
    }
    base.update(overrides)
    return message_event(**base)


class TestIdentity:
    def test_event_identity_is_stable_for_one_swarm_hash(self):
        first = event_for()
        second = event_for()
        assert first.event_id == second.event_id
        assert first.event_id == f"session:session-test:{PEER}:swarm-hash-1"

    def test_different_peers_or_hashes_produce_different_identities(self):
        other_peer_event = event_for(peer="05" + "bb" * 32)
        other_hash_event = event_for("swarm-hash-2")
        assert other_peer_event.event_id != event_for().event_id
        assert other_hash_event.event_id != event_for().event_id

    def test_case_only_spelling_edits_keep_one_identity(self):
        # The durable identity and channel fields fold the peer to the
        # lowercase Session ID key, so re-spelling an allowlisted peer in
        # a different case cannot fork replay identity.
        upper = event_for(peer=PEER.upper())
        lower = event_for(peer=PEER.lower())
        assert upper.event_id == lower.event_id
        assert upper.source_channel_id == lower.source_channel_id
        assert upper.source_native_ref.native_channel_id == (
            lower.source_native_ref.native_channel_id
        )


class TestMapping:
    def test_fields_map_from_the_native_message(self):
        event = event_for()
        assert event.event_kind == EventKind.MESSAGE_TEXT
        assert event.schema_version == 1
        assert event.source_adapter == "session-test"
        assert event.source_transport_id == OWN_ID
        assert event.source_channel_id == PEER
        assert event.payload == {"text": "hello there"}
        assert event.timestamp == NOW

    def test_millisecond_timestamps_convert_exactly(self):
        stamp = message("h", timestamp_ms=1765150000123)
        event = message_event("session-test", peer=PEER, msg=stamp, timestamp=None)
        assert event.timestamp == datetime.fromtimestamp(1765150000.123, tz=UTC)
        assert event.timestamp.microsecond == 123000

    def test_native_metadata_carries_the_transport_facts(self):
        event = event_for()
        native = event.metadata.native.data["session"]
        assert native == {
            "schema_version": 1,
            "hash": "swarm-hash-1",
            "namespace": 0,
            "timestamp_ms": 1765150000000,
            "sender": OWN_ID,
            "sync_target": None,
        }
        assert event.source_native_ref is not None
        assert event.source_native_ref.native_message_id == "swarm-hash-1"
        assert event.source_native_ref.native_channel_id == PEER


class TestNamespaceReaders:
    def test_namespace_reader_wraps_current_data(self):
        wrapped = namespace({"session": {"schema_version": 1, "hash": "h"}})
        assert wrapped["hash"] == "h"
        assert namespace({"session": {"schema_version": 2}}) == {}

    def test_versioned_reader_returns_the_session_namespace(self):
        versioned_data = versioned({"session": {"schema_version": 1, "hash": "h"}})
        assert versioned_data["hash"] == "h"
        assert versioned({"irc": {"schema_version": 1}}) == {}

    def test_attribution_projects_the_sender(self):
        projected = attribution(
            {"session": {"schema_version": 1, "sender": OWN_ID, "hash": "h"}}
        )
        assert projected == {"source_sender_id": OWN_ID, "source_sender_label": None}

    def test_attribution_of_foreign_data_projects_nothing(self):
        projected = attribution({"irc": {"author_id": "river"}})
        assert projected == {"source_sender_id": None, "source_sender_label": None}
