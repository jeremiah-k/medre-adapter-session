"""SDK-pin discipline and the offline swarm contract (``sdk`` lane only).

These tests import the pinned ``session-python==1.0.5`` distribution and
drive the REAL client against the in-process fake swarm. The lane is
network-free by construction: seed fetch, swarm lookup, store and retrieve
are all monkeypatched, no socket is ever opened, no account is created,
and both identities are locally derived from fixed test seeds that are
never used anywhere else. This file's module imports stay SDK-free; only
the tests import the SDK.
"""

import pytest

pytestmark = pytest.mark.sdk

BRIDGE_SEED_HEX = "11" * 16
PEER_SEED_HEX = "22" * 16


def bridge_mnemonic() -> str:
    from session_python.mnemonic import encode as encode_mnemonic

    return encode_mnemonic(BRIDGE_SEED_HEX)


def peer_mnemonic() -> str:
    from session_python.mnemonic import encode as encode_mnemonic

    return encode_mnemonic(PEER_SEED_HEX)


def make_client(mnemonic: str):
    from medre.adapters.session.client import RealSessionClient
    from medre.adapters.session.config import SessionConfig

    client = RealSessionClient(
        SessionConfig(
            adapter_id="sdk",
            mnemonic=mnemonic,
            display_name="MEDRE",
            peers=("05" + "bb" * 32,),
        )
    )
    client.open()
    return client


class TestPins:
    def test_declared_sdk_pins_name_session_python(self):
        pytest.importorskip("packaging")
        from medre.testing.sdk_contract import declared_sdk_pins

        pins = declared_sdk_pins("medre-adapter-session")
        assert set(pins) == {"session-python", "protobuf", "pynacl", "requests"}, pins
        assert pins["session-python"].version == "1.0.5"
        assert pins["session-python"].specifier == ""

    def test_installed_sdk_satisfies_the_declared_pins(self):
        pytest.importorskip("packaging")
        from medre.testing.sdk_contract import assert_installed_sdk_pins

        assert_installed_sdk_pins(
            "medre-adapter-session",
            ["session-python", "protobuf", "pynacl", "requests"],
        )


class TestOfflineSwarmContract:
    @pytest.fixture
    def swarm(self, monkeypatch):
        from session_helpers.fake_swarm import FakeSwarm

        unit = FakeSwarm()
        unit.install(monkeypatch)
        return unit

    @pytest.fixture
    def bridge(self, swarm):
        client = make_client(bridge_mnemonic())
        yield client
        client.close()

    @pytest.fixture
    def peer(self, swarm):
        client = make_client(peer_mnemonic())
        yield client
        client.close()

    async def test_open_derives_the_identity_offline(self, bridge):
        # 66 characters, 05 prefix, hex: derived from the seed without any
        # network involvement.
        own = bridge.own_session_id()
        assert len(own) == 66 and own.startswith("05")
        int(own[2:], 16)

    async def test_send_stores_recipient_and_sync_copies_and_maps_the_receipt(
        self, swarm, bridge, peer
    ):
        receipt = bridge.send(peer.own_session_id(), "offline hello", 30.0)
        assert receipt.message_hash
        assert receipt.sync_message_hash != receipt.message_hash
        assert receipt.timestamp_ms > 0
        stores = [params for name, params, _ in swarm.requests if name == "store"]
        assert {params["pubkey"] for params in stores} == {
            peer.own_session_id(),
            bridge.own_session_id(),
        }

    async def test_recipient_receipt_survives_failed_sync_copy(
        self, swarm, bridge, peer, monkeypatch
    ):
        store = swarm._store

        def reject_sync(params):
            if params["pubkey"] == bridge.own_session_id():
                raise RuntimeError("sync store unavailable")
            return store(params)

        monkeypatch.setattr(swarm, "_store", reject_sync)
        receipt = bridge.send(peer.own_session_id(), "recipient accepted", 30.0)
        assert receipt.sync_message_hash is None
        assert [entry["hash"] for entry in swarm.stored] == [receipt.message_hash]
        assert peer.poll(0, "", 30.0).messages[0].body == "recipient accepted"

    async def test_unacknowledged_recipient_store_is_ambiguous(
        self, swarm, bridge, peer, monkeypatch
    ):
        from medre.adapters.session.protocols import SessionClientAmbiguousSend

        store = swarm._store

        def accept_and_drop_reply(params):
            store(params)
            raise RuntimeError("response lost")

        monkeypatch.setattr(swarm, "_store", accept_and_drop_reply)
        with pytest.raises(SessionClientAmbiguousSend):
            bridge.send(peer.own_session_id(), "reply lost", 30.0)
        assert peer.poll(0, "", 30.0).messages[0].body == "reply lost"

    async def test_non_success_store_response_retires_the_failed_node(
        self, swarm, bridge, peer, monkeypatch
    ):
        from medre.adapters.session.protocols import SessionClientAmbiguousSend

        attempts = 0

        def refuse(params):
            nonlocal attempts
            attempts += 1
            if attempts > 1:
                raise AssertionError("SDK retried the only node in the swarm")
            return {"code": 503, "body": {}}

        monkeypatch.setattr(swarm, "_store", refuse)
        with pytest.raises(SessionClientAmbiguousSend):
            bridge.send(peer.own_session_id(), "store refused", 30.0)
        assert attempts == 1

    async def test_poll_decrypts_a_real_peer_message(self, swarm, bridge, peer):
        peer.send(bridge.own_session_id(), "hello from the peer", 30.0)
        batch = bridge.poll(0, "", 30.0)
        assert len(batch.messages) == 1
        inbound = batch.messages[0]
        assert inbound.body == "hello from the peer"
        assert inbound.sender == peer.own_session_id()
        assert inbound.namespace == 0
        assert inbound.sync_target is None
        assert batch.last_hash == inbound.hash

    async def test_poll_reports_sync_copies_so_the_adapter_can_drop_them(
        self, swarm, bridge, peer
    ):
        bridge.send(peer.own_session_id(), "my own send", 30.0)
        batch = bridge.poll(0, "", 30.0)
        # The recipient copy went to the peer's swarm; the bridge's own
        # inbox holds the sync copy of its own send.
        assert len(batch.messages) == 1
        (sync_copy,) = batch.messages
        assert sync_copy.sync_target == peer.own_session_id()
        assert sync_copy.sender == bridge.own_session_id()
        assert batch.last_hash == sync_copy.hash

    async def test_poll_maps_non_text_traffic_as_observed_but_not_text(
        self, swarm, bridge, peer
    ):
        # A peer's typing indicator is deposited through the raw SDK; the
        # adapter's client exposes no typing surface of its own. The record
        # stays a settled observation: its hash is reported as the batch
        # head so an adapter-owned cursor advances past it instead of
        # re-retrieving the same window forever.
        peer.raw_session().show_typing_indicator(bridge.own_session_id())
        batch = bridge.poll(0, "", 30.0)
        assert batch.messages == ()
        assert batch.non_text_count == 1
        assert batch.unresolved_count == 0
        assert isinstance(batch.last_hash, str) and batch.last_hash
        resumed = bridge.poll(0, batch.last_hash, 30.0)
        assert resumed.messages == ()
        assert resumed.non_text_count == 0
        retrieves = [params for name, params, _ in swarm.requests if name == "retrieve"]
        assert retrieves[-1]["lastHash"] == batch.last_hash

    async def test_poll_stops_at_the_first_unresolved_record(self, swarm, bridge, peer):
        """A record the SDK cannot parse bounds the settled prefix.

        A window headed by an unparseable record settles nothing: the
        client reports the gap and no cursor hash, so the window
        re-retrieves instead of skipping the record, even when parseable
        content follows it.
        """
        swarm.deposit_garbage(bridge.own_session_id(), 0, "bad-head")
        peer.send(bridge.own_session_id(), "behind the gap", 30.0)
        blocked = bridge.poll(0, "", 30.0)
        assert blocked.messages == ()
        assert blocked.last_hash is None
        assert blocked.unresolved_count == 1
        # The unchanged cursor re-retrieves the same window; the parseable
        # record behind the gap is never silently skipped.
        again = bridge.poll(0, "", 30.0)
        assert again.unresolved_count == 1
        assert again.last_hash is None

    async def test_poll_settles_the_prefix_before_a_tail_gap(self, swarm, bridge, peer):
        """Parsed records before a gap still settle up to their own hash."""
        peer.send(bridge.own_session_id(), "good one", 30.0)
        peer.send(bridge.own_session_id(), "good two", 30.0)
        swarm.deposit_garbage(bridge.own_session_id(), 0, "bad-tail")
        prefix = bridge.poll(0, "", 30.0)
        assert [msg.body for msg in prefix.messages] == ["good one", "good two"]
        assert prefix.unresolved_count == 1
        assert prefix.last_hash == prefix.messages[-1].hash
        # The cursor never advanced past the gap: resuming from the prefix
        # head re-retrieves the unresolved record and settles nothing new.
        resumed = bridge.poll(0, prefix.last_hash, 30.0)
        assert resumed.messages == ()
        assert resumed.unresolved_count == 1

    async def test_cursor_is_passed_to_the_swarm_and_replays_from_an_earlier_hash(
        self, swarm, bridge, peer
    ):
        peer.send(bridge.own_session_id(), "one", 30.0)
        peer.send(bridge.own_session_id(), "two", 30.0)
        first = bridge.poll(0, "", 30.0)
        assert [msg.body for msg in first.messages] == ["one", "two"]
        assert first.last_hash is not None
        second = bridge.poll(0, first.last_hash, 30.0)
        # Resuming from the adapter-owned cursor yields only the tail.
        assert second.messages == ()
        retrieves = [params for name, params, _ in swarm.requests if name == "retrieve"]
        assert retrieves[-1]["lastHash"] == first.last_hash
        # An earlier adapter-owned cursor replays the window: the supplied
        # hash reaches the swarm, not any internally retained state.
        earlier = bridge.poll(0, first.messages[0].hash, 30.0)
        assert [msg.body for msg in earlier.messages] == ["two"]
        retrieves = [params for name, params, _ in swarm.requests if name == "retrieve"]
        assert retrieves[-1]["lastHash"] == first.messages[0].hash

    async def test_rejected_retrieval_refreshes_the_cached_swarm(
        self, swarm, bridge, peer, monkeypatch
    ):
        from medre.adapters.session.protocols import SessionClientError

        peer.send(bridge.own_session_id(), "queued text", 30.0)
        retrieve = swarm._retrieve

        def reject(params):
            return {"code": 503, "body": {}}

        monkeypatch.setattr(swarm, "_retrieve", reject)
        with pytest.raises(SessionClientError):
            bridge.poll(0, "", 30.0)

        monkeypatch.setattr(swarm, "_retrieve", retrieve)
        batch = bridge.poll(0, "", 30.0)
        assert [message.body for message in batch.messages] == ["queued text"]
        lookups = [
            p
            for name, p, _ in swarm.requests
            if name == "get_swarm" and p["pubkey"] == bridge.own_session_id()
        ]
        # Peer send, bridge's first lookup, bridge's refresh after failure.
        assert len(lookups) == 3

    async def test_malformed_swarm_node_refreshes_selection(self, bridge):
        from medre.adapters.session.protocols import SessionClientError

        session = bridge.raw_session()
        session.our_swarm = {"ip": "10.0.0.2", "port": "invalid"}
        session.swarms_cache[session.session_id] = [session.our_swarm]
        with pytest.raises(SessionClientError):
            bridge.poll(0, "", 0.25)
        assert bridge.poll(0, "", 0.25).messages == ()

    async def test_cold_seed_and_swarm_requests_honor_subsecond_budget(
        self, swarm, bridge, monkeypatch
    ):
        from session_python.network import SessionNetwork

        timeouts = []

        def request(network, method, url, json_data, headers=None, timeout=10):
            timeouts.append(timeout)
            return {}

        monkeypatch.setattr(SessionNetwork, "request", request)

        def seeds(network):
            network.request("POST", "http://example.invalid", {}, timeout=8)
            return [{"public_ip": "10.0.0.1", "storage_port": 443}]

        monkeypatch.setattr(SessionNetwork, "get_snodes_from_seeds", seeds)
        bridge.poll(0, "", 0.25)
        assert timeouts == [0.25]
        assert [t for name, _, t in swarm.requests if name == "retrieve"] == [0.25]

    async def test_budget_bounds_each_swarm_request(self, swarm, bridge, peer):
        peer.send(bridge.own_session_id(), "bounded", 30.0)
        bridge.poll(0, "", 7.0)
        retrieves = [t for name, _, t in swarm.requests if name == "retrieve"]
        # The poll's retrieve batch carries exactly the caller's budget;
        # explicit SDK store timeouts are lowered to the budget as well.
        assert retrieves == [7]
        stores = [t for name, _, t in swarm.requests if name == "store"]
        assert stores and all(t <= 7 for t in stores)

    async def test_send_budget_narrows_the_sdk_store_timeouts(
        self, swarm, bridge, peer
    ):
        # The SDK store path hardcodes a five-second timeout; a send under
        # five seconds proves the budget actually narrows it, which the
        # wider poll budget alone could pass accidentally.
        peer.send(bridge.own_session_id(), "setup", 30.0)
        before = len(swarm.requests)
        bridge.send(peer.own_session_id(), "narrowed", 2.0)
        stores = [t for name, _, t in swarm.requests[before:] if name == "store"]
        assert stores and all(t == 2 for t in stores)

    async def test_client_errors_are_typed_and_secret_free(self, swarm, bridge):
        from medre.adapters.session.protocols import SessionClientPermanentError

        with pytest.raises(SessionClientPermanentError) as exc_info:
            bridge.send("not-a-session-id", "x", 30.0)
        # The raised error's own text never carries the account seed.
        assert bridge_mnemonic() not in str(exc_info.value)
