"""Adapter lifecycle, durable admission, cursors, checkpoints, delivery.

Drives the REAL SessionTransport bound to the scripted fake client through
the production construction path, with in-memory durable seams standing in
for core's admission and checkpoint stores.
"""

import asyncio
import logging

import pytest
from conftest import NOW, PEER, PEER_OTHER, PEER_UPPER, TEST_MNEMONIC, make_config
from medre.core.contracts import (
    AdapterContext,
    DuplicateEventError,
)
from medre.core.contracts.adapter import (
    AdapterHandoffResult,
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.contracts.delivery import (
    DeferredHandoffCompleted,
    DeferredHandoffFailed,
)
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.ingress import AdmissionResult
from medre.core.rendering.renderer import RenderingResult
from medre.core.supervision.diagnostic_contract import COMMON_DIAGNOSTIC_KEYS
from session_helpers.async_utils import wait_until
from session_helpers.fake_client import (
    OWN_ID,
    ROOM_URL,
    FakeSessionClient,
    message,
    receipt,
)

from medre.adapters.session.adapter import SessionAdapter
from medre.adapters.session.config import SessionConfig
from medre.adapters.session.session import SessionTransport


class DurableSeams:
    """In-memory admission and checkpoint stores with fault injection."""

    def __init__(self):
        self.admitted: list[tuple[object, str]] = []
        self.checkpoints: dict[str, tuple[str, str]] = {}
        self.fail_admission = False
        self.raise_duplicate: str | None = None
        self.force_duplicate_result: str | None = None
        self.feedback: list[object] = []

    async def admit(self, event, provenance, attachment=None):
        if self.fail_admission:
            raise RuntimeError("admission storage failed")
        if self.raise_duplicate is not None and event.event_id == self.raise_duplicate:
            raise DuplicateEventError(event.event_id)
        if self.force_duplicate_result is not None:
            return AdmissionResult(
                event_id=event.event_id,
                created=False,
                provenance=provenance,
                work_status="queued",
            )
        self.admitted.append((event, provenance))
        return AdmissionResult(
            event_id=event.event_id,
            created=True,
            provenance=provenance,
            work_status="queued",
        )

    async def load(self, stream: str):
        found = self.checkpoints.get(stream)
        if found is None:
            return None

        class _Checkpoint:
            pass

        checkpoint = _Checkpoint()
        checkpoint.adapter_id = "session-test"
        checkpoint.stream = stream
        checkpoint.cursor, checkpoint.metadata_json = found
        return checkpoint

    async def commit(self, stream: str, cursor: str, metadata_json: str) -> None:
        self.checkpoints[stream] = (cursor, metadata_json)

    async def report(self, feedback):
        self.feedback.append(feedback)
        return "committed"


def build_context(seams: DurableSeams) -> AdapterContext:
    return AdapterContext(
        "session-test",
        lambda event: asyncio.sleep(0),
        logging.getLogger("session-test"),
        lambda: NOW,
        asyncio.Event(),
        admit_inbound=seams.admit,
        load_checkpoint=seams.load,
        commit_checkpoint=seams.commit,
        report_delivery_feedback=seams.report,
    )


class Harness:
    """Adapter plus its bound fake client and transport."""

    def __init__(
        self,
        seams: DurableSeams | None = None,
        config: SessionConfig | None = None,
        transport_kwargs: dict | None = None,
        **config_overrides,
    ):
        self.client = FakeSessionClient()
        self.seams = seams or DurableSeams()
        self.config = config or make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            poll_timeout_seconds=1.5,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=2.0,
            **config_overrides,
        )
        self.transports: list[SessionTransport] = []
        transport_kwargs = transport_kwargs or {}

        def factory(
            config, on_batch, cursor_provider, community_sink, room_cursor_provider
        ):
            transport = SessionTransport(
                config,
                on_batch,
                client_factory=lambda: self.client,
                cursor_provider=cursor_provider,
                community_sink=community_sink,
                room_cursor_provider=room_cursor_provider,
                rng=__import__("random").Random(7),
                **transport_kwargs,
            )
            self.transports.append(transport)
            return transport

        self.adapter = SessionAdapter(self.config, transport_factory=factory)

    async def start(self):
        await self.adapter.start(build_context(self.seams))
        return self.adapter

    async def stop(self):
        await self.adapter.stop(timeout=5.0)

    async def wait_admitted(self, count: int):
        await wait_until(lambda: len(self.seams.admitted) >= count)

    def checkpoint(self, namespace: int):
        return self.seams.checkpoints.get(f"session:session-test:ns{namespace}")

    def room_checkpoint(self, url: str):
        from medre.adapters.session.config import community_room_key

        return self.seams.checkpoints.get(
            f"session:session-test:room:{community_room_key(url)}"
        )

    @property
    def room(self):
        return self.client.room_clients[ROOM_URL]


@pytest.fixture
async def harness():
    unit = Harness()
    yield unit
    if unit.adapter.ctx is not None:
        await unit.adapter.stop(timeout=5.0)


class TestLifecycle:
    async def test_stop_refuses_an_invalid_budget_before_touching_state(self):
        # A stop with an unusable budget raises before retiring anything,
        # even when no transport was ever built.
        unit = Harness()
        with pytest.raises(ValueError, match="nonnegative"):
            await unit.adapter.stop(timeout=-1.0)
        # The refused budget changed nothing: the adapter can still start.
        await unit.adapter.start(build_context(unit.seams))
        await unit.adapter.stop()
        assert unit.adapter.ctx is None

    async def test_start_requires_durable_admission_and_checkpoints(self):
        unit = Harness()
        context = build_context(unit.seams)
        context.admit_inbound = None
        with pytest.raises(RuntimeError, match="durable"):
            await unit.adapter.start(context)
        second = Harness()
        context = build_context(second.seams)
        context.load_checkpoint = None
        with pytest.raises(RuntimeError):
            await second.adapter.start(context)

    async def test_start_refuses_to_run_without_the_account_seed(self):
        unit = Harness(config=make_config(mnemonic="", peers=(PEER,)))
        with pytest.raises(RuntimeError, match="mnemonic"):
            await unit.adapter.start(build_context(unit.seams))

    async def test_first_use_loads_no_checkpoints_and_starts_the_transport(
        self, harness
    ):
        await harness.start()
        assert harness.client.opens == 1
        assert harness.adapter.ctx is not None
        assert harness.seams.checkpoints == {}
        info = await harness.adapter.health_check()
        assert info.platform == "session"
        assert info.adapter_id == "session-test"
        assert info.version
        assert info.capabilities.text is True
        assert info.capabilities.attachments is False
        assert info.capabilities.typing is False
        await harness.stop()
        assert harness.client.closed.is_set()

    async def test_double_start_is_refused(self, harness):
        await harness.start()
        with pytest.raises(RuntimeError):
            await harness.start()

    async def test_checkpoint_of_a_different_account_is_permanent(self, harness):
        harness.seams.checkpoints["session:session-test:ns0"] = (
            "some-hash",
            '{"account": "05' + "ff" * 32 + '"}',
        )
        with pytest.raises(AdapterPermanentError, match="account"):
            await harness.start()
        # The refused startup retired its transport cleanly.
        await wait_until(lambda: harness.client.closed.is_set())

    async def test_checkpoint_of_the_same_account_resumes(self, harness):
        harness.seams.checkpoints["session:session-test:ns0"] = (
            "already-admitted",
            f'{{"account": "{OWN_ID}"}}',
        )
        await harness.start()
        harness.client.script_poll(
            0, (message("fresh-1", body="fresh"),), last_hash="fresh-1"
        )
        await harness.wait_admitted(1)
        event, provenance = harness.seams.admitted[0]
        assert provenance == "live"
        assert event.event_id.endswith("fresh-1")
        await harness.stop()

    async def test_diagnostics_carry_no_credentials(self, harness):
        await harness.start()
        harness.client.script_poll(0, (message("h1"),), last_hash="h1")
        await harness.wait_admitted(1)
        rendered = str(harness.adapter.diagnostics())
        assert "fuzzy" not in rendered
        assert TEST_MNEMONIC not in rendered
        for key in COMMON_DIAGNOSTIC_KEYS:
            assert key in harness.adapter.diagnostics()
        await harness.stop()


class TestAdmissionAndCursors:
    async def test_first_batch_admits_as_recovered_and_commits_the_checkpoint(
        self, harness
    ):
        await harness.start()
        harness.client.script_poll(
            0,
            (
                message("sw-1", body="one"),
                message("sw-2", body="two"),
            ),
            last_hash="sw-2",
        )
        await harness.wait_admitted(2)
        assert all(
            provenance == "recovered" for _, provenance in harness.seams.admitted
        )
        assert harness.checkpoint(0) is not None
        cursor, metadata_json = harness.checkpoint(0)
        assert cursor == "sw-2"
        assert '"account"' in metadata_json
        harness.client.script_poll(
            0, (message("sw-3", body="live text"),), last_hash="sw-3"
        )
        await harness.wait_admitted(3)
        assert harness.seams.admitted[-1][1] == "live"
        await harness.stop()

    async def test_cursor_provider_follows_the_committed_checkpoint(self, harness):
        await harness.start()
        harness.client.script_poll(0, (message("sw-1"),), last_hash="sw-1")
        await harness.wait_admitted(1)
        await wait_until(
            lambda: any(call[1] == "sw-1" for call in harness.client.poll_calls),
            timeout=5.0,
        )
        await harness.stop()

    async def test_duplicate_events_are_counted_and_the_cursor_still_advances(
        self, harness
    ):
        await harness.start()
        harness.seams.raise_duplicate = f"session:session-test:{PEER}:dup-1"
        harness.client.script_poll(
            0, (message("dup-1"), message("dup-2")), last_hash="dup-2"
        )
        await harness.wait_admitted(1)
        await wait_until(lambda: harness.checkpoint(0) is not None)
        assert harness.checkpoint(0)[0] == "dup-2"
        assert harness.adapter.diagnostics()["duplicate_inbound"] == 1
        await harness.stop()

    async def test_duplicate_results_count_the_same_way(self, harness):
        await harness.start()
        harness.seams.force_duplicate_result = "all"
        harness.client.script_poll(0, (message("dup-9"),), last_hash="dup-9")
        await wait_until(
            lambda: harness.adapter.diagnostics()["duplicate_inbound"] >= 1
        )
        await wait_until(lambda: harness.checkpoint(0) is not None)
        await harness.stop()

    async def test_admission_failure_keeps_the_cursor_and_retries_the_batch(
        self, harness
    ):
        await harness.start()
        harness.seams.fail_admission = True
        harness.client.script_poll(0, (message("sw-3"),), last_hash="sw-3")
        await wait_until(
            lambda: harness.transports[0].diagnostics()["ingress_failures"] >= 1
        )
        assert harness.checkpoint(0) is None
        assert harness.seams.admitted == []
        # Healing the seam lets the redelivered batch admit exactly once:
        # the cursor never advanced, so the swarm re-delivers the window and
        # the fake models that with the same scripted batch again.
        harness.seams.fail_admission = False
        harness.client.script_poll(0, (message("sw-3"),), last_hash="sw-3")
        await harness.wait_admitted(1)
        await wait_until(lambda: harness.checkpoint(0) is not None)
        assert len(harness.seams.admitted) == 1
        await harness.stop()

    async def test_partial_batch_failure_retries_only_the_tail(self):
        # Admission commits the first message and fails on the second: the
        # cursor stays put, the swarm re-delivers the batch, the admitted
        # message dedupes, the tail admits, and the checkpoint lands on the
        # batch head only after the whole batch settles.
        unit = Harness()
        original_admit = unit.seams.admit
        attempted: list[str] = []

        async def failing_admit(event, provenance, attachment=None):
            attempted.append(event.event_id)
            if event.event_id.endswith(":part-2") and len(attempted) == 2:
                raise RuntimeError("admission storage failed")
            return await original_admit(event, provenance, attachment)

        unit.seams.admit = failing_admit
        await unit.start()
        unit.client.script_poll(
            0, (message("part-1"), message("part-2")), last_hash="part-2"
        )
        await wait_until(
            lambda: unit.transports[0].diagnostics()["ingress_failures"] >= 1,
            timeout=5.0,
        )
        assert unit.checkpoint(0) is None
        part_1 = f"session:session-test:{PEER}:part-1"
        # The durable store now refuses the already-admitted head, and the
        # unchanged cursor re-delivers the batch.
        unit.seams.raise_duplicate = part_1
        unit.client.script_poll(
            0, (message("part-1"), message("part-2")), last_hash="part-2"
        )
        await unit.wait_admitted(2)
        await wait_until(lambda: unit.checkpoint(0) is not None)
        assert unit.checkpoint(0)[0] == "part-2"
        admitted_ids = [event.event_id for event, _ in unit.seams.admitted]
        assert admitted_ids == [part_1, f"session:session-test:{PEER}:part-2"]
        assert unit.adapter.diagnostics()["duplicate_inbound"] == 1
        await unit.stop()

    async def test_sender_casing_folds_to_the_configured_spelling(self, harness):
        # The allowlist compares Session IDs case-insensitively, and the
        # event identity uses the configured spelling, so a redelivery of
        # the same swarm hash with a different peer-ID casing produces the
        # same event instead of a second durable one.
        await harness.start()
        harness.client.script_poll(
            0, (message("case-1", sender=PEER_UPPER),), last_hash="case-1"
        )
        await harness.wait_admitted(1)
        event, _ = harness.seams.admitted[0]
        assert event.event_id == f"session:session-test:{PEER}:case-1"
        assert event.source_channel_id == PEER
        await harness.stop()

    async def test_sync_copies_own_echoes_and_foreign_peers_are_filtered(self, harness):
        await harness.start()
        harness.client.script_poll(
            0,
            (
                message("sync-1", body="my echo", sync_target=PEER),
                message("own-1", body="own id", sender=OWN_ID),
                message("foreign-1", body="stranger", sender=PEER_OTHER),
                message("empty-1", body="   "),
            ),
            last_hash="empty-1",
        )
        await wait_until(lambda: harness.adapter.diagnostics()["filtered_inbound"] >= 3)
        await wait_until(lambda: harness.checkpoint(0) is not None)
        assert harness.seams.admitted == []
        counts = harness.adapter.diagnostics()
        assert counts["sync_inbound"] >= 2
        await harness.stop()

    async def test_non_text_traffic_is_counted_and_the_cursor_advances(self, harness):
        await harness.start()
        # A batch whose only content is non-text (typing, receipts, unsends):
        # the client reports them observed-but-not-text; the batch has no
        # text head, so the cursor stays and the traffic is only counted.
        harness.client.script_poll(0, (), last_hash=None, non_text=3)
        await wait_until(lambda: harness.adapter.diagnostics()["filtered_inbound"] >= 3)
        assert harness.seams.admitted == []
        assert harness.checkpoint(0) is None
        await harness.stop()

    async def test_unresolved_gap_is_visible_in_adapter_diagnostics(self, harness):
        # A record the client cannot settle stops the settled prefix and
        # wedges the namespace until the record expires; the wedge must be
        # visible on the diagnostics operators read, not only on the
        # in-memory batch object.
        await harness.start()
        harness.client.script_poll(
            0, (message("gap-1"),), last_hash="gap-1", unresolved=1
        )
        harness.client.script_poll(
            0, (message("gap-2"),), last_hash="gap-2", unresolved=1
        )
        await wait_until(lambda: harness.adapter.diagnostics()["health"] == "degraded")
        counts = harness.adapter.diagnostics()
        assert counts["unresolved_polls"] >= 1
        info = await harness.adapter.health_check()
        assert info.health == "degraded"
        # A clean poll after the record expires restores health.
        harness.client.script_poll(0, (), last_hash=None)
        await wait_until(lambda: harness.adapter.diagnostics()["health"] == "healthy")
        await harness.stop()

    async def test_unrepresentable_timestamps_do_not_wedge_the_batch(self, harness):
        # An allowlisted peer controls its envelope timestamp; a value
        # outside datetime's range cannot become a canonical event. One
        # such record is counted as filtered and the rest of the batch
        # still settles, so the checkpoint advances past it instead of
        # re-retrieving the same window forever.
        await harness.start()
        harness.client.script_poll(
            0,
            (
                message("huge-1", body="unconvertible", timestamp_ms=253402300800000),
                message("ok-1", body="fine"),
            ),
            last_hash="ok-1",
        )
        await harness.wait_admitted(1)
        await wait_until(lambda: harness.checkpoint(0) is not None)
        assert harness.checkpoint(0)[0] == "ok-1"
        assert harness.transports[0].diagnostics()["ingress_failures"] == 0
        counts = harness.adapter.diagnostics()
        assert counts["filtered_inbound"] >= 1
        assert [event.payload["text"] for event, _ in harness.seams.admitted] == [
            "fine"
        ]
        await harness.stop()


def rendering(
    text="hello", channel=PEER, provenance: DeliveryAttemptProvenance | None = None
):
    return RenderingResult(
        event_id="evt-1",
        target_adapter="session-test",
        target_channel=channel,
        payload={"text": text},
        metadata={},
        attempt_provenance=provenance,
    )


PROVENANCE = DeliveryAttemptProvenance(
    event_id="evt-1",
    delivery_plan_id="plan-1",
    target_adapter="session-test",
    target_channel=PEER,
    outbox_id="outbox-1",
    attempt_number=1,
    source="live",
)


class TestDelivery:
    async def test_deliver_reports_the_swarm_receipt_as_remote_service(self, harness):
        await harness.start()
        harness.client.script_send(receipt("out-1"))
        result = await harness.adapter.deliver(rendering())
        assert isinstance(result, AdapterHandoffResult)
        assert result.disposition == "transport_handoff"
        assert result.native_message_id == "out-1"
        assert result.native_channel_id == PEER
        assert result.confirmation_level == "remote_service"
        assert "unconfirmed" in (result.note or "")
        await harness.stop()

    async def test_deliver_refuses_unconfigured_peers_and_bad_text(self, harness):
        await harness.start()
        with pytest.raises(AdapterPermanentError):
            await harness.adapter.deliver(rendering(channel=PEER_OTHER))
        with pytest.raises(AdapterPermanentError):
            await harness.adapter.deliver(rendering(text="   "))
        oversize = Harness(
            config=make_config(max_text_bytes=50, peers=(PEER,), mnemonic=TEST_MNEMONIC)
        )
        await oversize.start()
        with pytest.raises(AdapterPermanentError):
            await oversize.adapter.deliver(rendering(text="x" * 51))
        # The byte budget counts UTF-8 bytes: 26 é characters are 52 bytes.
        with pytest.raises(AdapterPermanentError):
            await oversize.adapter.deliver(rendering(text="é" * 26))
        await oversize.stop()
        # No refused destination or body ever reached the client.
        assert harness.client.send_calls == []
        assert oversize.client.send_calls == []
        await harness.stop()

    async def test_deliver_after_stop_is_refused(self, harness):
        await harness.start()
        await harness.stop()
        with pytest.raises(AdapterSendError):
            await harness.adapter.deliver(rendering())

    async def test_cancelled_delivery_reports_the_settled_handoff(self, harness):
        await harness.start()
        harness.client.script_send(receipt("late-out-1"), delay=0.5)
        sender = asyncio.create_task(
            harness.adapter.deliver(rendering(provenance=PROVENANCE))
        )
        await asyncio.sleep(0.05)
        sender.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sender
        await wait_until(lambda: len(harness.seams.feedback) == 1)
        feedback = harness.seams.feedback[0]
        assert isinstance(feedback, DeferredHandoffCompleted)
        assert feedback.handoff.native_message_id == "late-out-1"
        assert feedback.attempt_provenance == PROVENANCE
        await harness.stop()

    async def test_cancellation_checkpoints_uncertain_acceptance(
        self, harness, monkeypatch
    ):
        from medre.adapters.session.protocols import SendCancelled

        await harness.start()

        async def interrupted_send(peer, text):
            raise SendCancelled()

        monkeypatch.setattr(harness.adapter._transport, "send", interrupted_send)
        with pytest.raises(asyncio.CancelledError):
            await harness.adapter.deliver(rendering(provenance=PROVENANCE))
        (feedback,) = harness.seams.feedback
        assert isinstance(feedback, DeferredHandoffFailed)
        assert feedback.outcome == "permanent_failed"
        assert feedback.attempt_provenance == PROVENANCE
        await harness.stop()

    async def test_cancelled_delivery_without_provenance_reports_nothing(self, harness):
        await harness.start()
        harness.client.script_send(receipt("late-out-2"), delay=0.5)
        sender = asyncio.create_task(harness.adapter.deliver(rendering()))
        await asyncio.sleep(0.05)
        sender.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sender
        assert harness.seams.feedback == []
        await harness.stop()

    async def test_ambiguous_send_raises_send_error_without_feedback(self):
        harness = Harness(
            config=make_config(
                poll_interval_seconds=0.05,
                poll_max_delay_seconds=0.2,
                poll_timeout_seconds=1.5,
                connect_timeout_seconds=2.0,
                send_timeout_seconds=0.2,
            ),
            transport_kwargs={"send_drain_seconds": 0.05},
        )
        await harness.start()
        harness.client.script_send(receipt("slow-out"), delay=1.0)
        deliver = asyncio.create_task(harness.adapter.deliver(rendering()))
        with pytest.raises(AdapterSendError, match="ambiguous"):
            await asyncio.wait_for(deliver, 5.0)
        assert harness.seams.feedback == []
        await harness.stop()


async def test_startup_failure_retains_transport_until_cleanup_succeeds():
    class Transport:
        own_session_id = OWN_ID
        stops = 0

        async def start(self):
            raise RuntimeError("open failed")

        async def stop(self, timeout):
            self.stops += 1
            if self.stops == 1:
                raise RuntimeError("worker retained")

    transport = Transport()
    adapter = SessionAdapter(make_config(), transport_factory=lambda *args: transport)
    ctx = build_context(DurableSeams())
    with pytest.raises(RuntimeError, match="open failed"):
        await adapter.start(ctx)
    assert adapter._transport is transport
    with pytest.raises(RuntimeError, match="retains a worker"):
        await adapter.start(ctx)
    await adapter.stop()
    assert transport.stops == 2
    assert adapter._transport is None
    assert adapter.ctx is None


async def test_stop_during_checkpoint_load_prevents_late_start():
    entered, resume = asyncio.Event(), asyncio.Event()
    ctx = build_context(DurableSeams())

    async def blocked_load(stream):
        entered.set()
        await resume.wait()
        return None

    ctx.load_checkpoint = blocked_load
    adapter = SessionAdapter(
        make_config(),
        transport_factory=lambda *args: pytest.fail("retired start created transport"),
    )
    task = asyncio.create_task(adapter.start(ctx))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        with pytest.raises(RuntimeError, match="already started"):
            await adapter.start(ctx)
        await adapter.stop()
        resume.set()
        with pytest.raises(RuntimeError, match="interrupted"):
            await asyncio.wait_for(task, 2)
        assert adapter._transport is None
        assert adapter.ctx is None
    finally:
        resume.set()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("metadata", ["{}", '{"account": null}', '{"account": "bad"}'])
async def test_checkpoint_requires_account_binding(harness, metadata):
    harness.seams.checkpoints["session:session-test:ns0"] = ("saved", metadata)
    with pytest.raises(AdapterPermanentError, match="valid account identity"):
        await harness.start()
    assert harness.client.closed.is_set()
    assert harness.adapter.ctx is None


async def test_checkpoint_account_comparison_is_case_insensitive(harness):
    harness.seams.checkpoints["session:session-test:ns0"] = (
        "saved",
        '{"account": "' + OWN_ID.upper() + '"}',
    )
    await harness.start()
    assert harness.adapter._own_id == OWN_ID
    await harness.stop()


@pytest.mark.parametrize(
    "peers,rooms", [((PEER,), ()), ((), (ROOM_URL,)), ((PEER,), (ROOM_URL,))]
)
async def test_effective_capabilities_match_configured_conversation_kinds(peers, rooms):
    adapter = SessionAdapter(make_config(peers=peers, rooms=rooms, max_text_bytes=1024))
    caps = adapter._capabilities
    assert caps.direct_messages is bool(peers)
    assert caps.channels is bool(rooms)
    assert caps.topic_rooms is bool(rooms)
    assert caps.max_text_bytes == 1024
    assert caps.replies == caps.reactions == caps.threads == "unsupported"
    assert not caps.attachments
    assert (await adapter.health_check()).capabilities == caps
