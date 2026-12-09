"""The single SDK worker: bounded polling, cursor flow, sends, stop.

These tests bind the transport to the scripted
:class:`~session_helpers.fake_client.FakeSessionClient`; no SDK is present
in this lane and no network I/O exists.
"""

import asyncio
import gc
import logging

import pytest
from conftest import PEER, make_config
from medre.core.contracts.adapter import AdapterSendError
from session_helpers.async_utils import wait_until
from session_helpers.fake_client import FakeSessionClient, message, receipt

from medre.adapters.session.config import SessionConfig
from medre.adapters.session.protocols import (
    PollBatch,
    SendCancelled,
    SessionClientPermanentError,
)
from medre.adapters.session.session import AMBIGUOUS_SEND_WORDING, SessionTransport


class Batches:
    """Collects bridged poll batches on the loop."""

    def __init__(self):
        self.items: list[tuple[int, PollBatch]] = []

    async def __call__(self, namespace: int, batch: PollBatch) -> None:
        self.items.append((namespace, batch))

    def hashes(self) -> list[str]:
        return [msg.hash for _, batch in self.items for msg in batch.messages]


@pytest.fixture
def client():
    return FakeSessionClient()


@pytest.fixture
def batches():
    return Batches()


def make_transport(
    config: SessionConfig | None = None,
    client: FakeSessionClient | None = None,
    batches: Batches | None = None,
    cursors: dict[int, str] | None = None,
    **kwargs,
) -> SessionTransport:
    config = config or make_config(
        poll_interval_seconds=0.05,
        poll_max_delay_seconds=0.2,
        poll_timeout_seconds=2.0,
        connect_timeout_seconds=2.0,
        send_timeout_seconds=2.0,
    )
    cursors = cursors if cursors is not None else {ns: "" for ns in config.namespaces}
    return SessionTransport(
        config,
        batches,
        client_factory=lambda: client,
        cursor_provider=lambda ns: cursors.get(ns, ""),
        **kwargs,
    )


async def stop_cleanly(transport: SessionTransport) -> None:
    await transport.stop(timeout=5.0)


def _threads_waiting_on(transport: SessionTransport) -> int:
    """Threads whose stack is blocked waiting on the transport exit event."""
    import sys
    import threading

    frames = sys._current_frames()
    count = 0
    for thread in threading.enumerate():
        frame = frames.get(thread.ident)
        while frame is not None:
            if frame.f_locals.get("self") is transport._exited:
                count += 1
                break
            frame = frame.f_back
    return count


class TestLifecycle:
    async def test_start_opens_the_client_on_the_worker_and_stop_joins_it(
        self, client, batches
    ):
        transport = make_transport(client=client, batches=batches)
        await transport.start()
        assert client.opens == 1
        assert transport.own_session_id == client.own
        assert transport.health_snapshot() == "healthy"
        await stop_cleanly(transport)
        assert client.closes == 1
        assert client.closed.is_set()
        assert transport.health_snapshot() == "unknown"

    async def test_double_start_and_use_after_stop_are_refused(self, client, batches):
        transport = make_transport(client=client, batches=batches)
        await transport.start()
        with pytest.raises(RuntimeError):
            await transport.start()
        await stop_cleanly(transport)
        with pytest.raises(AdapterSendError):
            await transport.send(PEER, "after stop")

    async def test_open_failure_fails_startup_without_leaking_the_worker(self, batches):
        def broken_factory():
            broken = FakeSessionClient()

            def broken_open() -> None:
                raise SessionClientPermanentError("account seed did not decode")

            broken.open = broken_open  # type: ignore[method-assign]
            return broken

        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            connect_timeout_seconds=1.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=broken_factory,
            cursor_provider=lambda ns: "",
        )
        with pytest.raises(SessionClientPermanentError):
            await transport.start()
        await stop_cleanly(transport)
        assert transport.health_snapshot() == "unknown"

    async def test_stop_taking_ownership_interrupts_startup(self, client, batches):
        # If stop changes the phase while startup waits for the open, a
        # successful open must not publish the identity: startup exits
        # through an explicit interrupted path, and the transport stays
        # retired.
        import threading

        entered = threading.Event()
        gate = threading.Event()
        original_open = client.open

        def gated_open() -> None:
            entered.set()
            gate.wait(timeout=5)
            return original_open()

        client.open = gated_open  # type: ignore[method-assign]
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        starter = asyncio.create_task(transport.start())
        await wait_until(lambda: entered.is_set(), timeout=5.0)
        stopper = asyncio.create_task(transport.stop(timeout=2.0))
        await wait_until(lambda: transport._phase.name == "STOPPING", timeout=5.0)
        gate.set()
        with pytest.raises(RuntimeError, match="interrupted by stop"):
            await starter
        assert transport.own_session_id is None
        await stopper
        assert client.closed.is_set()


class TestBoundedPolling:
    async def test_settled_retrieval_failure_does_not_starve_later_namespaces(
        self, client, batches
    ):
        # A persistent retrieval error in one namespace keeps the cycle
        # degraded but must not prevent the later namespaces from polling.
        from medre.adapters.session.protocols import SessionClientPermanentError

        client.script_poll(0, error=SessionClientPermanentError("namespace 0 refused"))
        client.script_poll(2, (message("ns2-1"),), last_hash="ns2-1")
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0, 2),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: batches.hashes() == ["ns2-1"], timeout=5.0)
        assert client.poll_calls[0][0] == 0
        assert client.poll_calls[1][0] == 2
        counts = transport.diagnostics()
        assert counts["poll_failures"] >= 1
        assert counts["health"] == "degraded"
        await stop_cleanly(transport)

    async def test_settled_admission_failure_does_not_starve_later_namespaces(
        self, client
    ):
        # A settled admission failure belongs to its namespace alone: the
        # failed namespace keeps its checkpoint and the cycle degrades,
        # while the later namespaces' batches still bridge for admission.
        class PickyBatches:
            def __init__(self):
                self.items: list[tuple[int, PollBatch]] = []
                self.failures = 0

            async def __call__(self, namespace: int, batch: PollBatch) -> None:
                if namespace == 0:
                    self.failures += 1
                    raise RuntimeError("admission failed for namespace 0")
                self.items.append((namespace, batch))

        sink = PickyBatches()
        client.script_poll(0, (message("ns0-1"),), last_hash="ns0-1")
        client.script_poll(2, (message("ns2-1"),), last_hash="ns2-1")
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0, 2),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            sink,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: len(sink.items) >= 1, timeout=5.0)
        assert sink.failures >= 1
        assert sink.items[0][0] == 2
        counts = transport.diagnostics()
        assert counts["ingress_failures"] >= 1
        assert counts["health"] == "degraded"
        await stop_cleanly(transport)

    async def test_poll_cycle_polls_every_namespace_with_the_owned_cursor(
        self, client, batches
    ):
        cursors = {0: "cursor-0", 2: "cursor-2"}
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0, 2),
            poll_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: cursors.get(ns, ""),
        )
        await transport.start()
        await wait_until(lambda: len(client.poll_calls) >= 2)
        polled = {(ns, cursor) for ns, cursor, _ in client.poll_calls}
        assert (0, "cursor-0") in polled
        assert (2, "cursor-2") in polled
        assert all(timeout == 1.5 for _, _, timeout in client.poll_calls)
        await stop_cleanly(transport)

    async def test_batches_bridge_onto_the_loop_for_admission(self, client, batches):
        client.script_poll(0, (message("hash-1", body="one"),), last_hash="hash-1")
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: batches.hashes() == ["hash-1"])
        await stop_cleanly(transport)
        # The bridge delivers every message of the batch, not just the head.
        namespace, batch = batches.items[0]
        assert namespace == 0
        assert batch.last_hash == "hash-1"

    async def test_poll_failure_counts_and_recovers_without_dying(
        self, client, batches
    ):
        client.script_poll(0, error=SessionClientPermanentError("swarm refused"))
        client.script_poll(0, (), last_hash=None)
        config = make_config(
            poll_interval_seconds=0.3,
            poll_max_delay_seconds=0.5,
            namespaces=(0,),
            poll_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        diagnostics = transport.diagnostics
        await wait_until(
            lambda: diagnostics()["poll_failures"] >= 1
            and diagnostics()["health"] == "degraded"
        )
        # The worker recovered: the next cycle ran and health returned.
        await wait_until(lambda: len(client.poll_calls) >= 2, timeout=5.0)
        await wait_until(lambda: diagnostics()["health"] == "healthy")
        await stop_cleanly(transport)
        assert diagnostics()["health"] == "unknown"

    async def test_stalled_poll_is_bounded_and_classified(self, client, batches):
        # One poll that outlasts its budget: the watcher classifies it as
        # stalled, skips the cycle, and the worker stays alive for the next
        # cycle instead of blocking admission forever.
        client.script_poll(0, delay=0.6, last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=0.1,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            watch_grace_seconds=0.1,
        )
        await transport.start()
        await wait_until(
            lambda: transport.diagnostics()["stalled_polls"] >= 1
            and transport.diagnostics()["health"] == "degraded"
        )
        assert batches.items == []
        # The worker recovered after the late poll returned.
        await wait_until(lambda: len(client.poll_calls) >= 2, timeout=5.0)
        await wait_until(lambda: transport.diagnostics()["health"] == "healthy")
        await stop_cleanly(transport)

    async def test_unresolved_batch_counts_and_degrades_health(self, client, batches):
        # A batch that stops at an unresolved record settles normally for
        # admission, but the poll is counted and the transport reads
        # degraded until a clean poll clears the wedge.
        client.script_poll(0, (message("kept-1"),), last_hash="kept-1", unresolved=1)
        client.script_poll(0, (), last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: transport.diagnostics()["health"] == "degraded")
        counts = transport.diagnostics()
        assert counts["unresolved_polls"] == 1
        assert transport.health_snapshot() == "degraded"
        # A clean poll after the record expires restores health.
        await wait_until(lambda: len(client.poll_calls) >= 2, timeout=5.0)
        await wait_until(lambda: transport.diagnostics()["health"] == "healthy")
        await stop_cleanly(transport)

    async def test_unresolved_gap_warns_once_per_namespace(
        self, client, batches, caplog
    ):
        # The gap persists until the record expires from the swarm store,
        # so the warning marks a namespace's first gap poll instead of
        # repeating for every poll of the wedged window.
        client.script_poll(0, (message("kept-1"),), last_hash="kept-1", unresolved=1)
        client.script_poll(0, (message("kept-2"),), last_hash="kept-2", unresolved=1)
        client.script_poll(0, (), last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        with caplog.at_level(logging.WARNING, logger="medre.adapters.session.session"):
            await transport.start()
            await wait_until(lambda: len(client.poll_calls) >= 3, timeout=5.0)
            await stop_cleanly(transport)
        gap_warnings = [
            record
            for record in caplog.records
            if record.levelno == logging.WARNING
            and "unresolved record" in record.getMessage()
        ]
        assert len(gap_warnings) == 1

    async def test_unresolved_gap_is_recorded_before_admission_fails(
        self, client, batches
    ):
        # The gap is a fact about the retrieval window, not about what
        # admission does with the settled prefix: a cycle whose admission
        # fails still records the gap counter for its unresolved batch.
        client.script_poll(0, (message("gap-1"),), last_hash="gap-1", unresolved=1)
        client.script_poll(0, (message("gap-2"),), last_hash="gap-2", unresolved=1)
        state = {"fail_once": True}

        async def failing_once(namespace, batch):
            if state["fail_once"]:
                state["fail_once"] = False
                raise RuntimeError("admission storage unavailable")
            await batches(namespace, batch)

        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            failing_once,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: transport.ingress_failures >= 1, timeout=5.0)
        assert transport.unresolved_polls == 1
        await wait_until(lambda: len(batches.items) >= 1, timeout=5.0)
        await stop_cleanly(transport)
        assert transport.unresolved_polls == 2
        assert transport.ingress_failures == 1

    async def test_backoff_jitter_never_exceeds_the_configured_maximum(self):
        config = make_config(
            poll_interval_seconds=0.4,
            poll_max_delay_seconds=0.5,
        )
        transport = SessionTransport(
            config, lambda ns, b: None, cursor_provider=lambda ns: ""
        )
        transport._backoff = 10.0
        for _ in range(200):
            assert transport._backoff_delay() <= 0.5


class TestSends:
    async def test_send_returns_the_receipt_and_records_the_budget(
        self, client, batches
    ):
        client.script_send(receipt("sent-1"))
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        result = await transport.send(PEER, "outbound text")
        assert result == receipt("sent-1")
        assert client.send_calls == [(PEER, "outbound text", 1.5)]
        # An on-time receipt counts like any settled send path.
        counts = transport.diagnostics()
        assert counts["sends"] == 1
        assert counts["ambiguous_sends"] == 0
        await stop_cleanly(transport)

    async def test_send_failure_maps_to_a_send_error(self, client, batches):
        client.script_send(error=SessionClientPermanentError("refused"))
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=1.5,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        with pytest.raises(AdapterSendError):
            await transport.send(PEER, "outbound text")
        await stop_cleanly(transport)

    async def test_cancelling_the_wait_leaves_the_submission_and_reports_it(
        self, client, batches
    ):
        # The blocking SDK request cannot be cancelled once submitted: the
        # transport retains the worker until the send settles and carries
        # the receipt out through SendCancelled instead of claiming a
        # cancelled send.
        client.script_send(receipt("late-1"), delay=0.4)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=5.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=2.0,
        )
        await transport.start()
        waiter = asyncio.create_task(transport.send(PEER, "cancel me"))
        await asyncio.sleep(0.05)
        waiter.cancel()
        with pytest.raises(SendCancelled) as exc_info:
            await waiter
        assert exc_info.value.receipt == receipt("late-1")
        await stop_cleanly(transport)
        # The submission completed on the worker despite the cancellation.
        assert client.send_calls == [(PEER, "cancel me", 5.0)]

    async def test_interrupted_drain_settlement_contract(self):
        # The interrupted-drain helper reports a receipt only for a future
        # that settled with one: a pending submission, a cancelled future,
        # and a settled failure all leave the wait's classification to the
        # drain, so settled evidence never turns into false uncertainty
        # and unknown outcomes never turn into false receipts.
        settled = asyncio.get_running_loop().create_future()
        settled.set_result(receipt("settled-1"))
        assert SessionTransport._settled_receipt(settled) == receipt("settled-1")

        failed = asyncio.get_running_loop().create_future()
        failed.set_exception(SessionClientPermanentError("refused"))
        assert SessionTransport._settled_receipt(failed) is None

        cancelled = asyncio.get_running_loop().create_future()
        cancelled.cancel()
        assert SessionTransport._settled_receipt(cancelled) is None

        pending = asyncio.get_running_loop().create_future()
        assert SessionTransport._settled_receipt(pending) is None

    async def test_send_that_outruns_its_wait_is_ambiguous_never_cancelled(
        self, client, batches
    ):
        client.script_send(receipt("slow-1"), delay=1.0)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=0.15,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=0.05,
        )
        await transport.start()
        with pytest.raises(AdapterSendError) as exc_info:
            await transport.send(PEER, "slow text")
        assert "ambiguous" in str(exc_info.value)
        assert AMBIGUOUS_SEND_WORDING in str(exc_info.value)
        assert not exc_info.value.transient
        assert transport.diagnostics()["ambiguous_sends"] == 1
        await stop_cleanly(transport)
        # The worker finished the submission anyway; the outcome is
        # retained with the worker, never reported as cancelled.
        assert client.send_calls == [(PEER, "slow text", 0.15)]

    async def test_send_failure_settling_during_the_drain_is_not_ambiguous(
        self, client, batches
    ):
        # A refusal the SDK settled during the drain is a known failure,
        # not an unknown acceptance: it maps exactly like a failure that
        # arrived before the deadline.
        from medre.adapters.session.protocols import SessionClientError

        client.script_send(
            error=SessionClientError("swarm refused the store"), delay=0.4
        )
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=0.15,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=2.0,
        )
        await transport.start()
        with pytest.raises(AdapterSendError, match="Session send failed") as exc_info:
            await transport.send(PEER, "refused text")
        assert "ambiguous" not in str(exc_info.value)
        assert exc_info.value.transient
        counts = transport.diagnostics()
        assert counts["sends"] == 1
        assert counts["ambiguous_sends"] == 0
        await stop_cleanly(transport)

    async def test_send_permanent_failure_settling_during_the_drain_is_permanent(
        self, client, batches
    ):
        from medre.core.contracts.adapter import AdapterPermanentError

        from medre.adapters.session.protocols import SessionClientPermanentError

        client.script_send(
            error=SessionClientPermanentError("refused permanently"), delay=0.4
        )
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=0.15,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=2.0,
        )
        await transport.start()
        with pytest.raises(AdapterPermanentError):
            await transport.send(PEER, "permanent text")
        counts = transport.diagnostics()
        assert counts["sends"] == 1
        assert counts["ambiguous_sends"] == 0
        await stop_cleanly(transport)

    async def test_send_not_submitted_settling_during_the_drain_is_not_a_send(
        self, client, batches
    ):
        # A stop retiring the queued submission while its wait is already
        # draining is the dedicated not-submitted outcome: retryable, and
        # never counted as a send, because the client never received it.
        client.script_poll(0, delay=0.8, last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=0.2,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=2.0,
        )
        await transport.start()
        sender = asyncio.create_task(transport.send(PEER, "timed out then retired"))
        await asyncio.sleep(0.05)
        assert client.send_calls == []
        stopper = asyncio.create_task(transport.stop(timeout=5.0))
        with pytest.raises(AdapterSendError, match="not submitted") as exc_info:
            await sender
        assert exc_info.value.transient
        assert "ambiguous" not in str(exc_info.value)
        counts = transport.diagnostics()
        assert counts["sends"] == 0
        assert counts["ambiguous_sends"] == 0
        assert client.send_calls == []
        await stopper

    async def test_cancelled_send_settling_as_not_submitted_counts_no_send(
        self, client, batches
    ):
        # A cancelled wait whose drain observes the worker retiring the
        # queued submission propagates the cancellation without counting a
        # send: nothing ever reached the client.
        client.script_poll(0, delay=0.8, last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=5.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=2.0,
        )
        await transport.start()
        sender = asyncio.create_task(transport.send(PEER, "cancelled while queued"))
        await asyncio.sleep(0.05)
        assert client.send_calls == []
        sender.cancel()
        stopper = asyncio.create_task(transport.stop(timeout=5.0))
        with pytest.raises(asyncio.CancelledError):
            await sender
        counts = transport.diagnostics()
        assert counts["sends"] == 0
        assert counts["ambiguous_sends"] == 0
        assert client.send_calls == []
        await stopper

    async def test_expired_queued_send_never_starts(self, client, batches):
        # A queued send whose wait and drain both expire is marked expired
        # unless the worker already claimed it; the worker then skips it
        # instead of running a delivery whose caller already gave up.
        client.script_poll(0, delay=1.0, last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=0.2,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=0.1,
        )
        await transport.start()
        sender = asyncio.create_task(transport.send(PEER, "queued then expired"))
        await asyncio.sleep(0.05)
        assert client.send_calls == []
        with pytest.raises(AdapterSendError, match="not submitted") as exc_info:
            await sender
        assert exc_info.value.transient
        assert transport.diagnostics()["ambiguous_sends"] == 0
        # Let the poll unblock and the worker drain the queue: the expired
        # send is skipped, never dispatched.
        await wait_until(lambda: transport.diagnostics()["polls"] >= 4, timeout=5.0)
        assert client.send_calls == []
        await stop_cleanly(transport)

    async def test_watchdog_leaves_one_outstanding_poll(self, client, batches):
        # A blocked poll retains its outstanding job until settlement.
        # Backoff cycles must not queue duplicate polls or count the same
        # stall more than once.
        import threading

        entered, release = threading.Event(), threading.Event()
        original_poll = client.poll

        def blocked_first_poll(namespace, cursor, timeout):
            if not entered.is_set():
                entered.set()
                if not release.wait(5):
                    raise RuntimeError("test gate timed out")
            return original_poll(namespace, cursor, timeout)

        client.poll = blocked_first_poll  # type: ignore[method-assign]
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=0.15,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            watch_grace_seconds=0.1,
        )
        await transport.start()
        try:
            await wait_until(entered.is_set)
            await wait_until(lambda: transport.stalled_polls == 1)
            assert transport.polls == 1
            assert transport._jobs.empty()
            release.set()
            await wait_until(lambda: transport.health_snapshot() == "healthy")
            assert transport.stalled_polls == 1
            assert transport.polls >= 2
        finally:
            release.set()
            await stop_cleanly(transport)

    async def test_second_cancellation_during_the_drain_propagates(
        self, client, batches
    ):
        # A fresh cancellation delivered while a cancelled send is inside
        # its bounded drain propagates as cancellation instead of
        # surfacing as an ambiguous send error; the outcome stays unknown
        # and never retryable, and the queued submission is still expired
        # when the worker has not claimed it.
        client.script_send(receipt("late-1"), delay=1.0)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=5.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            send_drain_seconds=5.0,
        )
        await transport.start()
        waiter = asyncio.create_task(transport.send(PEER, "twice cancelled"))
        await asyncio.sleep(0.05)
        waiter.cancel()
        await asyncio.sleep(0.05)
        waiter.cancel()
        with pytest.raises(SendCancelled) as exc_info:
            await waiter
        assert exc_info.value.receipt is None
        counts = transport.diagnostics()
        assert counts["ambiguous_sends"] == 1
        assert counts["sends"] == 0
        await stop_cleanly(transport)
        # The submission finished on the worker with no reader left.
        assert client.send_calls == [(PEER, "twice cancelled", 5.0)]
        await wait_until(lambda: client.closes == 1, timeout=5.0)

    async def test_stop_during_an_in_flight_send_retains_the_worker(
        self, client, batches
    ):
        client.script_send(receipt("in-flight-1"), delay=0.8)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(),
            send_timeout_seconds=5.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        sender = asyncio.create_task(transport.send(PEER, "still going"))
        await asyncio.sleep(0.05)
        with pytest.raises(RuntimeError, match="retained"):
            await transport.stop(timeout=0.05)
        assert transport.health_snapshot() == "failed"
        # No thread is left blocked waiting for the worker exit event: the
        # shutdown wait must not occupy an executor thread past its
        # deadline.
        assert _threads_waiting_on(transport) == 0
        assert await sender == receipt("in-flight-1")
        # A later stop joins the finished worker and closes the client.
        await transport.stop(timeout=5.0)
        assert client.closed.is_set()

    async def test_stop_without_a_started_transport_is_accepted(self, client, batches):
        transport = make_transport(client=client, batches=batches)
        await transport.stop(timeout=1.0)
        assert client.opens == 0

    async def test_stop_timeout_rejects_unrepresentable_budgets(self):
        from medre.adapters.session.protocols import validate_stop_timeout

        with pytest.raises(ValueError):
            validate_stop_timeout(10**400)
        with pytest.raises(ValueError):
            validate_stop_timeout(float("nan"))
        validate_stop_timeout(0)
        validate_stop_timeout(5.0)

    async def test_stop_waits_for_admission_to_unwind(self, client):
        # A poll batch still being admitted when the stop budget expires
        # keeps the poll task referenced and the shutdown incomplete; a
        # later stop finishes the wait once admission has unwound.
        class SlowUnwind:
            def __init__(self):
                self.cancelled = False
                self.finished = asyncio.Event()

            async def __call__(self, namespace, batch):
                try:
                    await asyncio.shield(asyncio.sleep(30))
                except asyncio.CancelledError:
                    self.cancelled = True
                    for _ in range(5):
                        await asyncio.sleep(0.02)
                    self.finished.set()

        sink = SlowUnwind()
        client.script_poll(0, (message("slow-1"),), last_hash="slow-1")
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            sink,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: len(client.poll_calls) >= 1, timeout=5.0)
        with pytest.raises(RuntimeError, match="settling"):
            await transport.stop(timeout=0.05)
        assert transport.health_snapshot() == "failed"
        await wait_until(lambda: sink.finished.is_set(), timeout=5.0)
        # A later stop finishes the wait and closes the transport.
        await transport.stop(timeout=5.0)
        assert transport.health_snapshot() == "unknown"
        assert client.closed.is_set()

    async def test_stop_retry_leaves_the_cancelling_poll_task_alone(self, client):
        # A stop retry reaches a poll task whose cancellation is already
        # unwinding admission; injecting the cancellation again could abort
        # the cleanup await itself, so the retry only waits.
        class InterruptibleUnwind:
            def __init__(self):
                self.recancelled = False
                self.proceed = asyncio.Event()
                self.finished = asyncio.Event()

            async def __call__(self, namespace, batch):
                try:
                    await asyncio.shield(asyncio.sleep(30))
                except asyncio.CancelledError:
                    try:
                        await self.proceed.wait()
                    except asyncio.CancelledError:
                        self.recancelled = True
                        raise
                    self.finished.set()

        sink = InterruptibleUnwind()
        client.script_poll(0, (message("retry-1"),), last_hash="retry-1")
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            sink,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        await wait_until(lambda: len(client.poll_calls) >= 1, timeout=5.0)
        with pytest.raises(RuntimeError, match="settling"):
            await transport.stop(timeout=0.05)
        # The retry finds the task still unwinding and only waits for it.
        with pytest.raises(RuntimeError, match="settling"):
            await transport.stop(timeout=0.05)
        assert not sink.recancelled
        sink.proceed.set()
        await wait_until(lambda: sink.finished.is_set(), timeout=5.0)
        await transport.stop(timeout=5.0)
        assert transport.health_snapshot() == "unknown"
        assert client.closed.is_set()

    async def test_abandoned_poll_failure_is_consumed_not_orphaned(
        self, client, batches
    ):
        from medre.adapters.session.protocols import SessionClientPermanentError

        # A poll that outlives its watchdog and then settles with an error
        # has no reader left; its exception must be consumed instead of
        # surfacing as an unhandled future exception on the loop.
        client.script_poll(
            0, delay=0.3, error=SessionClientPermanentError("late failure")
        )
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=0.1,
            connect_timeout_seconds=2.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
            watch_grace_seconds=0.05,
        )
        loop = asyncio.get_running_loop()
        original_handler = loop.get_exception_handler()
        unhandled: list[dict] = []
        loop.set_exception_handler(lambda loop_, ctx: unhandled.append(ctx))
        await transport.start()
        await wait_until(
            lambda: transport.diagnostics()["stalled_polls"] >= 1, timeout=5.0
        )
        # The blocked poll settles with the error while the cycle is gone;
        # the worker then dispatches the next cycle's poll. Delivering the
        # abandoned outcome is scheduled before that dispatch. A collection
        # pass makes the unretrieved-exception report (a destruction-time
        # event) deterministic.
        await wait_until(lambda: len(client.poll_calls) >= 2, timeout=5.0)
        gc.collect()
        assert unhandled == []
        loop.set_exception_handler(original_handler)
        await stop_cleanly(transport)

    async def test_stop_drops_a_queued_send_as_not_submitted(self, client, batches):
        # A send queued behind a poll when stop retires the worker never
        # reaches the client: it must surface as a not-submitted outcome,
        # never as a None receipt masquerading as a completed send.
        client.script_poll(0, delay=0.8, last_hash=None)
        config = make_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            namespaces=(0,),
            poll_timeout_seconds=2.0,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=5.0,
        )
        transport = SessionTransport(
            config,
            batches,
            client_factory=lambda: client,
            cursor_provider=lambda ns: "",
        )
        await transport.start()
        sender = asyncio.create_task(transport.send(PEER, "queued behind the poll"))
        await asyncio.sleep(0.05)
        assert client.send_calls == []
        stopper = asyncio.create_task(transport.stop(timeout=5.0))
        with pytest.raises(AdapterSendError, match="not submitted") as exc_info:
            await sender
        # Acceptance is known (nothing reached the transport), so the
        # outcome is retryable rather than ambiguous.
        assert exc_info.value.transient
        assert transport.diagnostics()["ambiguous_sends"] == 0
        assert client.send_calls == []
        await stopper
        await stop_cleanly(transport)


async def test_stalled_worker_does_not_accumulate_poll_jobs(client, batches):
    import threading

    entered, release = threading.Event(), threading.Event()
    original_poll = client.poll

    def blocked_poll(*args):
        entered.set()
        if not release.wait(5):
            raise RuntimeError("test gate timed out")
        return original_poll(*args)

    client.poll = blocked_poll
    config = make_config(
        namespaces=(0,),
        poll_timeout_seconds=0.02,
        poll_interval_seconds=0.02,
        poll_max_delay_seconds=0.03,
    )
    transport = make_transport(
        config=config, client=client, batches=batches, watch_grace_seconds=0.01
    )
    await transport.start()
    try:
        await wait_until(entered.is_set)
        await wait_until(lambda: transport.stalled_polls == 1)
        # Multiple complete backoff cycles while the same native job is owned.
        for _ in range(3):
            await transport._poll_cycle()
        assert transport._jobs.empty()
        assert transport.polls == 1
    finally:
        release.set()
        await transport.stop()


@pytest.mark.parametrize(
    "peer,text", [("05" + "ff" * 32, "message"), (PEER, " "), (PEER, "x" * 8193)]
)
async def test_transport_refuses_invalid_send_before_worker_submission(
    client, batches, peer, text
):
    from medre.core.contracts.adapter import AdapterPermanentError

    transport = make_transport(client=client, batches=batches)
    await transport.start()
    try:
        with pytest.raises(AdapterPermanentError):
            await transport.send(peer, text)
        assert not client.send_calls
    finally:
        await transport.stop()


async def test_concurrent_stop_shares_ownership(client, batches):
    import threading

    entered, release = threading.Event(), threading.Event()
    original_close = client.close

    def blocked_close():
        entered.set()
        if not release.wait(5):
            raise RuntimeError("test gate timed out")
        original_close()

    client.close = blocked_close
    transport = make_transport(client=client, batches=batches)
    await transport.start()
    first = asyncio.create_task(transport.stop(timeout=5.0))
    try:
        await wait_until(entered.is_set)
        with pytest.raises(RuntimeError, match="owned by another caller"):
            await transport.stop(timeout=0.02)
        assert not first.done()
    finally:
        release.set()
        await first
    await transport.stop()
    assert client.closes == 1
