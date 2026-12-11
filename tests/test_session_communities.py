"""Community room wiring: admission, checkpoints, delivery, ambiguity.

Drives the REAL SessionTransport bound to the scripted fake room client
through the production construction path — the same harness shape as the
one-to-one suite — with in-memory durable seams standing in for core's
admission and checkpoint stores.
"""

import asyncio
import json
import logging
import random

import pytest
from conftest import NOW, make_config
from medre.core.contracts import AdapterContext
from medre.core.contracts.adapter import (
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.contracts.delivery import (
    DeferredHandoffCompleted,
    DeferredHandoffFailed,
)
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.rendering.renderer import RenderingResult
from session_helpers.async_utils import wait_until
from session_helpers.fake_client import (
    OWN_ID,
    ROOM_AUTHOR,
    ROOM_URL,
    FakeSessionClient,
    post,
    room_receipt,
)
from test_session_adapter import DurableSeams

from medre.adapters.session.adapter import SessionAdapter
from medre.adapters.session.community import CommunityPostRefused
from medre.adapters.session.config import community_room_key
from medre.adapters.session.session import SessionTransport

PROVENANCE = DeliveryAttemptProvenance(
    event_id="event-1",
    delivery_plan_id="plan-1",
    target_adapter="session-test",
    target_channel=ROOM_URL,
    outbox_id="outbox-1",
    attempt_number=1,
    source="live",
)


def room_stream() -> str:
    return f"session:session-test:room:{community_room_key(ROOM_URL)}"


def room_config(**overrides):
    return make_config(peers=(), rooms=(ROOM_URL,), **overrides)


class Harness:
    """Adapter plus its bound fake client and transport (rooms shape)."""

    def __init__(self, seams=None, config=None, **config_overrides):
        self.client = FakeSessionClient()
        self.seams = seams or DurableSeams()
        self.config = config or room_config(
            poll_interval_seconds=0.05,
            poll_max_delay_seconds=0.2,
            poll_timeout_seconds=1.5,
            connect_timeout_seconds=2.0,
            send_timeout_seconds=2.0,
            **config_overrides,
        )
        self.transports: list[SessionTransport] = []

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
                rng=random.Random(7),
            )
            self.transports.append(transport)
            return transport

        self.adapter = SessionAdapter(self.config, transport_factory=factory)

    def build_context(self) -> AdapterContext:
        return AdapterContext(
            "session-test",
            lambda event: asyncio.sleep(0),
            logging.getLogger("session-test"),
            lambda: NOW,
            asyncio.Event(),
            admit_inbound=self.seams.admit,
            load_checkpoint=self.seams.load,
            commit_checkpoint=self.seams.commit,
            report_delivery_feedback=self.seams.report,
        )

    async def start(self):
        await self.adapter.start(self.build_context())
        return self.adapter

    async def stop(self):
        await self.adapter.stop(timeout=5.0)

    async def wait_admitted(self, count: int):
        await wait_until(lambda: len(self.seams.admitted) >= count)

    async def wait_room(self):
        """Wait for the worker to build the configured room client."""
        await wait_until(lambda: ROOM_URL in self.client.room_clients)

    def room_checkpoint(self, url: str):
        return self.seams.checkpoints[room_stream()]

    @property
    def room(self):
        return self.client.room_clients[ROOM_URL]

    def sends_recorded(self) -> int:
        return sum(len(room.send_calls) for room in self.client.room_clients.values())

    def render(
        self,
        text: str,
        target: str = ROOM_URL,
        provenance: DeliveryAttemptProvenance | None = None,
    ) -> RenderingResult:
        return RenderingResult(
            event_id="event-1",
            target_adapter="session-test",
            target_channel=target,
            payload={"text": text},
            metadata={},
            attempt_provenance=provenance,
        )


@pytest.fixture
async def harness():
    unit = Harness()
    yield unit
    if unit.adapter.ctx is not None:
        await unit.adapter.stop(timeout=5.0)


class TestRoomIngress:
    async def test_room_page_is_admitted_with_room_scoped_identities(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_poll(
            (post(7, text="from the room"), post(9, text="second")),
            sequence=11,
            skipped=2,
        )
        await harness.wait_admitted(2)
        events = [event for event, _ in harness.seams.admitted]
        key = community_room_key(ROOM_URL)
        assert events[0].event_id == f"session:session-test:room:{key}:7"
        assert events[1].event_id == f"session:session-test:room:{key}:9"
        assert events[0].source_transport_id == ROOM_AUTHOR
        assert events[0].source_channel_id == ROOM_URL
        assert events[0].payload["text"] == "from the room"
        native = events[0].metadata.native.data["session"]
        assert native["post_id"] == 7
        assert native["sender"] == ROOM_AUTHOR
        # First use reads recovered, like the swarm namespaces.
        assert harness.seams.admitted[0][1] == "recovered"
        await harness.stop()

    async def test_room_sequence_checkpoint_is_bound_and_durable(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_poll((post(7),), sequence=11, skipped=1)
        await harness.wait_admitted(1)
        await wait_until(lambda: harness.room_checkpoint(ROOM_URL) is not None)
        cursor, metadata_json = harness.room_checkpoint(ROOM_URL)
        assert cursor == "11"
        metadata = json.loads(metadata_json)
        assert metadata["account"] == OWN_ID
        assert metadata["room"] == "http://127.0.0.1"
        assert metadata["server_key"] == "ee" * 32
        await harness.stop()

    async def test_restart_retrieval_of_the_same_page_dedupes(self, harness):
        harness.seams.checkpoints[room_stream()] = (
            "11",
            json.dumps(
                {
                    "account": OWN_ID,
                    "room": "http://127.0.0.1",
                    "server_key": "ee" * 32,
                }
            ),
        )
        await harness.start()
        await harness.wait_room()
        harness.room.script_poll(
            (post(7, text="already admitted"), post(12, text="fresh")),
            sequence=12,
        )
        # The already-admitted post resolves to the same event identity and
        # must be counted a duplicate, never re-admitted.
        harness.seams.raise_duplicate = (
            f"session:session-test:room:{community_room_key(ROOM_URL)}:7"
        )
        await wait_until(
            lambda: harness.adapter.diagnostics()["duplicate_inbound"] >= 1
        )
        await harness.wait_admitted(1)
        event, provenance = harness.seams.admitted[-1]
        assert event.event_id.endswith(":12")
        assert provenance == "live"
        await harness.stop()

    async def test_checkpoint_bound_to_another_room_key_is_permanent(self, harness):
        harness.seams.checkpoints[room_stream()] = (
            "11",
            json.dumps(
                {
                    "account": OWN_ID,
                    "room": "http://127.0.0.1",
                    "server_key": "ff" * 32,
                }
            ),
        )
        with pytest.raises(AdapterPermanentError, match="server key"):
            await harness.start()

    async def test_checkpoint_bound_to_another_account_is_permanent(self, harness):
        harness.seams.checkpoints[room_stream()] = (
            "11",
            json.dumps(
                {
                    "account": "05" + "ff" * 32,
                    "room": "http://127.0.0.1",
                    "server_key": "ee" * 32,
                }
            ),
        )
        with pytest.raises(AdapterPermanentError, match="account"):
            await harness.start()

    async def test_room_poll_failure_backs_off_and_retrieves_again(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_poll(error=RuntimeError("room request failed"))
        harness.room.script_poll((post(7),), sequence=7)
        await harness.wait_admitted(1)
        await harness.stop()

    async def test_transport_requires_community_seams_for_rooms(self):
        config = room_config()
        with pytest.raises(AdapterSendError, match="rooms"):
            SessionTransport(config, lambda batch: None)


class TestRoomDelivery:
    async def test_deliver_posts_to_the_configured_room(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_send(room_receipt(41))
        result = await harness.adapter.deliver(
            harness.render("[MX] @alice:lab.test: hello room", provenance=PROVENANCE)
        )
        assert result.native_message_id == "41"
        assert result.native_channel_id == ROOM_URL
        assert result.confirmation_level == "remote_service"
        sent = harness.room.send_calls[0][0]
        assert sent == "[MX] @alice:lab.test: hello room"
        await harness.stop()

    async def test_delivery_to_an_unconfigured_room_is_permanent(self, harness):
        await harness.start()
        with pytest.raises(AdapterPermanentError, match="allowlisted peer Session ID"):
            await harness.adapter.deliver(
                harness.render(
                    "hello",
                    target="http://127.0.0.1/other?public_key=" + "ff" * 32,
                )
            )
        assert harness.sends_recorded() == 0
        await harness.stop()

    async def test_ambiguous_room_send_is_never_retried(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_send(None)  # scripted ambiguous acceptance
        with pytest.raises(AdapterSendError, match="ambiguous"):
            await harness.adapter.deliver(harness.render("once only"))
        # The one attempt is the only attempt: the transport never submits
        # the text again.
        assert len(harness.room.send_calls) == 1
        assert harness.adapter.diagnostics()["ambiguous_sends"] == 1
        await harness.stop()

    async def test_throttled_room_post_is_retryable_and_retry_cannot_double_post(
        self, harness
    ):
        # PySOGS answers a throttled post with HTTP 429 and no Retry-After.
        # The adapter classifies that refusal as a retryable send error, so
        # core's bounded retry budget re-attempts the delivery; the refusal
        # precedes storage, so the re-attempt is the only post the room can
        # hold for this text.
        await harness.start()
        await harness.wait_room()
        harness.room.script_send(
            error=CommunityPostRefused("Community server refused the post (HTTP 429)")
        )
        harness.room.script_send(room_receipt(42))
        with pytest.raises(AdapterSendError, match="Session send failed") as exc_info:
            await harness.adapter.deliver(harness.render("throttled once"))
        assert exc_info.value.transient
        result = await harness.adapter.deliver(harness.render("throttled once"))
        assert result.native_message_id == "42"
        assert result.confirmation_level == "remote_service"
        assert harness.room.send_calls[0][0] == harness.room.send_calls[1][0]
        assert harness.sends_recorded() == 2
        assert harness.adapter.diagnostics()["sends"] == 2
        assert harness.adapter.diagnostics()["ambiguous_sends"] == 0
        await harness.stop()

    async def test_cancelled_room_send_with_receipt_checkpoints_completed(
        self, harness
    ):
        await harness.start()
        await harness.wait_room()
        harness.room.script_send(room_receipt(41), delay=1.0)
        task = asyncio.ensure_future(
            harness.adapter.deliver(
                harness.render("late receipt", provenance=PROVENANCE)
            )
        )
        await wait_until(lambda: len(harness.room.send_calls) == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await wait_until(lambda: len(harness.seams.feedback) == 1)
        feedback = harness.seams.feedback[0]
        assert isinstance(feedback, DeferredHandoffCompleted)
        assert feedback.handoff.native_message_id == "41"
        await harness.stop()

    async def test_cancelled_room_send_without_receipt_stays_inspect_only(
        self, harness
    ):
        await harness.start()
        await harness.wait_room()
        harness.room.script_send(None, delay=1.0)  # never settles with a receipt
        task = asyncio.ensure_future(
            harness.adapter.deliver(
                harness.render("unknown outcome", provenance=PROVENANCE)
            )
        )
        await wait_until(lambda: len(harness.room.send_calls) == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await wait_until(lambda: len(harness.seams.feedback) == 1)
        feedback = harness.seams.feedback[0]
        assert isinstance(feedback, DeferredHandoffFailed)
        assert feedback.outcome == "permanent_failed"
        assert "inspect before replay" in feedback.error
        await harness.stop()


class TestRoomLifecycle:
    async def test_room_clients_close_with_the_worker(self, harness):
        await harness.start()
        await harness.wait_room()
        harness.room.script_poll((post(7),), sequence=7)
        await harness.wait_admitted(1)
        await harness.stop()
        await wait_until(lambda: harness.room.closes == 1)

    async def test_empty_page_does_not_move_the_checkpoint(self, harness):
        await harness.start()
        await harness.stop()
        assert harness.seams.checkpoints == {}
