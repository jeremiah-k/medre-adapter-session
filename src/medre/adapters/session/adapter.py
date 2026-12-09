"""Durable Session ingress and swarm-receipt delivery.

The adapter mirrors the family's adapter model: credentials and the
durable ingress seam are checked at start, checkpoint advancement happens
only after durable admission, and delivery reports honest confirmation.
The Session specifics live in the transport (one SDK worker, bounded
polling, send ownership) and the client (the only SDK import); this module
maps the canonical seams onto them.

Cursor ownership: the SDK keeps its retrieval cursors in memory and
advances them past messages it failed to parse, so this adapter owns a
per-namespace durable cursor instead. A cursor advances only to the last
observed hash of a batch whose messages are all durably admitted, counted
as duplicates, filtered, or observed as non-text; anything else re-retrieves
on a later cycle and hash-based event identities keep admission idempotent.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import TYPE_CHECKING

from medre.core.contracts import (
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
    DeferredHandoffCompleted,
    DeferredHandoffFailed,
    DuplicateEventError,
)
from medre.core.contracts.adapter import AdapterCapabilities
from medre.core.ingress import IngressProvenance
from medre.core.supervision.diagnostic_contract import COMMON_DIAGNOSTIC_KEYS

from medre.adapters.session.community import CommunityBatch
from medre.adapters.session.config import (
    SessionConfig,
    community_room_key,
    parse_session_id,
    session_id_key,
)
from medre.adapters.session.events import community_event, message_event
from medre.adapters.session.profile import CAPABILITIES, VERSION
from medre.adapters.session.protocols import (
    PollBatch,
    SendCancelled,
    SendReceipt,
    validate_stop_timeout,
)

if TYPE_CHECKING:
    from medre.core.rendering.renderer import RenderingResult

    from .session import SessionTransport

#: One retrieved batch bridged onto the loop for admission.
BatchSink = Callable[[int, PollBatch], Awaitable[None]]
#: The adapter-owned durable cursor for one namespace.
CursorSource = Callable[[int], str]
#: One verified Community page bridged onto the loop for admission.
CommunitySink = Callable[[str, CommunityBatch], Awaitable[None]]
#: The adapter-owned durable sequence for one configured room.
RoomSequenceSource = Callable[[str], int]

_NO_RECIPIENT_EVIDENCE_NOTE = (
    "stored on the recipient's swarm; recipient delivery is unconfirmed"
)


class SessionAdapter(AdapterContract):
    platform = "session"
    role = AdapterRole.PRESENTATION

    # Swarm envelope timestamps are milliseconds.
    _event_timestamp_granularity_us = 1000

    def __init__(
        self,
        config: SessionConfig,
        *,
        transport_factory: (
            Callable[
                [
                    SessionConfig,
                    BatchSink,
                    CursorSource,
                    CommunitySink,
                    RoomSequenceSource,
                ],
                "SessionTransport",
            ]
            | None
        ) = None,
    ) -> None:
        super().__init__()
        self._config = config.validate()
        self.adapter_id = config.adapter_id
        self._capabilities: AdapterCapabilities = CAPABILITIES
        self.ctx: AdapterContext | None = None
        self._transport: SessionTransport | None = None
        self._transport_factory = transport_factory
        self._accepting = False
        self._starting = False
        self._start_retired = False
        self._cursors: dict[int, str] = {}
        self._first_use: dict[int, bool] = {}
        self._checkpoint_metadata: dict[int, str] = {}
        self._room_sequences: dict[str, int] = {}
        self._room_first_use: dict[str, bool] = {}
        self._room_checkpoint_metadata: dict[str, str] = {}
        self._own_id: str | None = None
        self._duplicate_inbound = 0
        self._filtered_inbound = 0
        self._sync_inbound = 0
        self._admitted_inbound = 0

    async def start(self, ctx: AdapterContext) -> None:
        if self._starting or self._transport is not None:
            raise RuntimeError("Session adapter is already started or retains a worker")
        self._starting = True
        self._start_retired = False
        try:
            await self._start(ctx)
        finally:
            self._starting = False
            if self._transport is None:
                self.ctx = None

    async def _start(self, ctx: AdapterContext) -> None:
        from .session import SessionTransport

        self._config.validate_credentials()
        if (
            ctx.admit_inbound is None
            or ctx.load_checkpoint is None
            or ctx.commit_checkpoint is None
        ):
            raise RuntimeError("Session requires MEDRE durable ingress and checkpoints")
        self.ctx = ctx
        self._mark_started(ctx)
        # Load the durable cursors before the transport polls anything.
        for namespace in self._config.namespaces:
            stream = self._stream(namespace)
            checkpoint = await ctx.load_checkpoint(stream)
            if self._start_retired:
                raise RuntimeError("Session startup was interrupted by stop")
            if checkpoint is None:
                self._cursors[namespace] = ""
                self._first_use[namespace] = True
            else:
                try:
                    metadata = json.loads(checkpoint.metadata_json)
                    cursor = checkpoint.cursor
                except (TypeError, ValueError):
                    raise AdapterPermanentError(
                        "Invalid Session ingress checkpoint"
                    ) from None
                if not isinstance(cursor, str) or not isinstance(metadata, dict):
                    raise AdapterPermanentError(
                        "Invalid Session ingress checkpoint cursor"
                    )
                self._cursors[namespace] = cursor
                self._first_use[namespace] = False
                self._checkpoint_metadata[namespace] = checkpoint.metadata_json
        # Room sequences: one durable checkpoint per configured room,
        # bound in its metadata to the room origin, its server key and the
        # bridge account (verified once the transport reports the identity).
        for url in self._config.rooms:
            stream = self._room_stream(url)
            checkpoint = await ctx.load_checkpoint(stream)
            if self._start_retired:
                raise RuntimeError("Session startup was interrupted by stop")
            if checkpoint is None:
                self._room_sequences[url] = 0
                self._room_first_use[url] = True
            else:
                try:
                    metadata = json.loads(checkpoint.metadata_json)
                    cursor = int(checkpoint.cursor)
                except (TypeError, ValueError):
                    raise AdapterPermanentError(
                        "Invalid Session room checkpoint"
                    ) from None
                if cursor < 0 or not isinstance(metadata, dict):
                    raise AdapterPermanentError(
                        "Invalid Session room checkpoint cursor"
                    )
                self._room_sequences[url] = cursor
                self._room_first_use[url] = False
                self._room_checkpoint_metadata[url] = checkpoint.metadata_json

        def factory(
            config: SessionConfig, on_batch: BatchSink, cursor_provider: CursorSource
        ) -> SessionTransport:
            build = self._transport_factory or (
                lambda config, on_batch, cursor_provider, community_sink, room_cursor_provider: SessionTransport(
                    config,
                    on_batch,
                    cursor_provider=cursor_provider,
                    community_sink=community_sink,
                    room_cursor_provider=room_cursor_provider,
                )
            )
            return build(
                config,
                on_batch,
                cursor_provider,
                self._on_community_batch,
                self._sequence_for_room,
            )

        transport = factory(
            self._config, self._on_poll_batch, self._cursor_for_namespace
        )
        self._transport = transport
        try:
            await transport.start()
            if self._start_retired or self._transport is not transport:
                raise RuntimeError("Session startup was interrupted by stop")
            try:
                self._own_id = session_id_key(
                    parse_session_id(transport.own_session_id)
                )
            except ValueError:
                raise AdapterPermanentError(
                    "Session client returned an invalid account identity"
                ) from None
            self._verify_checkpoint_accounts()
            self._accepting = True
        except BaseException:
            try:
                await transport.stop(timeout=5.0)
            except Exception:
                ctx.logger.warning("Session startup cleanup retained the worker")
            else:
                if self._transport is transport:
                    self._transport = None
            raise

    def _stream(self, namespace: int) -> str:
        return f"session:{self.adapter_id}:ns{namespace}"

    def _room_stream(self, url: str) -> str:
        return f"session:{self.adapter_id}:room:{community_room_key(url)}"

    def _verify_checkpoint_accounts(self) -> None:
        """Refuse to run a checkpoint that belongs to another identity.

        The account recorded in a checkpoint is the public Session ID the
        cursors were advanced under; a different identity reusing the same
        checkpoint stream would misattribute a whole 14-day window. Room
        checkpoints additionally bind the room origin and its server key:
        a key change or a reused room token on the same origin must never
        resume the old sequence.
        """
        own = self._own_id
        if own is None:
            return
        for namespace in self._config.namespaces:
            if self._first_use[namespace]:
                continue
            raw = self._checkpoint_metadata.get(namespace, "{}")
            try:
                metadata = json.loads(raw)
            except (TypeError, ValueError):
                raise AdapterPermanentError(
                    "Invalid Session ingress checkpoint"
                ) from None
            account = metadata.get("account") if isinstance(metadata, dict) else None
            try:
                checkpoint_account = session_id_key(parse_session_id(account))
            except ValueError:
                raise AdapterPermanentError(
                    "Session checkpoint lacks a valid account identity"
                ) from None
            if checkpoint_account != own:
                raise AdapterPermanentError(
                    "Session checkpoint belongs to a different account; "
                    "operator attention is required"
                )
        for url in self._config.rooms:
            if self._room_first_use[url]:
                continue
            raw = self._room_checkpoint_metadata.get(url, "{}")
            try:
                metadata = json.loads(raw)
            except (TypeError, ValueError):
                raise AdapterPermanentError("Invalid Session room checkpoint") from None
            account = metadata.get("account") if isinstance(metadata, dict) else None
            try:
                checkpoint_account = session_id_key(parse_session_id(account))
            except ValueError:
                raise AdapterPermanentError(
                    "Session room checkpoint lacks a valid account identity"
                ) from None
            if checkpoint_account != own:
                raise AdapterPermanentError(
                    "Session room checkpoint belongs to a different account; "
                    "operator attention is required"
                )
            from .community import CommunityRoom

            room = CommunityRoom.from_url(url)
            bound_room = metadata.get("room") if isinstance(metadata, dict) else None
            bound_key = (
                metadata.get("server_key") if isinstance(metadata, dict) else None
            )
            if bound_room != room.origin or bound_key != room.server_key.hex():
                raise AdapterPermanentError(
                    "Session room checkpoint is bound to a different room "
                    "origin or server key; operator attention is required"
                )

    async def _on_poll_batch(self, namespace: int, batch: PollBatch) -> None:
        """Admit one retrieved batch; advance the cursor only when settled.

        Runs on the event loop, called by the transport after one bounded
        poll. Every message ends admitted, counted as a duplicate, filtered,
        or observed as non-text; an admission failure propagates so the
        transport backs off and the swarm re-delivers the batch.
        """
        ctx = self.ctx
        if ctx is None or not self._accepting:
            return
        own = self._own_id
        self._filtered_inbound += batch.non_text_count
        for msg in batch.messages:
            if own is not None and (
                msg.sync_target is not None or session_id_key(msg.sender) == own
            ):
                # Sync copies are echoes of this account's own sends.
                self._filtered_inbound += 1
                self._sync_inbound += 1
                continue
            if not self._config.is_allowed(msg.sender):
                self._filtered_inbound += 1
                continue
            if not msg.body.strip():
                self._filtered_inbound += 1
                continue
            peer = self._configured_spelling(msg.sender)
            try:
                event = message_event(self.adapter_id, peer=peer, msg=msg)
            except (OverflowError, OSError, ValueError):
                # A sender-controlled envelope timestamp outside datetime's
                # range cannot become a canonical event. The record is a
                # terminal malformed observation: counted, never admitted,
                # and never allowed to wedge the namespace, so the batch
                # keeps settling and the checkpoint advances past it.
                self._filtered_inbound += 1
                continue
            provenance: IngressProvenance = (
                "recovered" if self._first_use.get(namespace) else "live"
            )
            try:
                result = await self.admit_inbound(event, provenance)
            except DuplicateEventError:
                self._duplicate_inbound += 1
                continue
            if result.duplicate:
                self._duplicate_inbound += 1
            else:
                self._admitted_inbound += 1
        await self._advance_checkpoint(namespace, batch.last_hash)

    async def _advance_checkpoint(self, namespace: int, last_hash: str | None) -> None:
        """Commit the cursor after the batch settled; never past admissions."""
        ctx = self.ctx
        if ctx is None or ctx.commit_checkpoint is None:
            raise AdapterPermanentError("Session durable checkpoints are unavailable")
        if last_hash is None or last_hash == self._cursors.get(namespace):
            return
        metadata = json.dumps({"account": self._own_id})
        await ctx.commit_checkpoint(self._stream(namespace), last_hash, metadata)
        self._cursors[namespace] = last_hash
        self._first_use[namespace] = False

    async def _on_community_batch(self, url: str, batch: CommunityBatch) -> None:
        """Admit one verified room page; advance the sequence only when settled.

        Runs on the event loop, called by the transport after one bounded
        room poll. Every post ends admitted, counted as a duplicate, or
        filtered; an admission failure propagates so the transport backs
        off and the page re-retrieves.
        """
        ctx = self.ctx
        if ctx is None or not self._accepting:
            return
        room_key = community_room_key(url)
        configured = self._config.configured_room_spelling(url)
        self._filtered_inbound += batch.skipped
        for post in batch.posts:
            # The room client already skips the bridge's own blinded posts,
            # legacy unblinded posts and unsigned rows before they surface
            # here; every post in a settled page is another author's text.
            if not post.text.strip():
                self._filtered_inbound += 1
                continue
            try:
                event = community_event(
                    self.adapter_id,
                    room_key=room_key,
                    room_url=configured,
                    post=post,
                )
            except (OverflowError, OSError, ValueError):
                # A server-controlled timestamp outside datetime's range
                # cannot become a canonical event. The record is a terminal
                # malformed observation: counted, never admitted, and never
                # allowed to wedge the room, so the page keeps settling and
                # the checkpoint advances past it.
                self._filtered_inbound += 1
                continue
            provenance: IngressProvenance = (
                "recovered" if self._room_first_use.get(url) else "live"
            )
            try:
                result = await self.admit_inbound(event, provenance)
            except DuplicateEventError:
                self._duplicate_inbound += 1
                continue
            if result.duplicate:
                self._duplicate_inbound += 1
            else:
                self._admitted_inbound += 1
        await self._advance_room_checkpoint(url, batch.sequence)

    async def _advance_room_checkpoint(self, url: str, sequence: int) -> None:
        """Commit the room sequence after the page settled; never past admissions."""
        ctx = self.ctx
        if ctx is None or ctx.commit_checkpoint is None:
            raise AdapterPermanentError("Session durable checkpoints are unavailable")
        if sequence <= self._room_sequences.get(url, 0):
            return
        from .community import CommunityRoom

        room = CommunityRoom.from_url(url)
        metadata = json.dumps(
            {
                "account": self._own_id,
                "room": room.origin,
                "server_key": room.server_key.hex(),
            }
        )
        await ctx.commit_checkpoint(self._room_stream(url), str(sequence), metadata)
        self._room_sequences[url] = sequence
        self._room_first_use[url] = False

    def _sequence_for_room(self, url: str) -> int:
        return self._room_sequences.get(url, 0)

    def _configured_spelling(self, peer: str) -> str:
        key = peer.lower()
        for address in self._config.peers:
            if address.lower() == key:
                return address
        return peer

    def _cursor_for_namespace(self, namespace: int) -> str:
        return self._cursors.get(namespace, "")

    async def stop(self, timeout: float = 5.0) -> None:
        # The budget is validated before any adapter state changes: a
        # stop with an unusable budget must not retire a startup that is
        # still running, whether or not a transport was ever built.
        validate_stop_timeout(timeout)
        self._start_retired = True
        self._accepting = False
        transport = self._transport
        if transport is not None:
            await transport.stop(timeout=timeout)
            if self._transport is transport:
                self._transport = None
                self.ctx = None
        elif not self._starting:
            self.ctx = None

    async def health_check(self) -> AdapterInfo:
        transport = self._transport
        health = transport.health_snapshot() if transport is not None else "unknown"
        capabilities = replace(CAPABILITIES, max_text_bytes=self._config.max_text_bytes)
        return AdapterInfo(
            self.adapter_id,
            self.platform,
            self.role,
            VERSION,
            capabilities,
            health,
        )

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        text = result.payload.get("text")
        if (
            not isinstance(text, str)
            or not text.strip()
            or len(text.encode("utf-8")) > self._config.max_text_bytes
        ):
            raise AdapterPermanentError(
                "Session requires one nonempty text body of at most "
                f"{self._config.max_text_bytes} bytes"
            )
        transport = self._transport
        if transport is None or not self._accepting:
            raise AdapterSendError("Session adapter is not accepting deliveries")
        target = result.target_channel
        is_room = self._config.is_room(target)
        if is_room:
            destination = self._config.configured_room_spelling(target)
        else:
            destination = self._destination(target)
        ctx = self.ctx
        try:
            if is_room:
                receipt = await transport.send_community(destination, text)
            else:
                receipt = await transport.send(destination, text)
        except SendCancelled as exc:
            # Core can settle an in-progress delivery using exact-attempt
            # feedback. Persist acceptance or uncertainty before unwinding.
            provenance = result.attempt_provenance
            if (
                ctx is not None
                and ctx.report_delivery_feedback
                and provenance is not None
            ):
                feedback = (
                    DeferredHandoffCompleted(
                        attempt_provenance=provenance,
                        handoff=(
                            self._room_handoff(destination, exc.receipt)
                            if is_room
                            else self._handoff(destination, exc.receipt)
                        ),
                    )
                    if exc.receipt is not None
                    else DeferredHandoffFailed(
                        attempt_provenance=provenance,
                        outcome="permanent_failed",
                        error="Session send acceptance is unknown after cancellation; inspect before replay",
                    )
                )
                try:
                    async with asyncio.timeout(1.0):
                        acknowledged = await ctx.report_delivery_feedback(feedback)
                    if acknowledged != "committed":
                        ctx.logger.warning(
                            "Session cancelled-send checkpoint was not confirmed"
                        )
                except Exception:
                    ctx.logger.warning("Session cancelled-send checkpoint failed")
            raise
        if is_room:
            return self._room_handoff(destination, receipt)
        return self._handoff(destination, receipt)

    @staticmethod
    def _handoff(peer: str, receipt: SendReceipt) -> AdapterHandoffResult:
        return AdapterHandoffResult(
            native_message_id=receipt.message_hash,
            native_channel_id=peer,
            confirmation_level="remote_service",
            note=_NO_RECIPIENT_EVIDENCE_NOTE,
        )

    @staticmethod
    def _room_handoff(room: str, receipt) -> AdapterHandoffResult:
        return AdapterHandoffResult(
            native_message_id=str(receipt.message_id),
            native_channel_id=room,
            confirmation_level="remote_service",
            note=(
                "the room server accepted the post; recipient read evidence "
                "is unconfirmed"
            ),
        )

    def _destination(self, target_channel: str | None) -> str:
        if target_channel is None or not self._config.is_allowed(target_channel):
            raise AdapterPermanentError(
                "Session destination must be an allowlisted peer Session ID"
            )
        return self._configured_spelling(target_channel)

    def startup_info(self) -> dict[str, object]:
        """Facts this adapter already holds, for core's startup block."""
        return self._config.startup_info()

    def diagnostics(self) -> dict[str, object]:
        """Admission and recovery evidence without credentials."""
        transport = self._transport
        counters = transport.diagnostics() if transport is not None else {}
        state = counters.get("state", "unknown")
        return {
            **dict.fromkeys(sorted(COMMON_DIAGNOSTIC_KEYS)),
            "health": counters.get("health", "unknown"),
            "mode": "live",
            "state": state,
            "admitted_inbound": self._admitted_inbound,
            "duplicate_inbound": self._duplicate_inbound,
            "filtered_inbound": self._filtered_inbound,
            "sync_inbound": self._sync_inbound,
            "polls": counters.get("polls", 0),
            "poll_failures": counters.get("poll_failures", 0),
            "stalled_polls": counters.get("stalled_polls", 0),
            "unresolved_polls": counters.get("unresolved_polls", 0),
            "sends": counters.get("sends", 0),
            "ambiguous_sends": counters.get("ambiguous_sends", 0),
        }
