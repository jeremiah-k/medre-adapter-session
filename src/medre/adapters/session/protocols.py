"""Frozen session-client seams for the Session adapter.

This module is SDK-free: importing it must never import ``session_python``.
The session (session.py) binds one client implementation; the client
(client.py, the only module in this distribution that imports the SDK)
implements it. Both sides code against the dataclasses and protocol below,
so the poll loop and the sends never touch each other's files.

The protocol is synchronous and blocking by design: ``session-python``
performs blocking HTTP requests with no thread safety, so exactly one
worker thread owns the client and every method is called from that thread.
"""

from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from .community import CommunityBatch, CommunityReceipt

__all__ = [
    "CommunityRoomClient",
    "InboundMessage",
    "PollBatch",
    "SendCancelled",
    "SendReceipt",
    "SessionClient",
    "SessionClientAmbiguousSend",
    "SessionClientError",
    "SessionClientPermanentError",
    "validate_stop_timeout",
]


@dataclass(frozen=True, slots=True)
class InboundMessage:
    """One decrypted swarm message the client hands upward.

    ``hash`` is the swarm message hash: the stable native identity the
    adapter dedupes by and the only component of the canonical event ID.
    ``sync_target`` marks a sync copy (the sender's own echo across their
    devices); the adapter never admits one. ``timestamp_ms`` is the
    envelope timestamp in Unix milliseconds.
    """

    hash: str
    namespace: int
    timestamp_ms: int
    sender: str
    body: str
    sync_target: str | None = None


@dataclass(frozen=True, slots=True)
class PollBatch:
    """One namespace retrieval the adapter can act on.

    Records arrive in retrieval order. ``messages`` is the SETTLED PREFIX
    of that order: every decrypted text record before the first record the
    client could not settle. ``last_hash`` is the hash of the last settled
    record — text or observed non-text — and never names a record the
    swarm still holds unresolved; an empty settled prefix reports ``None``
    and never moves a cursor. The adapter advances its durable checkpoint
    to ``last_hash`` only after every message of the batch is durably
    admitted or counted as a duplicate.

    ``non_text_count`` reports typing indicators, receipts, unsends and
    request responses settled in the window but not carried as text. They
    are counted, never admitted; their hashes still anchor the checkpoint
    so an observed window is not re-retrieved forever.

    ``unresolved_count`` reports the bounded gap: records the client could
    not decrypt or parse, starting at the first one (the prefix stops
    there, so the count is 0 or 1). The window re-retrieves until the
    record expires from the swarm store; each poll that stops at an
    unresolved record advances the transport's ``unresolved_polls``
    diagnostic counter and reads degraded while the namespace's gap
    persists, so the gap is observable above the client instead of
    silently skipped.
    """

    messages: tuple[InboundMessage, ...]
    last_hash: str | None = None
    non_text_count: int = 0
    unresolved_count: int = 0


@dataclass(frozen=True, slots=True)
class SendReceipt:
    """Native facts of one accepted text submission."""

    message_hash: str
    sync_message_hash: str | None
    timestamp_ms: int


class SessionClientError(RuntimeError):
    """A client failure that a later poll or send may recover from.

    Messages are deliberately secret-free at the provider boundary: the
    account seed never appears in an error string.
    """


class SessionClientAmbiguousSend(SessionClientError):
    """The recipient store may have committed without a usable response."""


class SessionClientPermanentError(SessionClientError):
    """A client failure no retry can correct (for example an unusable seed)."""


class SendCancelled(asyncio.CancelledError):
    """Cancelled wait for a claimed send, carrying any known receipt."""

    def __init__(self, receipt: SendReceipt | None = None) -> None:
        super().__init__("Session delivery cancelled after the worker claimed the send")
        self.receipt = receipt


@runtime_checkable
class SessionClient(Protocol):
    """Structural contract for every client the transport owns.

    The real client binds one ``session_python`` Session per lifetime
    (offline key derivation in ``open``, swarm retrieval in ``poll``, the
    two store submissions of ``send``). Tests bind lightweight doubles
    exposing the same ports. Lifecycle rules both sides must honor:

    * ``open`` is offline (key derivation only, no network) and raises
      :class:`SessionClientPermanentError` for an unusable account seed and
      :class:`SessionClientError` for anything a retry may fix.
    * ``poll`` retrieves one namespace. ``cursor_hash`` is the adapter-owned
      durable cursor, never an SDK-internal value; the client must not
      consult or preserve SDK cursor state across calls. ``timeout_seconds``
      bounds the blocking request so the worker cannot hang on a stalled
      node. ``last_hash`` in the returned batch names a settled record
      hash at or before the first unresolved record, never a
      silently-skipped one.
    * ``send`` submits one text to one allowlisted peer and returns the
      swarm receipt; it must never promote a local submission into a
      recipient-delivery fact.
    * ``close`` is idempotent and releases the HTTP connection pool.
    """

    def open(self) -> None: ...

    def close(self) -> None: ...

    def own_session_id(self) -> str: ...

    def poll(
        self, namespace: int, cursor_hash: str, timeout_seconds: float
    ) -> PollBatch: ...

    def send(self, peer: str, text: str, timeout_seconds: float) -> SendReceipt: ...

    def community(self, invitation: str) -> CommunityRoomClient:
        """Open one room client bound to the account's offline-derived key.

        The caller (the worker) owns the returned client and closes it on
        the worker before releasing the account. ``invitation`` is a
        Community invitation URL carrying an explicit server key.
        """
        ...


@runtime_checkable
class CommunityRoomClient(Protocol):
    """Structural contract for one configured Community room client.

    The real room client (``community.CommunityClient``) derives the
    server-scoped blinded identity from the account key, verifies author
    signatures on received posts and signs its submissions. Lifecycle
    rules both sides must honor:

    * Every method runs on the single worker thread, one call at a time;
      the room client is owned like the account client itself.
    * ``poll`` reads one ordered update page strictly after ``after``.
      ``after`` is the adapter-owned durable sequence checkpoint, never a
      client-internal value. The returned sequence names the last row of
      the verified page, so the adapter's checkpoint can never skip room
      content the server still holds.
    * ``send`` submits one signed post and returns the room receipt; a
      lost or unverified submission response is classified ambiguous, so
      the caller owns the retry decision and never blindly repeats.
    * ``close`` releases the HTTP connection pool; the ``author`` property
      exposes the server-scoped blinded identity the client posts as.
    """

    @property
    def author(self) -> str: ...

    def poll(self, after: int, timeout: float) -> CommunityBatch: ...

    def send(self, text: str, timeout: float) -> CommunityReceipt: ...

    def close(self) -> None: ...


def is_finite_number(value: float) -> bool:
    """Whether the number converts to a finite float.

    Integers far beyond float range are valid Python numbers but cannot
    bound a wait; they read as unbounded, not infinite.
    """
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def validate_stop_timeout(timeout: float) -> None:
    """Reject invalid budgets before changing adapter or session ownership."""
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not is_finite_number(timeout)
        or timeout < 0
    ):
        raise ValueError("Session shutdown timeout must be finite and nonnegative")
