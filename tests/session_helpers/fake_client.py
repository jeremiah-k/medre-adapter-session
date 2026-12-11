"""Scripted SessionClient double for the SDK-free lane.

The fake implements the frozen session-client seam from
``medre.adapters.session.protocols``: per-namespace scripted poll batches,
recorded outbound sends, injectable failures and delays. It performs no
I/O and never imports ``session_python``.
"""

from __future__ import annotations

import threading
import time

from medre.adapters.session.protocols import (
    InboundMessage,
    PollBatch,
    SendReceipt,
    SessionClientError,
    SessionClientPermanentError,
)

#: The canonical allowlisted peer used across the SDK-free lane.
PEER_ID = "05" + "aa" * 32
#: This account's own Session ID (the fake bridge identity).
OWN_ID = "05" + "cc" * 32
#: A shape-valid server-scoped blinded author observed in a Community room.
#: Never used to contact the Session network.
ROOM_AUTHOR = "15" + "dd" * 32
#: The canonical configured Community invitation URL used across the lane.
ROOM_URL = "http://127.0.0.1/interop?public_key=" + "ee" * 32


class FakeSessionClient:
    """Scripted double: one queue of scripted poll outcomes per namespace."""

    def __init__(self) -> None:
        self.opens = 0
        self.closes = 0
        self.closed = threading.Event()
        self.own = OWN_ID
        self.poll_calls: list[tuple[int, str, float]] = []
        self.send_calls: list[tuple[str, str, float]] = []
        self._poll_scripts: dict[int, list] = {}
        self._send_scripts: list = []
        self.room_clients: dict[str, FakeCommunityRoomClient] = {}
        self.room_requests: list[str] = []

    # --- scripting -----------------------------------------------------

    def script_poll(
        self,
        namespace: int,
        messages: tuple[InboundMessage, ...] = (),
        *,
        last_hash: str | None = None,
        delay: float = 0.0,
        error: Exception | None = None,
        non_text: int = 0,
        unresolved: int = 0,
    ) -> None:
        self._poll_scripts.setdefault(namespace, []).append(
            (messages, last_hash, delay, error, non_text, unresolved)
        )

    def script_send(
        self,
        receipt: SendReceipt | None = None,
        *,
        delay: float = 0.0,
        error: Exception | None = None,
    ) -> None:
        self._send_scripts.append((receipt, delay, error))

    # --- SessionClient surface ------------------------------------------

    def open(self) -> None:
        self.opens += 1

    def close(self) -> None:
        self.closes += 1
        self.closed.set()

    def own_session_id(self) -> str:
        return self.own

    def community(self, invitation: str) -> FakeCommunityRoomClient:
        """One scripted room client per invitation URL, built on demand."""
        self.room_requests.append(invitation)
        existing = self.room_clients.get(invitation)
        if existing is not None:
            return existing
        built = FakeCommunityRoomClient(invitation, ROOM_AUTHOR)
        self.room_clients[invitation] = built
        return built

    def poll(
        self, namespace: int, cursor_hash: str, timeout_seconds: float
    ) -> PollBatch:
        self.poll_calls.append((namespace, cursor_hash, timeout_seconds))
        script = self._poll_scripts.get(namespace)
        if not script:
            return PollBatch(messages=(), last_hash=None)
        messages, last_hash, delay, error, non_text, unresolved = script.pop(0)
        # The scripted pause blocks the SDK worker thread the same way a
        # slow HTTP request would; the transport classifies the overrun as
        # a stalled poll. A scripted failure settles after the pause just
        # like a real refusal.
        if delay:
            time.sleep(delay)
        if error is not None:
            raise error
        return PollBatch(
            messages=messages,
            last_hash=last_hash,
            non_text_count=non_text,
            unresolved_count=unresolved,
        )

    def send(self, peer: str, text: str, timeout_seconds: float) -> SendReceipt:
        self.send_calls.append((peer, text, timeout_seconds))
        if not self._send_scripts:
            raise SessionClientError("no scripted send outcome")
        receipt, delay, error = self._send_scripts.pop(0)
        # The scripted pause models the blocking call's duration, so a
        # scripted failure settles after it just like a real refusal.
        if delay:
            time.sleep(delay)
        if error is not None:
            raise error
        if receipt is None:
            raise SessionClientPermanentError("scripted send refusal")
        return receipt


class FakeCommunityRoomClient:
    """Scripted double for one configured Community room client.

    Per-room scripted poll pages and send outcomes with injectable delays
    and failures, mirroring the account client's scripting surface. It
    performs no I/O and never imports ``session_python``.
    """

    def __init__(self, url: str, author: str) -> None:
        self.url = url
        self.author_id = author
        self.closes = 0
        self.poll_calls: list[tuple[int, float]] = []
        self.send_calls: list[tuple[str, float]] = []
        self._poll_scripts: list = []
        self._send_scripts: list = []

    def script_poll(
        self,
        posts: tuple = (),
        *,
        sequence: int = 0,
        skipped: int = 0,
        delay: float = 0.0,
        error: Exception | None = None,
    ) -> None:
        self._poll_scripts.append((posts, sequence, skipped, delay, error))

    def script_send(
        self,
        receipt=None,
        *,
        delay: float = 0.0,
        error: Exception | None = None,
    ) -> None:
        self._send_scripts.append((receipt, delay, error))

    def poll(self, after: int, timeout: float):
        from medre.adapters.session.community import CommunityBatch

        self.poll_calls.append((after, timeout))
        if not self._poll_scripts:
            return CommunityBatch(posts=(), sequence=after, skipped=0)
        posts, sequence, skipped, delay, error = self._poll_scripts.pop(0)
        if delay:
            time.sleep(delay)
        if error is not None:
            raise error
        return CommunityBatch(posts=tuple(posts), sequence=sequence, skipped=skipped)

    def send(self, text: str, timeout: float):
        from medre.adapters.session.protocols import (
            SessionClientAmbiguousSend,
            SessionClientPermanentError,
        )

        self.send_calls.append((text, timeout))
        if not self._send_scripts:
            raise SessionClientPermanentError("no scripted room send outcome")
        receipt, delay, error = self._send_scripts.pop(0)
        if delay:
            time.sleep(delay)
        if error is not None:
            raise error
        if receipt is None:
            raise SessionClientAmbiguousSend("scripted room acceptance is unknown")
        return receipt

    def close(self) -> None:
        self.closes += 1


def message(
    hash_: str,
    *,
    body: str = "hello",
    sender: str = PEER_ID,
    namespace: int = 0,
    timestamp_ms: int = 1765150000000,
    sync_target: str | None = None,
) -> InboundMessage:
    return InboundMessage(
        hash=hash_,
        namespace=namespace,
        timestamp_ms=timestamp_ms,
        sender=sender,
        body=body,
        sync_target=sync_target,
    )


def receipt(
    hash_: str = "sent-hash-1", timestamp_ms: int = 1765150001000
) -> SendReceipt:
    return SendReceipt(
        message_hash=hash_,
        sync_message_hash=hash_ + "-sync",
        timestamp_ms=timestamp_ms,
    )


def post(
    message_id: int,
    *,
    text: str = "room hello",
    author: str = ROOM_AUTHOR,
    posted_ms: int = 1765150002000,
):
    from medre.adapters.session.community import CommunityPost

    return CommunityPost(
        message_id=message_id, posted_ms=posted_ms, author=author, text=text
    )


def room_receipt(message_id: int = 41, posted_ms: int = 1765150003000):
    from medre.adapters.session.community import CommunityReceipt

    return CommunityReceipt(message_id=message_id, posted_ms=posted_ms)
