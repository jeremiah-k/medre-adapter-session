"""Session message identity and SDK-free canonical event mapping."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from medre.adapters.metadata import current_namespace, versioned_namespace
from medre.core.events.canonical import CanonicalEvent, NativeRef
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata, NativeMetadata

from .community import CommunityPost
from .config import SAMPLE_PEER, session_id_key
from .protocols import InboundMessage

SCHEMA_VERSION = 1


def namespace(data: dict[str, object]) -> dict[str, object]:
    return current_namespace(data, "session", SCHEMA_VERSION)


def versioned(data: dict[str, object]) -> dict[str, object]:
    return versioned_namespace(data, "session")


def attribution(
    data: dict[str, object], *, source_transport_id: str | None = None
) -> dict[str, str | None]:
    sender = namespace(data).get("sender")
    return {
        "source_sender_id": sender if isinstance(sender, str) else None,
        "source_sender_label": None,
    }


def timestamp_from_ms(timestamp_ms: int) -> datetime:
    """Convert one envelope millisecond timestamp to an aware UTC datetime."""
    seconds, milliseconds = divmod(int(timestamp_ms), 1000)
    return datetime.fromtimestamp(seconds, tz=UTC).replace(
        microsecond=milliseconds * 1000
    )


def message_event(
    adapter_id: str,
    *,
    peer: str,
    msg: InboundMessage,
    timestamp: datetime | None = None,
) -> CanonicalEvent:
    """Build one canonical text event from one swarm message.

    The event ID is derived from the swarm message hash — the stable native
    identity — so a redelivered message across a restart resolves to the
    same identity and durable admission dedupes it. The peer identity in
    the event ID, channel, and native ref is the lowercase Session ID key,
    so a case-only spelling edit in the allowlist cannot fork a durable
    identity and double-admit replayed messages. The peer Session ID is the
    conversation channel; the sender Session ID is the transport actor.
    """
    peer_key = session_id_key(peer)
    native: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "hash": msg.hash,
        "namespace": msg.namespace,
        "timestamp_ms": msg.timestamp_ms,
        "sender": msg.sender,
        "sync_target": msg.sync_target,
    }
    return CanonicalEvent(
        event_id=f"session:{adapter_id}:{peer_key}:{msg.hash}",
        event_kind=EventKind.MESSAGE_TEXT,
        schema_version=SCHEMA_VERSION,
        timestamp=timestamp or timestamp_from_ms(msg.timestamp_ms),
        source_adapter=adapter_id,
        source_transport_id=msg.sender,
        source_channel_id=peer_key,
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": msg.body},
        metadata=EventMetadata(native=NativeMetadata(data={"session": native})),
        source_native_ref=NativeRef(adapter_id, peer_key, msg.hash, None),
    )


def fake_event(adapter_id: str, text: str, timestamp: datetime) -> CanonicalEvent:
    return message_event(
        adapter_id,
        peer=SAMPLE_PEER,
        msg=InboundMessage(
            hash=uuid4().hex,
            namespace=0,
            timestamp_ms=int(timestamp.timestamp() * 1000),
            sender=SAMPLE_PEER,
            body=text,
        ),
        timestamp=timestamp,
    )


def community_event(
    adapter_id: str,
    *,
    room_key: str,
    room_url: str,
    post: CommunityPost,
    timestamp: datetime | None = None,
) -> CanonicalEvent:
    """Build one canonical text event from one verified Community post.

    The event ID is derived from the room-scoped server post ID — the
    stable native identity the room server assigns — so a re-retrieved
    page across a restart resolves to the same identity and durable
    admission dedupes it. The room URL is the conversation channel; the
    server-scoped blinded author ID is the transport actor.
    """
    native: dict[str, object] = {
        "schema_version": SCHEMA_VERSION,
        "room": room_url,
        "room_key": room_key,
        "post_id": post.message_id,
        "posted_ms": post.posted_ms,
        "author": post.author,
        "sender": post.author,
    }
    return CanonicalEvent(
        event_id=f"session:{adapter_id}:room:{room_key}:{post.message_id}",
        event_kind=EventKind.MESSAGE_TEXT,
        schema_version=SCHEMA_VERSION,
        timestamp=timestamp or timestamp_from_ms(post.posted_ms),
        source_adapter=adapter_id,
        source_transport_id=post.author,
        source_channel_id=room_url,
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"text": post.text},
        metadata=EventMetadata(native=NativeMetadata(data={"session": native})),
        source_native_ref=NativeRef(adapter_id, room_url, str(post.message_id), None),
    )
