"""Default peer-only Session profile and effective per-instance capabilities.

Configured Community rooms support signed text; richer message features
remain unsupported. Swarm storage and room acceptance are service facts,
not recipient delivery evidence or a promise of bridge confidentiality.
"""

from __future__ import annotations

from dataclasses import replace
from importlib.metadata import version
from typing import TYPE_CHECKING

from medre.core.contracts import AdapterCapabilities

from .config import MAX_TEXT_BYTES_DEFAULT

if TYPE_CHECKING:
    from .config import SessionConfig

VERSION = version("medre-adapter-session")
CAPABILITIES = AdapterCapabilities(
    text=True,
    title=False,
    replies="unsupported",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    attachments=False,
    metadata_fields=False,
    store_and_forward=True,
    direct_messages=True,
    channels=False,
    identity_encryption=False,
    presence=False,
    topic_rooms=False,
    mesh_routing=False,
    priority_delivery=False,
    max_text_bytes=MAX_TEXT_BYTES_DEFAULT,
    max_text_chars=None,
    threads="unsupported",
    typing=False,
)


def capabilities_for(config: SessionConfig) -> AdapterCapabilities:
    """Describe only the configured conversation kinds and effective byte bound."""
    return replace(
        CAPABILITIES,
        direct_messages=bool(config.peers),
        channels=bool(config.rooms),
        topic_rooms=bool(config.rooms),
        max_text_bytes=config.max_text_bytes,
    )
