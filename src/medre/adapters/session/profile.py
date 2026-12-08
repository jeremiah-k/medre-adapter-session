"""Capability declaration shared by real and fake Session instances.

The prototype carries plain text to allowlisted one-to-one peers and
nothing else: the swarm stores messages for later retrieval (a transport
fact), every richer surface stays off. Native identity encryption never
implies secrecy across a bridge, and the direct-transport posture makes no
anonymity claim, so ``identity_encryption`` stays ``False``.
"""

from importlib.metadata import version

from medre.core.contracts import AdapterCapabilities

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
    max_text_bytes=None,
    max_text_chars=None,
    threads="unsupported",
    typing=False,
)
