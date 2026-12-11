"""SDK-free configuration and addressing for one Session bridge account."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any, Self, cast
from urllib.parse import urlsplit

from medre.config.errors import ConfigValidationError
from medre.config.model import GenericAdapterRuntimeConfig
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    validate_relay_prefix,
)

SAMPLE_PEER = "05" + "00" * 32

#: Session IDs are a 05-prefixed 32-byte public key in hex (66 characters).
SESSION_ID_PATTERN = re.compile(r"05[0-9a-fA-F]{64}\Z")
PROXY_PATTERN = re.compile(r"(?:socks5h?|http)://\S+")
#: The SDK pads in 160-byte blocks and declares no wire cap; the adapter
#: keeps its own conservative ceiling so a route cannot render unbounded text.
TEXT_BYTES_LIMIT = 65536
MAX_TEXT_BYTES_DEFAULT = 8192


def parse_session_id(value: object) -> str:
    """Validate one configured peer address, returning it unchanged.

    Configuration keeps the exact operator spelling; nothing normalizes
    identities here. Comparison uses :func:`session_id_key` (lowercase),
    so two spellings of the same ID can never alias past this key.
    """
    if not isinstance(value, str) or SESSION_ID_PATTERN.fullmatch(value) is None:
        raise ValueError(
            "expected a Session ID such as '05' followed by 64 hex characters"
        )
    return value


def session_id_key(value: str) -> str:
    """Lowercase key for allowlist and destination comparisons."""
    return value.lower()


def redact_proxy_url(url: str) -> str:
    """Startup-diagnostic form of a proxy URL without any userinfo.

    Credentials in the userinfo component never reach diagnostics; scheme,
    host and port are enough to recognize the deployment's network option.
    The configured value itself keeps the full URL for the client.
    """
    split = urlsplit(url)
    netloc = split.netloc
    if "@" in netloc:
        netloc = netloc.rsplit("@", 1)[1]
    return f"{split.scheme}://{netloc}"


def destination_validator(destination: Any) -> None:
    """Validate one ``session_id`` route destination address.

    Pure and SDK-free. The 66-character Session ID travels in the
    destination hash slot; names and extra metadata are rejected so a
    route can never point at an unnamed or decorated target.
    """
    kind = getattr(destination, "kind", None)
    if kind != "session_id":
        raise ValueError("Session destinations must use the 'session_id' kind")
    if getattr(destination, "destination_name", None) is not None:
        raise ValueError("Session destinations carry no destination_name")
    if getattr(destination, "metadata", None):
        raise ValueError("Session destinations carry no extra metadata")
    try:
        parse_session_id(destination.destination_hash)
    except ValueError:
        raise ValueError(
            "Session destinations need a destination_hash holding a valid Session ID"
        ) from None


def community_destination_validator(destination: Any) -> None:
    """Validate one ``community`` route destination address.

    Pure and SDK-free. The room invitation URL — with its explicit server
    public key — travels in the destination hash slot, exactly as the
    operator configures it under ``rooms``; names and extra metadata are
    rejected so a route can never point at an unnamed or decorated room.
    """
    kind = getattr(destination, "kind", None)
    if kind != "community":
        raise ValueError("Community destinations must use the 'community' kind")
    if getattr(destination, "destination_name", None) is not None:
        raise ValueError("Community destinations carry no destination_name")
    if getattr(destination, "metadata", None):
        raise ValueError("Community destinations carry no extra metadata")
    parse_community_room(destination.destination_hash)


def parse_community_room(url: object) -> str:
    """Validate one configured Community invitation URL, returning it unchanged.

    Configuration keeps the exact operator spelling; comparison uses
    :func:`community_room_key` over the parsed origin, token and server
    key, so two spellings of one room can never alias past this key.
    """
    if not isinstance(url, str):
        raise ValueError("expected a Community invitation URL string")
    from .community import CommunityRoom

    try:
        CommunityRoom.from_url(url)
    except ValueError:
        raise ValueError(
            "expected a Community invitation URL with a room token and an "
            "explicit public_key over HTTPS (HTTP only for literal loopback "
            "addresses), such as 'https://example.org/room?public_key=<64 hex>'"
        ) from None
    return url


def community_room_key(url: str) -> str:
    """Stable lowercase identity of one Community room.

    Origin, token and server key fold into one opaque string; it names the
    adapter's checkpoint stream and the canonical event ID namespace, so a
    server-key change or a token reuse on the same origin can never be
    mistaken for the same room.
    """
    from .community import CommunityRoom

    room = CommunityRoom.from_url(url)
    host = urlsplit(room.origin).hostname or ""
    host = host.replace(":", ".")  # IPv6 literals keep a flat key
    port = urlsplit(room.origin).port
    return f"{host}.{port}.{room.token}.{room.server_key.hex()}"


@dataclass(frozen=True, slots=True)
class SessionConfig:
    """Configuration for one Session bridge account with an explicit allowlist.

    One instance owns one Session identity (the account seed, ``mnemonic``)
    and serves exactly the allowlisted one-to-one peers and the configured
    Community rooms; no groups exist on the transport. The mnemonic is a
    total-identity secret: it is supplied through the
    ``MEDRE_ADAPTER__SESSION__MNEMONIC`` environment override, never
    logged, and never stored in plain configuration. ``rooms`` lists
    Community invitation URLs, each carrying its room token and an
    explicit server public key; plain HTTP is accepted only for literal
    loopback addresses (local qualification). ``proxy`` accepts
    ``socks5://`` (normalized to remote DNS resolution by the SDK),
    ``socks5h://`` or ``http://``; it is a network option, not the official
    onion-request routing design. ``origin_label`` is the platform-neutral
    source label other transports render for messages originating here.
    ``relay_prefix`` controls the outbound attribution prefix: unset
    (``None``, the default) selects the renderer-composed cross-transport
    attribution, an explicit empty string disables attribution, and any
    other string is a strict custom template.
    """

    adapter_id: str
    mnemonic: str = field(default="", repr=False)
    display_name: str = "MEDRE"
    peers: tuple[str, ...] = ()
    rooms: tuple[str, ...] = ()
    proxy: str = field(default="", repr=False)
    namespaces: tuple[int, ...] = (0, 2, 3, 4, 5)
    connect_timeout_seconds: float = 30.0
    poll_interval_seconds: float = 5.0
    poll_max_delay_seconds: float = 60.0
    poll_timeout_seconds: float = 30.0
    send_timeout_seconds: float = 30.0
    max_text_bytes: int = MAX_TEXT_BYTES_DEFAULT
    origin_label: str = ""
    relay_prefix: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        return cast(
            Self,
            SessionRuntimeConfig.from_dict(
                data.get("adapter_id", "session"), data
            ).config,
        )

    def validate_credentials(self) -> None:
        """Validate effective deployment credentials without logging their values."""
        if not self.mnemonic:
            raise RuntimeError(
                "Session requires the account seed mnemonic; supply it through "
                "the MEDRE_ADAPTER__SESSION__MNEMONIC environment override"
            )

    def validate(self) -> Self:
        # Types and shape only.  Credential presence is a deployment state,
        # not a config-shape fact: the account seed is normally an
        # environment override, so validation stays type- and shape-only
        # and the adapter refuses to start without the seed (exactly the
        # Telegram bot_token and IRC SASL password pattern).
        peers = self.peers
        rooms = self.rooms
        if not isinstance(peers, tuple) or not isinstance(rooms, tuple):
            raise ValueError("peers and rooms must be tuples of strings")
        if not peers and not rooms:
            raise ValueError(
                "peers must contain at least one Session ID, or rooms must "
                "contain at least one Community invitation URL"
            )
        seen_keys: dict[str, str] = {}
        for peer in peers:
            parse_session_id(peer)
            key = session_id_key(peer)
            if key in seen_keys:
                raise ValueError(
                    "peers contains the same Session ID twice: "
                    f"{seen_keys[key]} and {peer} both fold to {key}"
                )
            seen_keys[key] = peer
        seen_rooms: dict[str, str] = {}
        for room in rooms:
            parse_community_room(room)
            room_id = community_room_key(room)
            if room_id in seen_rooms:
                raise ValueError(
                    "rooms contains the same Community twice: "
                    f"{seen_rooms[room_id]} and {room} name one room"
                )
            seen_rooms[room_id] = room
        if isinstance(self.display_name, bool) or not isinstance(
            self.display_name, str
        ):
            raise ValueError("display_name must be a string")
        if not isinstance(self.mnemonic, str):
            raise ValueError("mnemonic must be a string")
        if not isinstance(self.proxy, str):
            raise ValueError("proxy must be a string")
        if self.proxy and not urlsplit(self.proxy).hostname:
            raise ValueError(
                "proxy must be a socks5://, socks5h:// or http:// URL with a "
                "proxy host"
            )
        if self.proxy and PROXY_PATTERN.fullmatch(self.proxy) is None:
            raise ValueError("proxy must be a socks5://, socks5h:// or http:// URL")
        namespaces = self.namespaces
        if not isinstance(namespaces, tuple) or not namespaces:
            raise ValueError("namespaces must contain at least one integer")
        seen_namespaces: set[int] = set()
        for namespace in namespaces:
            if (
                isinstance(namespace, bool)
                or type(namespace) is not int
                or namespace < 0
            ):
                raise ValueError("namespaces entries must be nonnegative integers")
            if namespace in seen_namespaces:
                raise ValueError("namespaces contains a namespace twice")
            seen_namespaces.add(namespace)
        for name in (
            "connect_timeout_seconds",
            "poll_interval_seconds",
            "poll_max_delay_seconds",
            "poll_timeout_seconds",
            "send_timeout_seconds",
        ):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name} must be a positive finite number")
        if self.poll_max_delay_seconds < self.poll_interval_seconds:
            raise ValueError(
                "poll_max_delay_seconds must not be below poll_interval_seconds"
            )
        if (
            type(self.max_text_bytes) is not int
            or not 50 <= self.max_text_bytes <= TEXT_BYTES_LIMIT
        ):
            raise ValueError(
                f"max_text_bytes must be an integer in 50..{TEXT_BYTES_LIMIT}"
            )
        if isinstance(self.origin_label, bool) or not isinstance(
            self.origin_label, str
        ):
            raise ValueError(
                f"origin_label must be a string, got {type(self.origin_label).__name__}"
            )
        if isinstance(self.relay_prefix, bool) or (
            self.relay_prefix is not None and not isinstance(self.relay_prefix, str)
        ):
            raise ValueError("relay_prefix must be a string or unset")
        try:
            validate_relay_prefix(
                self.relay_prefix, truncatable=TRUNCATABLE_RELAY_LABELS
            )
        except ValueError as exc:
            raise ValueError(str(exc)) from exc
        return self

    def is_allowed(self, peer: str) -> bool:
        """Whether a wire Session ID belongs to the configured peer allowlist."""
        try:
            key = session_id_key(peer)
        except AttributeError:
            return False
        return key in {session_id_key(address) for address in self.peers}

    def is_room(self, url: object) -> bool:
        """Whether a wire room address belongs to the configured rooms."""
        if not isinstance(url, str):
            return False
        try:
            wanted = community_room_key(url)
        except ValueError:
            return False
        return any(community_room_key(room) == wanted for room in self.rooms)

    def configured_room_spelling(self, url: str) -> str:
        """The configured spelling of a wire room address, or the wire form."""
        try:
            wanted = community_room_key(url)
        except ValueError:
            return url
        for room in self.rooms:
            if community_room_key(room) == wanted:
                return room
        return url

    def startup_info(self) -> dict[str, Any]:
        """Facts this adapter already holds, for core's startup block.

        Pure read of configured state and local package metadata; the only
        lookup is the installed session-python distribution version, omitted
        when the SDK is absent (fake-only environments). Facts that are not
        held are omitted rather than probed: startup info never gates or
        delays the session, and it never includes the account seed.
        """
        try:
            import importlib.metadata

            sdk_version = importlib.metadata.version("session-python")
        except importlib.metadata.PackageNotFoundError:  # pragma: no cover
            sdk_version = None
        rows: list[list[dict[str, Any]]] = [
            [
                {"name": "display_name", "value": self.display_name},
                {"name": "peers", "value": ", ".join(self.peers)},
                {"name": "rooms", "value": ", ".join(self.rooms)},
            ],
        ]
        if self.proxy:
            rows[0].append({"name": "proxy", "value": redact_proxy_url(self.proxy)})
        if sdk_version:
            rows[0].append(
                {
                    "name": "session_python_version",
                    "value": sdk_version,
                    "label": "session-python",
                }
            )
        return {"rows": rows}


@dataclass(frozen=True)
class SessionRuntimeConfig(GenericAdapterRuntimeConfig):
    """Runtime wrapper that keeps the account seed out of configuration.

    The seed reaches the adapter only through the
    ``MEDRE_ADAPTER__SESSION__MNEMONIC`` environment override, which core
    applies after loading. A ``mnemonic`` key in a Session YAML block is a
    total-identity secret in plain configuration, so the boundary refuses
    it at load time instead of silently accepting the documented-as-off
    shape. The dataclass fields stay identical to the generic wrapper, so
    core's environment override machinery can rebuild it unchanged.
    """

    @classmethod
    def from_dict(cls, instance_name: str, data: dict[str, Any]) -> Self:
        if isinstance(data, dict) and "mnemonic" in data:
            raise ConfigValidationError(
                "the account seed must be supplied through the "
                "MEDRE_ADAPTER__SESSION__MNEMONIC environment override, "
                "never as a configuration key",
                transport="session",
                section_path=f"adapters.session.{instance_name}",
            )
        return cast(
            Self,
            GenericAdapterRuntimeConfig.from_transport_dict(
                instance_name,
                data,
                transport="session",
                config_cls=SessionConfig,
            ),
        )
