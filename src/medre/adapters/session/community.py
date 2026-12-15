"""Blocking client for configured Session Community rooms.

The room records and invitation-URL parsing are SDK-free: importing this
module must never import ``requests`` or ``nacl``. The client's SDK
imports live inside its methods, which only run on the owned worker
thread where the SDK is installed.
"""

from __future__ import annotations

import ipaddress
import json
import math
import re
import secrets
import time
from base64 import b64decode, b64encode
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import blake2b, sha512
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from .config import TEXT_BYTES_LIMIT
from .protocols import (
    SessionClientAmbiguousSend,
    SessionClientError,
    SessionClientPermanentError,
)

if TYPE_CHECKING:
    from nacl.signing import SigningKey

_ROOM_PATH = re.compile(r"/([a-zA-Z0-9_-]{1,64})/?")
_SERVER_QUERY = re.compile(r"public_key=([0-9a-fA-F]{64})")
_COMMUNITY_AUTHOR = re.compile(r"(?:05|15|25)[0-9a-fA-F]{64}")
_BATCH_SIZE = 16
_MAX_TEXT_WIRE_BYTES = TEXT_BYTES_LIMIT + 1024
_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
# Base64 fits at most three decoded bytes per four bytes of the HTTP body.
_MAX_INBOUND_WIRE_BYTES = 3 * (_MAX_RESPONSE_BYTES // 4)
_MAX_ID = 2**63 - 1
_MAX_POSTED = 253402300799  # Last whole UTC second representable by datetime.


@dataclass(frozen=True, slots=True)
class CommunityRoom:
    """An origin and room bound to the server key in its invitation URL."""

    origin: str
    token: str
    server_key: bytes

    def __post_init__(self) -> None:
        try:
            if (
                re.fullmatch(r"[!-~]+", self.origin) is None
                or re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", self.token) is None
                or not isinstance(self.server_key, bytes)
                or len(self.server_key) != 32
            ):
                raise ValueError
            origin = urlsplit(self.origin)
            host = origin.hostname
            if (
                host is None
                or origin.username is not None
                or re.fullmatch(r"[a-zA-Z0-9.:-]+", host) is None
                or origin.port == 0
            ):
                raise ValueError
            hostname = f"[{host}]" if ":" in host else host
            authority = hostname if origin.port is None else f"{hostname}:{origin.port}"
            canonical_origin = f"{origin.scheme}://{authority}"
            if canonical_origin != self.origin.lower():
                raise ValueError
            if origin.scheme != "https" and not (
                origin.scheme == "http" and ipaddress.ip_address(host).is_loopback
            ):
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError(
                "invalid Community room origin, token, or server key"
            ) from None
        object.__setattr__(self, "origin", canonical_origin)
        object.__setattr__(self, "token", self.token.lower())

    @classmethod
    def from_url(cls, url: str) -> CommunityRoom:
        try:
            if re.fullmatch(r"[!-~]+", url) is None or "#" in url:
                raise ValueError
            parts = urlsplit(url)
            path = _ROOM_PATH.fullmatch(parts.path)
            query = _SERVER_QUERY.fullmatch(parts.query)
            if path is None or query is None:
                raise ValueError
            return cls(
                f"{parts.scheme}://{parts.netloc.lower()}",
                path[1].lower(),
                bytes.fromhex(query[1]),
            )
        except (TypeError, ValueError):
            raise ValueError(
                "expected a Community invitation URL with a room and public_key "
                "over HTTPS (HTTP is restricted to literal loopback addresses)"
            ) from None


@dataclass(frozen=True, slots=True)
class CommunityPost:
    message_id: int
    posted_ms: int
    author: str
    text: str


@dataclass(frozen=True, slots=True)
class CommunityBatch:
    posts: tuple[CommunityPost, ...]
    sequence: int
    skipped: int


@dataclass(frozen=True, slots=True)
class CommunityReceipt:
    """A room server accepted the post and assigned this native identity."""

    message_id: int
    posted_ms: int


class CommunityPostRefused(SessionClientError):
    """The room server declined submission with HTTP 429 before storing it.

    PySOGS uses this status for throttling and explicit moderation refusals.
    """


def _b64(value: bytes) -> str:
    return b64encode(value).decode("ascii")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate Community JSON key")
        result[key] = value
    return result


def _finite_float(value: str) -> float:
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("non-finite JSON number")
    return result


def _reject_constant(_value: str) -> object:
    raise ValueError("invalid Community JSON constant")


def _decode_response(data: bytes | bytearray) -> object:
    """Reject ambiguous protocol objects before interpreting a receipt or cursor."""
    return json.loads(
        data.decode("utf-8"),
        object_pairs_hook=_unique_object,
        parse_constant=_reject_constant,
        parse_float=_finite_float,
    )


def _wire_bytes(value: object, limit: int) -> bytes:
    if not isinstance(value, str) or not 0 < len(value) <= 4 * ((limit + 2) // 3):
        raise ValueError
    raw = b64decode(value + "=" * (-len(value) % 4), validate=True)
    if not 0 < len(raw) <= limit:
        raise ValueError
    return raw


def _id(value: object, *, minimum: int = 1) -> int:
    if type(value) is not int or not minimum <= value <= _MAX_ID:
        raise ValueError
    return value


def _posted(value: object) -> int:
    if type(value) not in (float, int) or not 0 <= value <= _MAX_POSTED:
        raise ValueError
    return int(value * 1000)


class _Blind15:
    """Domain-specific Ed25519 signatures for PySOGS, using libsodium scalars."""

    def __init__(self, identity: SigningKey, server_key: bytes) -> None:
        from nacl import bindings

        self._nonce_prefix = sha512(identity.encode()).digest()[32:]
        factor = bindings.crypto_core_ed25519_scalar_reduce(
            blake2b(server_key).digest()
        )
        private = identity.to_curve25519_private_key().encode()
        self._scalar = bindings.crypto_core_ed25519_scalar_mul(factor, private)
        self._public = bindings.crypto_scalarmult_ed25519_base_noclamp(self._scalar)

    @property
    def author(self) -> str:
        return "15" + self._public.hex()

    def sign(self, payload: bytes) -> bytes:
        from nacl import bindings

        # The nonce derivation includes the blinded public key to keep signing
        # domains separate when one identity posts to different servers.
        nonce = bindings.crypto_core_ed25519_scalar_reduce(
            sha512(self._nonce_prefix + self._public + payload).digest()
        )
        point = bindings.crypto_scalarmult_ed25519_base_noclamp(nonce)
        challenge = bindings.crypto_core_ed25519_scalar_reduce(
            sha512(point + self._public + payload).digest()
        )
        response = bindings.crypto_core_ed25519_scalar_add(
            nonce, bindings.crypto_core_ed25519_scalar_mul(challenge, self._scalar)
        )
        return point + response


class _UnexpectedStatus(Exception):
    def __init__(self, status: int) -> None:
        self.status = status


class CommunityClient:
    """One room client, owned by its caller for one blocking worker lifetime.

    Requests' timeout applies to connection and read inactivity. The caller
    owns its wall-clock deadline and must retain an in-flight worker until
    the blocking call settles.
    """

    def __init__(
        self,
        room: CommunityRoom,
        identity: SigningKey,
        *,
        encode: Callable[[str, int], bytes],
        decode: Callable[[bytes], str | None],
        proxy: str,
    ) -> None:
        import requests

        self._room = room
        self._key = _Blind15(identity, room.server_key)
        self._encode = encode
        self._decode = decode
        self._http = requests.Session()
        self._http.trust_env = False
        if proxy and room.origin.startswith("https://"):
            proxy = (
                proxy.replace("socks5://", "socks5h://", 1)
                if proxy.startswith("socks5://")
                else proxy
            )
            self._http.proxies = {"https": proxy}

    @property
    def room(self) -> CommunityRoom:
        return self._room

    @property
    def author(self) -> str:
        return self._key.author

    def close(self) -> None:
        self._http.close()

    def _request(
        self, method: str, path: str, body: bytes, expected: int, timeout: float
    ) -> object:
        import requests

        nonce = secrets.token_bytes(16)
        timestamp = str(int(time.time()))
        material = (
            self.room.server_key
            + nonce
            + timestamp.encode("ascii")
            + method.encode("ascii")
            + path.encode("ascii")
        )
        if body:
            material += blake2b(body).digest()
        headers = {
            "X-SOGS-Pubkey": self.author,
            "X-SOGS-Nonce": _b64(nonce),
            "X-SOGS-Timestamp": timestamp,
            "X-SOGS-Signature": _b64(self._key.sign(material)),
            "Accept-Encoding": "identity",
        }
        if body:
            headers["Content-Type"] = "application/json"
        url = self.room.origin + path
        request = self._http.prepare_request(
            requests.Request(method, url, data=body or None, headers=headers)
        )
        # Send one request without Requests' redirect preparation, which
        # can buffer a redirect response even when following is disabled.
        with self._http.get_adapter(url).send(
            request,
            timeout=timeout,
            stream=True,
            verify=True,
            proxies=self._http.proxies,
        ) as reply:
            if reply.status_code != expected:
                raise _UnexpectedStatus(reply.status_code)
            if reply.headers.get("Content-Encoding", "identity").lower() != "identity":
                raise ValueError("Community response must use identity encoding")
            data = bytearray()
            for part in reply.iter_content(8192):
                if len(data) + len(part) > _MAX_RESPONSE_BYTES:
                    raise ValueError
                data.extend(part)
            try:
                return _decode_response(data)
            except RecursionError:
                raise ValueError(
                    "Community response nesting exceeds JSON limits"
                ) from None

    def poll(self, after: int, timeout: float) -> CommunityBatch:
        """Read a strictly ordered update page; the caller owns its cursor."""
        import requests
        from nacl.exceptions import BadSignatureError

        try:
            sequence = _id(after, minimum=0)
            path = (
                f"/room/{self.room.token}/messages/since/{sequence}?limit={_BATCH_SIZE}"
            )
            rows = self._request("GET", path, b"", 200, timeout)
            if not isinstance(rows, list) or len(rows) > _BATCH_SIZE:
                raise ValueError
            posts = []
            skipped = 0
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError
                sequence = _id(row.get("seqno"), minimum=sequence + 1)
                message_id = _id(row.get("id"))
                post = self._post(message_id, row)
                if post is None:
                    skipped += 1
                else:
                    posts.append(post)
            return CommunityBatch(tuple(posts), sequence, skipped)
        except _UnexpectedStatus as exc:
            raise SessionClientError(
                f"Community poll returned HTTP {exc.status}"
            ) from None
        except (requests.RequestException, BadSignatureError, ValueError):
            raise SessionClientError(
                "Community poll returned no verifiable page"
            ) from None

    def _post(self, message_id: int, row: dict[str, object]) -> CommunityPost | None:
        from nacl.signing import VerifyKey

        # Never bridge moderator whispers or treat updates as fresh posts.
        if any(
            field in row
            for field in ("whisper", "whisper_to", "whisper_mods", "edited", "deleted")
        ):
            return None
        if "data" not in row and "reactions" in row:
            return None
        author = row.get("session_id")
        if not isinstance(author, str) or _COMMUNITY_AUTHOR.fullmatch(author) is None:
            raise ValueError
        author = author.lower()
        if author == self.author or author.startswith("05"):
            # Unblinded legacy posts require a separate XEd25519 verifier.
            return None
        payload = _wire_bytes(row.get("data"), _MAX_INBOUND_WIRE_BYTES)
        signature = _wire_bytes(row.get("signature"), 64)
        if len(signature) != 64:
            raise ValueError
        VerifyKey(bytes.fromhex(author[2:])).verify(payload, signature)
        if len(payload) > _MAX_TEXT_WIRE_BYTES:
            return None
        text = self._decode(payload)
        if text is None or len(text.encode("utf-8")) > TEXT_BYTES_LIMIT:
            return None
        return CommunityPost(message_id, _posted(row.get("posted")), author, text)

    def send(self, text: str, timeout: float) -> CommunityReceipt:
        """Submit one signed room post without replaying uncertain requests."""
        import requests

        try:
            if (
                not isinstance(text, str)
                or not text.strip()
                or len(text.encode("utf-8")) > TEXT_BYTES_LIMIT
            ):
                raise ValueError
            data = self._encode(text, time.time_ns() // 1_000_000)
            if len(data) > _MAX_TEXT_WIRE_BYTES:
                raise ValueError
        except ValueError:
            raise SessionClientPermanentError("invalid Community text body") from None
        signature = self._key.sign(data)
        body = json.dumps({"data": _b64(data), "signature": _b64(signature)}).encode(
            "ascii"
        )
        try:
            row = self._request(
                "POST", f"/room/{self.room.token}/message", body, 201, timeout
            )
            if (
                not isinstance(row, dict)
                or row.get("session_id") != self.author
                or _wire_bytes(row.get("data"), _MAX_TEXT_WIRE_BYTES) != data
                or _wire_bytes(row.get("signature"), 64) != signature
            ):
                raise ValueError
            filtered = row.get("filtered", False)
            if filtered is not True and filtered is not False:
                # The server's answer is not one this contract describes;
                # claiming acceptance would record evidence for a post the
                # room may have withheld.
                raise ValueError
            if filtered:
                raise SessionClientPermanentError(
                    "Community server withheld the post under room moderation"
                )
            return CommunityReceipt(_id(row.get("id")), _posted(row.get("posted")))
        except _UnexpectedStatus as exc:
            if exc.status == 429:
                raise CommunityPostRefused(
                    "Community server refused the post (HTTP 429)"
                ) from None
            if exc.status in {400, 401, 403, 404, 413, 422}:
                raise SessionClientPermanentError(
                    f"Community server refused the post (HTTP {exc.status})"
                ) from None
        except (requests.RequestException, ValueError):
            pass
        raise SessionClientAmbiguousSend("Community post acceptance is unknown")
