"""Offline SOGS HTTP contract tests with independent signature verification."""

from __future__ import annotations

import json
from base64 import b64decode, b64encode
from hashlib import blake2b
from io import BytesIO

import pytest

from medre.adapters.session.client import RealSessionClient
from medre.adapters.session.config import SessionConfig
from medre.adapters.session.protocols import (
    SessionClientAmbiguousSend,
    SessionClientError,
    SessionClientPermanentError,
)

pytestmark = pytest.mark.sdk

SERVER = "6a32c7b491f4199dd1260a4cc60ae51c6bd71dad939cc521e738409f53f943be"
ROOM = f"https://sogs.example.org/general?public_key={SERVER}"
# Public deterministic test vector from session-pysogs tests/test_blinding.py.
SEED = "880adf5164a79bce71f7387fbc2cb2693c0bf0ab4cb42bf1edafddade7527a66"
BLINDED_ID = "15cef185d46b60a548641bd8c5baa4b7cf90b7da8e883c0ac774c703d249086479"


@pytest.fixture
def room_client(monkeypatch):
    from nacl.signing import SigningKey
    from session_python import Session
    from session_python.crypto import SessionKeys

    def derive_test_identity(self, mnemonic, display_name):
        self.keys = SessionKeys(mnemonic)
        self.session_id = self.keys.x25519.public_key.hex()
        assert isinstance(self.keys.signing_key, SigningKey)

    monkeypatch.setattr(Session, "set_mnemonic", derive_test_identity)
    client = RealSessionClient(
        SessionConfig(adapter_id="community", mnemonic=SEED, display_name="Test bridge")
    )
    client.open()
    room = client.community(ROOM)
    try:
        yield room
    finally:
        room.close()
        client.close()


def test_invitation_requires_an_explicit_key_and_safe_authority():
    from medre.adapters.session.community import CommunityRoom

    assert CommunityRoom.from_url(ROOM).token == "general"
    assert CommunityRoom.from_url(ROOM).server_key == bytes.fromhex(SERVER)
    assert (
        CommunityRoom.from_url(f"http://[::1]:8080/GENERAL/?public_key={SERVER}").origin
        == "http://[::1]:8080"
    )
    for invitation in (
        ROOM.replace("https://", "http://"),
        ROOM.replace("sogs.example.org", "user:secret@sogs.example.org"),
        ROOM.replace("sogs.example.org", "sogs.example.org:0"),
        ROOM.replace("/general", "/a/../general"),
        ROOM.replace("/general", "/gen%65ral"),
        ROOM.replace("/general", "/gen\teral"),
        ROOM.replace(SERVER, "abc"),
        ROOM + f"&public_key={SERVER}",
        ROOM + "#",
    ):
        with pytest.raises(ValueError, match="Community invitation URL"):
            CommunityRoom.from_url(invitation)


@pytest.mark.parametrize(
    ("origin", "token", "key"),
    [
        ("http://sogs.example.org", "general", SERVER),
        ("https://sogs.example.org/path", "general", SERVER),
        ("https://sogs.example.org", "general?override=1", SERVER),
        ("https://sogs.example.org", "general", ""),
    ],
)
def test_direct_room_construction_validates_all_address_fields(origin, token, key):
    from medre.adapters.session.community import CommunityRoom

    with pytest.raises(ValueError, match="invalid Community room"):
        CommunityRoom(origin, token, bytes.fromhex(key))


def _response(status, value):
    from requests import Response

    response = Response()
    response.status_code = status
    response.raw = BytesIO(json.dumps(value).encode())
    return response


def _post(
    message_id,
    sequence,
    text="Café",
    *,
    marker="15",
    change_signature=False,
    payload=None,
    **extra,
):
    from nacl.signing import SigningKey
    from session_python.crypto import add_message_padding
    from session_python.protobuf.signalservice_pb2 import Content

    peer = SigningKey(b"x" * 32)
    if payload is None:
        content = Content()
        content.dataMessage.body = text
        payload = add_message_padding(content.SerializeToString())
    data = payload
    signature = peer.sign(data).signature
    if change_signature:
        signature = bytes([signature[0] ^ 1]) + signature[1:]
    return {
        "id": message_id,
        "seqno": sequence,
        "posted": 100.123,
        "session_id": marker + peer.verify_key.encode().hex(),
        "data": b64encode(data).decode(),
        "signature": b64encode(signature).decode(),
        **extra,
    }


def test_signed_post_echo_and_polled_update_order(room_client, monkeypatch):
    from nacl.signing import VerifyKey
    from session_python.crypto import remove_message_padding
    from session_python.protobuf.signalservice_pb2 import Content

    assert room_client.author == BLINDED_ID
    nonces = set()
    seen = []

    def send(request, **kwargs):
        assert request.url.startswith("https://sogs.example.org/room/general/")
        assert kwargs["verify"] is True
        assert kwargs["timeout"] == 0.5
        assert kwargs["stream"] is True
        header = request.headers
        assert header["X-SOGS-Pubkey"] == BLINDED_ID
        nonce = b64decode(header["X-SOGS-Nonce"], validate=True)
        assert len(nonce) == 16 and nonce not in nonces
        nonces.add(nonce)
        path = request.path_url
        body = request.body
        content_hash = blake2b(body).digest() if body else b""
        verify_key = VerifyKey(bytes.fromhex(BLINDED_ID[2:]))
        verify_key.verify(
            b"".join(
                (
                    bytes.fromhex(SERVER),
                    nonce,
                    header["X-SOGS-Timestamp"].encode(),
                    request.method.encode(),
                    path.encode(),
                    content_hash,
                )
            ),
            b64decode(header["X-SOGS-Signature"], validate=True),
        )
        seen.append(request.method)
        if request.method == "POST":
            assert path == "/room/general/message"
            value = json.loads(body)
            data = b64decode(value["data"], validate=True)
            verify_key.verify(data, b64decode(value["signature"], validate=True))
            decoded = Content.FromString(remove_message_padding(data))
            assert decoded.dataMessage.body == "Olá 🌐"
            assert decoded.dataMessage.timestamp > 0
            assert decoded.dataMessage.profile.displayName == "Test bridge"
            return _response(
                201, dict(value, session_id=BLINDED_ID, id=8, posted=100.123)
            )
        assert path == "/room/general/messages/since/16?limit=16"
        return _response(
            200,
            [
                _post(7, 17, whisper=True),
                {"id": 8, "seqno": 18, "session_id": BLINDED_ID},
                _post(3, 19, edited=100.0),
                {"id": 9, "seqno": 20, "deleted": True, "data": None},
                _post(10, 21, marker="05"),
                _post(11, 23, marker="25"),
            ],
        )

    monkeypatch.setattr(room_client._http.get_adapter("https://"), "send", send)
    receipt = room_client.send("Olá 🌐", 0.5)
    assert (receipt.message_id, receipt.posted_ms) == (8, 100123)
    batch = room_client.poll(16, 0.5)
    assert batch.sequence == 23
    assert batch.skipped == 5
    assert [(post.message_id, post.text) for post in batch.posts] == [(11, "Café")]
    assert seen == ["POST", "GET"]


@pytest.mark.parametrize(
    "case", ["sequence-tie", "tampered-content", "invalid-time", "boolean-sequence"]
)
def test_poll_does_not_return_an_unverified_checkpoint(room_client, monkeypatch, case):
    rows = {
        "sequence-tie": lambda: [_post(1, 3), _post(2, 3)],
        "tampered-content": lambda: [_post(1, 3), _post(2, 4, change_signature=True)],
        "invalid-time": lambda: [_post(1, 3, posted="yesterday")],
        "boolean-sequence": lambda: [_post(1, True)],
    }[case]()
    adapter = room_client._http.get_adapter("https://")
    monkeypatch.setattr(adapter, "send", lambda *a, **k: _response(200, rows))
    with pytest.raises(SessionClientError, match="no verifiable page"):
        room_client.poll(2, 0.5)


def test_poll_skips_only_verified_unsupported_payloads(room_client, monkeypatch):
    from session_python.crypto import add_message_padding
    from session_python.protobuf.signalservice_pb2 import Content

    invitation = Content()
    invitation.dataMessage.body = "Invitation"
    invitation.dataMessage.openGroupInvitation.url = ROOM
    invitation.dataMessage.openGroupInvitation.name = "Another room"
    rows = [
        _post(1, 1, payload=b"\xff\x80"),
        _post(2, 2, payload=add_message_padding(invitation.SerializeToString())),
        _post(3, 3, "x" * (70 * 1024)),
        _post(4, 4, "Ordinary text"),
    ]
    adapter = room_client._http.get_adapter("https://")
    monkeypatch.setattr(adapter, "send", lambda *a, **k: _response(200, rows))
    batch = room_client.poll(0, 0.5)
    assert batch.skipped == 3 and batch.sequence == 4
    assert [(post.message_id, post.text) for post in batch.posts] == [
        (4, "Ordinary text")
    ]

    rows[2] = _post(3, 3, "x" * (70 * 1024), change_signature=True)
    with pytest.raises(SessionClientError, match="no verifiable page"):
        room_client.poll(0, 0.5)


def test_rate_limit_is_a_known_refusal_without_resubmission(room_client, monkeypatch):
    from medre.adapters.session.community import CommunityPostRefused

    calls = []

    def send(request, **kwargs):
        calls.append(request.method)
        return _response(429, "Rate limited")

    monkeypatch.setattr(room_client._http.get_adapter("https://"), "send", send)
    with pytest.raises(CommunityPostRefused, match="HTTP 429"):
        room_client.send("test", 0.5)
    assert calls == ["POST"]


@pytest.mark.parametrize(
    ("status", "result", "error"),
    [
        (403, None, SessionClientPermanentError),
        (307, None, SessionClientAmbiguousSend),
        (503, None, SessionClientAmbiguousSend),
        (201, {"id": 1}, SessionClientAmbiguousSend),
        (201, {"id": 1, "filtered": True}, SessionClientPermanentError),
        (201, {"id": 1, "filtered": "false"}, SessionClientAmbiguousSend),
    ],
)
def test_send_distinguishes_room_refusals_from_unknown_acceptance(
    room_client, monkeypatch, status, result, error
):
    calls = []

    def send(request, **kwargs):
        calls.append(request.url)
        if status == 201 and result.get("filtered"):
            result.update(json.loads(request.body), session_id=BLINDED_ID, posted=1)
        return _response(status, result)

    monkeypatch.setattr(room_client._http.get_adapter("https://"), "send", send)
    with pytest.raises(error):
        room_client.send("test", 0.5)
    assert calls == ["https://sogs.example.org/room/general/message"]


def test_oversize_http_reply_cannot_advance_the_cursor(room_client, monkeypatch):
    from medre.adapters.session import community

    monkeypatch.setattr(community, "_MAX_RESPONSE_BYTES", 16)
    adapter = room_client._http.get_adapter("https://")
    monkeypatch.setattr(adapter, "send", lambda *a, **k: _response(200, "a" * 40))
    with pytest.raises(SessionClientError, match="no verifiable page"):
        room_client.poll(0, 0.5)


def test_rejects_encoded_replies_before_reading(room_client, monkeypatch):
    from requests import Response

    response = Response()
    response.status_code = 200
    response.headers["Content-Encoding"] = "gzip"
    close = []
    monkeypatch.setattr(response, "close", lambda: close.append(True))
    adapter = room_client._http.get_adapter("https://")
    monkeypatch.setattr(adapter, "send", lambda *a, **k: response)
    with pytest.raises(SessionClientError, match="no verifiable page"):
        room_client.poll(0, 0.5)
    assert close == [True]
