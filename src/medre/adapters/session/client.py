"""The ONLY module in this distribution that imports ``session_python``.

:class:`RealSessionClient` binds one SDK ``Session`` per client lifetime:
offline key derivation in ``open``, bounded swarm retrieval in ``poll``,
and the two store submissions of ``send``. Every error that crosses this
boundary is re-mapped to the protocol's typed, secret-free errors; SDK
exception text is never surfaced because it can carry wire details.

Cursor discipline: the SDK keeps retrieval cursors in memory on the
``Session`` object and silently advances them past records it failed to
parse, so this client owns the raw retrieval boundary. It submits the
retrieve request with the adapter-owned durable cursor and settles each
raw record in retrieval order itself, reporting only the settled PREFIX
of the window: the batch and its ``last_hash`` never extend past the
first record the client cannot decrypt or parse, so the adapter's
checkpoint can never skip content the swarm still holds.
"""

from __future__ import annotations

import binascii
import json
from typing import TYPE_CHECKING, Any

from medre.adapters.session.config import SessionConfig, parse_session_id
from medre.adapters.session.protocols import (
    InboundMessage,
    PollBatch,
    SendReceipt,
    SessionClient,
    SessionClientAmbiguousSend,
    SessionClientError,
    SessionClientPermanentError,
)

__all__ = ["RealSessionClient"]

if TYPE_CHECKING:
    from .community import CommunityClient


class _UnresolvedRecord(Exception):
    """Internal: one raw retrieval record could not be settled."""


class RealSessionClient(SessionClient):
    """Production client: one SDK ``Session`` per lifetime, blocking calls.

    The constructor is SDK-free; ``open`` imports the SDK, so this module
    is imported lazily by the transport's worker and never at registration.
    """

    def __init__(self, config: SessionConfig) -> None:
        self._config = config
        self._session: Any | None = None
        self._own: str | None = None

    # --- lifecycle --------------------------------------------------------

    def open(self) -> None:
        try:
            from session_python import Session

            self._session = Session(proxy=self._config.proxy or None)
            self._session.set_mnemonic(
                self._config.mnemonic, self._config.display_name or None
            )
            self._own = self._session.get_session_id()
        except (IndexError, ValueError):
            self.close()
            raise SessionClientPermanentError(
                "the account seed did not decode; check the Session mnemonic override"
            ) from None
        except Exception:
            self.close()
            raise SessionClientError("the Session client did not start") from None

    def close(self) -> None:
        session = self._session
        self._own = None
        if session is not None:
            self._session = None
            try:
                session.close()
            except Exception:
                pass

    def own_session_id(self) -> str:
        if self._own is None:
            raise SessionClientPermanentError("the Session client is not open")
        return self._own

    def raw_session(self) -> Any:
        """Inspect the underlying SDK session (audit and sdk-lane tests only)."""
        if self._session is None:
            raise SessionClientPermanentError("the Session client is not open")
        return self._session

    def community(self, invitation: str) -> CommunityClient:
        """Open a room client using the active account's offline-derived key.

        The caller owns the room client and closes it on the worker before
        releasing the account.
        """
        from .community import CommunityClient, CommunityRoom

        session = self._session
        if session is None or session.keys is None:
            raise SessionClientPermanentError("the Session client is not open")
        return CommunityClient(
            CommunityRoom.from_url(invitation),
            session.keys.signing_key,
            encode=self._encode_community_text,
            decode=self._decode_community_text,
            proxy=self._config.proxy,
        )

    def _encode_community_text(self, text: str, timestamp_ms: int) -> bytes:
        from session_python.crypto import add_message_padding
        from session_python.protobuf.signalservice_pb2 import Content

        content = Content()
        content.dataMessage.body = text
        content.dataMessage.timestamp = timestamp_ms
        if self._config.display_name:
            content.dataMessage.profile.displayName = self._config.display_name
        return add_message_padding(content.SerializeToString())

    @staticmethod
    def _decode_community_text(payload: bytes) -> str | None:
        from google.protobuf.message import DecodeError
        from session_python.crypto import remove_message_padding
        from session_python.protobuf.signalservice_pb2 import Content

        try:
            content = Content.FromString(remove_message_padding(payload))
        except (DecodeError, ValueError):
            # The caller verifies the author signature before decoding. An
            # unreadable post can be skipped without blocking later text.
            return None
        if not content.HasField("dataMessage") or not content.IsInitialized():
            return None
        message = content.dataMessage
        if (
            message.attachments
            or message.flags
            or message.expireTimer
            or content.expirationTimer
            or any(
                message.HasField(field)
                for field in (
                    "group",
                    "closedGroupControlMessage",
                    "openGroupInvitation",
                    "reaction",
                    "syncTarget",
                )
            )
        ):
            return None
        return message.body if message.body.strip() else None

    # --- retrieval ----------------------------------------------------------

    def poll(
        self, namespace: int, cursor_hash: str, timeout_seconds: float
    ) -> PollBatch:
        session = self._session
        if session is None:
            raise SessionClientPermanentError("the Session client is not open")
        try:
            from session_python.crypto import (
                decrypt_with_session_protocol,
                remove_message_padding,
            )
            from session_python.polling import get_snode_signature_params
            from session_python.protobuf.signalservice_pb2 import (
                Content,
                Envelope,
                WebSocketMessage,
            )
        except Exception:
            raise SessionClientError(
                "the Session retrieval machinery is unavailable"
            ) from None
        if not session.keys or not session.session_id:
            raise SessionClientPermanentError(
                "the Session client cannot retrieve with its current state"
            )

        with self._bounded_requests(timeout_seconds):
            try:
                signature = get_snode_signature_params(
                    session.keys, "retrieve", namespace
                )
            except Exception:
                raise SessionClientError(
                    "the Session retrieval could not be signed"
                ) from None
            subrequests = [
                {
                    "method": "retrieve",
                    "params": {
                        "pubkey": session.session_id,
                        "lastHash": cursor_hash,
                        "namespace": namespace,
                        "maxSize": -1,
                        "timestamp": signature["timestamp"],
                        "signature": signature["signature"],
                        "pubkey_ed25519": signature["pubkey_ed25519"],
                    },
                }
            ]
            try:
                swarm = session.get_our_swarm()
                host = swarm["ip"]
                port = int(swarm["port"])
                if not isinstance(host, str) or not host or not 1 <= port <= 65535:
                    raise ValueError("invalid storage node address")
                snode = {"public_ip": host, "storage_port": port}
                results = session.network.snode_batch_request(
                    snode=snode, requests_list=subrequests
                )
                records = self._retrieved_records(results)
            except Exception:
                # The pinned SDK caches both the selected node and the list
                # it draws from. Refresh selection on the next poll, keeping
                # the adapter's durable cursor intact.
                session.our_swarm = None
                session.swarms_cache.pop(session.session_id, None)
                raise SessionClientError(
                    "the Session swarm did not answer the retrieval"
                ) from None

        messages: list[InboundMessage] = []
        non_text = 0
        unresolved = 0
        last_hash: str | None = None
        for record in records:
            if not isinstance(record, dict):
                unresolved = 1
                break
            hash_ = record.get("hash")
            if not isinstance(hash_, str) or not hash_:
                unresolved = 1
                break
            try:
                settled = self._settle_record(
                    record,
                    namespace=namespace,
                    keys=session.keys,
                    decrypt=decrypt_with_session_protocol,
                    unpad=remove_message_padding,
                    content_cls=Content,
                    envelope_cls=Envelope,
                    request_cls=WebSocketMessage,
                )
            except _UnresolvedRecord:
                unresolved = 1
                break
            if isinstance(settled, InboundMessage):
                messages.append(settled)
            else:
                # Typing indicators, receipts, unsends and request
                # responses: settled observations, counted, never carried
                # as text; their hash still anchors the checkpoint.
                non_text += 1
            last_hash = hash_
        return PollBatch(
            messages=tuple(messages),
            last_hash=last_hash,
            non_text_count=non_text,
            unresolved_count=unresolved,
        )

    @staticmethod
    def _retrieved_records(results: Any) -> list[object]:
        """Distinguish a successful empty inbox from a bad retrieval response."""
        if isinstance(results, list) and len(results) == 1:
            result = results[0]
            if isinstance(result, dict) and result.get("code") == 200:
                body = result.get("body")
                if isinstance(body, str):
                    body = json.loads(body)
                if isinstance(body, dict) and isinstance(body.get("messages"), list):
                    return body["messages"]
        raise SessionClientError("the Session swarm returned an invalid retrieval")

    @staticmethod
    def _settle_record(
        record: dict,
        *,
        namespace: int,
        keys,
        decrypt,
        unpad,
        content_cls,
        envelope_cls,
        request_cls,
    ) -> InboundMessage | None:
        """Decrypt and classify one raw record in retrieval order.

        Returns the text :class:`InboundMessage`, or ``None`` for a settled
        non-text observation. Raises :class:`_UnresolvedRecord` when the
        record cannot be settled; the caller stops the prefix there.
        """
        data_b64 = record.get("data")
        if not data_b64:
            raise _UnresolvedRecord("no envelope data")
        try:
            parsed = request_cls.FromString(binascii.a2b_base64(data_b64))
            if parsed.type != request_cls.Type.REQUEST or not parsed.request.body:
                raise _UnresolvedRecord("not a message request")
            envelope = envelope_cls.FromString(parsed.request.body)
            if not envelope.content:
                raise _UnresolvedRecord("no envelope content")
            plaintext_padded, sender = decrypt(keys, envelope.content)
            content = content_cls.FromString(unpad(plaintext_padded))
        except _UnresolvedRecord:
            raise
        except Exception:
            raise _UnresolvedRecord("undecryptable") from None
        if content.HasField("dataMessage"):
            return InboundMessage(
                hash=record.get("hash"),
                namespace=namespace,
                timestamp_ms=envelope.timestamp,
                sender=sender,
                body=content.dataMessage.body,
                sync_target=content.dataMessage.syncTarget or None,
            )
        # Typing messages, unsends, read receipts, request responses and
        # any other content shape are settled non-text observations.
        return None

    # --- submission -----------------------------------------------------------

    def send(self, peer: str, text: str, timeout_seconds: float) -> SendReceipt:
        session = self._session
        if session is None:
            raise SessionClientPermanentError("the Session client is not open")
        try:
            parse_session_id(peer)
        except ValueError:
            raise SessionClientPermanentError(
                "the recipient Session ID is invalid"
            ) from None

        # The SDK reports success only after the recipient store and the
        # sender's sync copy. Track recipient acceptance at the RPC boundary.
        budget = self._Budget(session.network, timeout_seconds, recipient=peer)
        try:
            with budget:
                result = session.send_message(to=peer, text=text)
        except Exception:
            if budget.recipient_receipt is not None:
                return budget.recipient_receipt
            if budget.recipient_store_started:
                raise SessionClientAmbiguousSend(
                    "Session recipient store outcome is unknown"
                ) from None
            raise SessionClientError("Session could not prepare the send") from None

        receipt = budget.recipient_receipt
        if receipt is None:
            raise SessionClientAmbiguousSend(
                "Session recipient store outcome is unknown"
            )
        sync_hash = result.get("syncMessageHash") if isinstance(result, dict) else None
        return SendReceipt(
            message_hash=receipt.message_hash,
            sync_message_hash=sync_hash if isinstance(sync_hash, str) else None,
            timestamp_ms=receipt.timestamp_ms,
        )

    # --- request budget ---------------------------------------------------------

    class _Budget:
        """Bound every swarm request issued inside the block.

        The SDK's polling path issues its batch request with the default
        timeout while its store path hardcodes five seconds; this wrapper
        caps timeouts per batch request. Discovery and SDK failover can
        extend the total operation beyond this per-request limit.
        """

        def __init__(
            self, network: Any, budget: float, *, recipient: str | None = None
        ) -> None:
            self._network = network
            self._budget = budget
            self._original = network.snode_batch_request
            self._request = network.request
            self._recipient = recipient
            self.recipient_store_started = False
            self.recipient_receipt: SendReceipt | None = None

        def _store_params(self, requests_list: list[dict]) -> dict | None:
            # The pinned SDK submits one request per store RPC.
            if self._recipient is None or len(requests_list) != 1:
                return None
            request = requests_list[0]
            return request["params"] if request.get("method") == "store" else None

        @staticmethod
        def _store_hash(response: Any) -> str:
            item = response[0] if isinstance(response, list) and response else None
            body = (
                item.get("body")
                if isinstance(item, dict) and item.get("code") == 200
                else None
            )
            message_hash = body.get("hash") if isinstance(body, dict) else None
            if not isinstance(message_hash, str) or not message_hash:
                # SDK 1.0.5 only advances store failover on an exception.
                raise SessionClientError(
                    "Session store returned no usable acknowledgment"
                )
            return message_hash

        def __enter__(self) -> None:
            def request(method, url, json_data, headers=None, timeout: float = 10):
                return self._request(
                    method,
                    url,
                    json_data,
                    headers,
                    min(timeout, self._budget) if timeout is not None else self._budget,
                )

            def bounded(
                snode, requests_list, timeout: float = 10, method: str = "batch"
            ):
                effective = (
                    self._budget if timeout is None else min(timeout, self._budget)
                )
                store_params = self._store_params(requests_list)
                is_recipient_store = (
                    store_params is not None
                    and store_params["pubkey"] == self._recipient
                    and self.recipient_receipt is None
                )
                if is_recipient_store:
                    self.recipient_store_started = True
                response = self._original(
                    snode=snode,
                    requests_list=requests_list,
                    timeout=effective,
                    method=method,
                )
                if store_params is not None:
                    message_hash = self._store_hash(response)
                    if is_recipient_store:
                        self.recipient_receipt = SendReceipt(
                            message_hash, None, store_params["timestamp"]
                        )
                return response

            self._network.request = request
            self._network.snode_batch_request = bounded

        def __exit__(self, *exc_info) -> None:
            del self._network.request
            del self._network.snode_batch_request

    def _bounded_requests(self, budget: float) -> "RealSessionClient._Budget":
        if self._session is None:
            raise SessionClientPermanentError("the Session client is not open")
        return RealSessionClient._Budget(self._session.network, budget)
