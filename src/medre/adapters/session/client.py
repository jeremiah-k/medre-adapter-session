"""The ONLY module in this distribution that imports ``session_python``.

:class:`RealSessionClient` binds one SDK ``Session`` per client lifetime:
offline key derivation in ``open``, bounded swarm retrieval in ``poll``,
and the two store submissions of ``send``. Every error that crosses this
boundary is re-mapped to the protocol's typed, secret-free errors; SDK
exception text is never surfaced because it can carry wire details.

Cursor discipline: the SDK keeps retrieval cursors in memory on the
``Session`` object and advances them past messages it failed to parse.
This client overwrites ``Session.last_hashes`` with the adapter-owned
durable cursor before every poll and reports the batch head as the last
message the adapter can OBSERVE, never the SDK's internal value, so the
adapter's checkpoint can never skip content the swarm still holds.
"""

from __future__ import annotations

from typing import Any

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

            session = Session(proxy=self._config.proxy or None)
            session.set_mnemonic(
                self._config.mnemonic, self._config.display_name or None
            )
        except ValueError:
            raise SessionClientPermanentError(
                "the account seed did not decode; check "
                "MEDRE_ADAPTER__SESSION__MNEMONIC"
            ) from None
        except Exception:
            raise SessionClientError("the Session client did not start") from None
        self._session = session
        self._own = session.get_session_id()

    def close(self) -> None:
        session = self._session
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

    # --- retrieval ----------------------------------------------------------

    def poll(
        self, namespace: int, cursor_hash: str, timeout_seconds: float
    ) -> PollBatch:
        session = self._session
        if session is None:
            raise SessionClientPermanentError("the Session client is not open")
        # Adapter-owned cursors: the SDK never carries cursor state across
        # calls; its in-memory value is overwritten with the durable one.
        session.last_hashes[namespace] = cursor_hash
        try:
            from session_python.polling import Poller

            with self._bounded_requests(timeout_seconds):
                batch = Poller(session, [namespace]).poll()
        except ValueError:
            raise SessionClientPermanentError(
                "the Session client cannot retrieve with its current state"
            ) from None
        except SessionClientError:
            raise
        except Exception:
            raise SessionClientError(
                "the Session swarm did not answer the retrieval"
            ) from None
        messages: list[InboundMessage] = []
        non_text = 0
        for raw in batch:
            if raw.get("namespace") != namespace:
                continue
            if raw.get("type") != "data" or raw.get("body") is None:
                # Typing indicators, receipts, unsends and request
                # responses: observed, counted, never carried as text.
                non_text += 1
                continue
            messages.append(
                InboundMessage(
                    hash=raw["hash"],
                    namespace=namespace,
                    timestamp_ms=raw.get("timestamp", 0),
                    sender=raw.get("from", ""),
                    body=raw.get("body", ""),
                    sync_target=raw.get("syncTarget"),
                )
            )
        last_hash = messages[-1].hash if messages else None
        return PollBatch(
            messages=tuple(messages), last_hash=last_hash, non_text_count=non_text
        )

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
            def bounded(snode, requests_list, timeout: int = 10, method: str = "batch"):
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
                    timeout=max(1, int(effective)),
                    method=method,
                )
                if store_params is not None:
                    message_hash = self._store_hash(response)
                    if is_recipient_store:
                        self.recipient_receipt = SendReceipt(
                            message_hash, None, store_params["timestamp"]
                        )
                return response

            self._network.snode_batch_request = bounded

        def __exit__(self, *exc_info) -> None:
            try:
                delattr(self._network, "snode_batch_request")
            except AttributeError:
                self._network.snode_batch_request = self._original

    def _bounded_requests(self, budget: float) -> "RealSessionClient._Budget":
        if self._session is None:
            raise SessionClientPermanentError("the Session client is not open")
        return RealSessionClient._Budget(self._session.network, budget)
