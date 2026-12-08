"""Offline fake swarm for the pinned ``session-python`` SDK tier.

Monkeypatches ``session_python.network.SessionNetwork`` so the REAL client
and the REAL polling/decryption path run end to end without any network:
seed fetch, swarm lookup, store and retrieve are served from in-memory
state. Stored bytes round-trip byte-exactly, so a peer identity encrypting
with the SDK's own Session protocol produces messages the bridge identity
decrypts through the production code path. Nothing here contacts Session;
both identities are locally derived from fixed test seeds.
"""

from __future__ import annotations

import base64


class FakeSwarm:
    """In-memory storage-server double installed per test via monkeypatch."""

    def __init__(self) -> None:
        # pubkey -> namespace -> list of {"hash", "data"} in stored order
        self.inboxes: dict[str, dict[int, list[dict]]] = {}
        self.requests: list[tuple[str, dict, int]] = []
        self.stored: list[dict] = []

    # --- fixtures -------------------------------------------------------

    def deposit_garbage(
        self, pubkey: str, namespace: int = 0, hash_: str = "bad"
    ) -> None:
        """Store an undecryptable message, the SDK's silent-skip case."""
        inbox = self.inboxes.setdefault(pubkey, {})
        inbox.setdefault(namespace, []).append(
            {"hash": hash_, "data": base64.b64encode(b"not-a-protobuf").decode()}
        )

    # --- installation -----------------------------------------------------

    def install(self, monkeypatch) -> None:
        # Plain wrapper functions, never bound methods: a bound method
        # stored as a class attribute skips instance binding and would
        # miss the ``network_self`` argument.
        swarm = self

        def seeds(network_self):
            return _fake_seeds(network_self)

        def batch(network_self, snode, requests_list, timeout=10, method="batch"):
            return swarm._batch_request(
                network_self, snode, requests_list, timeout=timeout, method=method
            )

        monkeypatch.setattr(
            "session_python.network.SessionNetwork.get_snodes_from_seeds", seeds
        )
        monkeypatch.setattr(
            "session_python.network.SessionNetwork.snode_batch_request", batch
        )

    # --- request handling ---------------------------------------------------

    def _batch_request(
        self, network_self, snode, requests_list, timeout=10, method="batch"
    ):
        results = []
        for sub in requests_list:
            name = sub["method"]
            params = sub.get("params", {})
            self.requests.append((name, params, timeout))
            if name == "get_swarm":
                results.append(
                    {"code": 200, "body": {"snodes": [{"ip": "10.0.0.2", "port": 443}]}}
                )
            elif name == "store":
                results.append(self._store(params))
            elif name == "retrieve":
                results.append(self._retrieve(params))
            else:  # pragma: no cover - the fake only serves these methods
                raise AssertionError(f"unexpected request method {name}")
        return results

    def _store(self, params: dict) -> dict:
        recipient = params["pubkey"]
        namespace = params.get("namespace", 0)
        hash_ = f"stored-{len(self.stored)}"
        inbox = self.inboxes.setdefault(recipient, {})
        inbox.setdefault(namespace, []).append({"hash": hash_, "data": params["data"]})
        self.stored.append({**params, "hash": hash_})
        return {"code": 200, "body": {"hash": hash_}}

    def _retrieve(self, params: dict) -> dict:
        pubkey = params["pubkey"]
        namespace = params.get("namespace", 0)
        last_hash = params.get("lastHash", "")
        inbox = self.inboxes.get(pubkey, {})
        messages = inbox.get(namespace, [])
        if last_hash:
            for index, item in enumerate(messages):
                if item["hash"] == last_hash:
                    messages = messages[index + 1 :]
                    break
        return {
            "code": 200,
            "body": {"messages": [dict(item) for item in messages]},
        }


def _fake_seeds(network_self) -> list[dict]:
    return [{"public_ip": "10.0.0.1", "storage_port": 443}]
