"""One Session bridge account: the dedicated SDK worker and its poll loop.

The public surface below is frozen: the client set and the adapter code
against these names. The session never imports ``session_python``; it owns
the lifecycle state machine and drives one
:class:`~medre.adapters.session.protocols.SessionClient` from exactly one
worker thread, because the SDK has no thread safety and every SDK call
blocks.

Ownership rules this module enforces:

* Every SDK call (open, poll, send) runs on the single worker thread; the
  asyncio side only submits jobs and awaits settled futures.
* One poll is bounded twice: the client receives ``poll_timeout_seconds``
  as its request budget, and a loop-side watcher classifies a poll that
  outlives that budget plus a grace window as stalled. A stalled poll
  never blocks admission forever, and the worker stays owned and usable.
* A send whose wait ends before the submission settled is classified as
  ambiguous, never as cancelled: cancelling the wait cannot cancel the
  in-flight blocking request, so the transport retains the worker until
  the job finishes and reports the settled receipt through
  :class:`~medre.adapters.session.protocols.SendCancelled`.
* ``stop`` retains ownership of a worker that is still inside an SDK call:
  it raises rather than pretending the worker finished, and a later stop
  joins the settled worker and closes the client.
"""

from __future__ import annotations

import asyncio
import logging
import queue
import random
import threading
from collections.abc import Awaitable, Callable
from enum import Enum
from typing import TYPE_CHECKING

from medre.core.contracts.adapter import AdapterPermanentError, AdapterSendError

from medre.adapters.session.config import SessionConfig
from medre.adapters.session.protocols import (
    PollBatch,
    SendCancelled,
    SendReceipt,
    SessionClient,
    SessionClientAmbiguousSend,
    SessionClientError,
    SessionClientPermanentError,
    validate_stop_timeout,
)

if TYPE_CHECKING:
    from .community import CommunityReceipt

_logger = logging.getLogger(__name__)

#: Raised when a send wait ended while the submission was still in flight.
#: The wording names the honest classification: the outcome is unknown and
#: the attempt is not retried, because the first submission may still land.
AMBIGUOUS_SEND_WORDING = (
    "Session send is ambiguous: the wait ended before the blocking "
    "submission settled, the request may still have reached the transport, "
    "and the attempt is not retried"
)

#: Raised when the transport stopped before the worker reached a queued
#: submission: nothing was sent, so the outcome is retryable, not
#: ambiguous.
NOT_SUBMITTED_SEND_WORDING = (
    "Session send was not submitted: the transport stopped before the "
    "worker reached the queued submission"
)

_QUEUE_POLL_SECONDS = 0.05
_SLEEP_SLICE_SECONDS = 0.1


class _Phase(Enum):
    """Transport lifecycle; health is a separate native observation."""

    NEW = "new"
    STARTING = "starting"
    ACTIVE = "active"
    STOPPING = "stopping"
    STOPPED = "stopped"
    ABANDONED = "abandoned"


_PHASE_TRANSITIONS: dict[_Phase, frozenset[_Phase]] = {
    _Phase.NEW: frozenset({_Phase.STARTING, _Phase.STOPPING}),
    _Phase.STARTING: frozenset({_Phase.ACTIVE, _Phase.STOPPING}),
    _Phase.ACTIVE: frozenset({_Phase.STOPPING}),
    _Phase.STOPPING: frozenset({_Phase.STOPPED, _Phase.ABANDONED}),
    _Phase.STOPPED: frozenset({_Phase.STOPPING}),
    _Phase.ABANDONED: frozenset({_Phase.STOPPING}),
}


class _WorkerRetired(BaseException):
    """Internal: the job was dropped because a stop retired the worker."""


class _SendNotSubmitted(SessionClientError):
    """Internal: a send job retired before it reached the client."""


class _Job:
    """One unit of serialized SDK work for the worker thread.

    Claim and expiry are mutually exclusive: the worker claims a job when
    it dequeues it, and a caller that gave up on its wait expires it only
    if the worker has not claimed it yet. An expired job never starts, so
    a submission or poll whose caller already gave up cannot run later.
    """

    __slots__ = (
        "kind",
        "args",
        "future",
        "submitted_at",
        "_lock",
        "claimed",
        "expired",
        "abandoned",
    )

    def __init__(self, kind: str, args: tuple) -> None:
        self.kind = kind
        self.args = args
        self.future: asyncio.Future | None = None
        self.submitted_at = 0.0
        self._lock = threading.Lock()
        self.claimed = False
        self.expired = False
        # Loop-thread only: the last reader gave up on this job, so its
        # settled outcome is consumed instead of parked on the future.
        self.abandoned = False

    def claim(self) -> bool:
        with self._lock:
            if self.expired:
                return False
            self.claimed = True
            return True

    def expire_if_unclaimed(self) -> bool:
        """Expire the job unless the worker already claimed it."""
        with self._lock:
            if self.claimed:
                return False
            self.expired = True
            return True


class SessionTransport:
    """One configured Session account: open, poll, admit, send, stop.

    Session → client obligations (what the transport guarantees to every
    client it owns):

    * Every method is called from the worker thread, one job at a time; no
      other thread touches the client.
    * ``open`` is awaited once per transport lifetime inside
      ``connect_timeout_seconds``; after a stop no further jobs run.
    * ``poll`` always receives the adapter-owned cursor for its namespace
      and the ``poll_timeout_seconds`` request budget; the transport never
      feeds an SDK-internal cursor back.
    * ``send`` receives only allowlisted peer IDs and text within the byte
      budget; the transport awaits the settled receipt, and a settled
      receipt observed after the wait ended still travels out through
      :class:`SendCancelled` or a late return.
    * ``close`` runs on the worker thread after the last job, exactly once,
      even when a stop finds the worker busy.

    Client → transport obligations (what the transport relies on):

    * ``open`` is offline; it never contacts the Session network.
    * ``poll`` reports only messages it actually decrypted; ``last_hash``
      names an observed message hash and never a silently skipped one.
    * ``send`` returns the swarm receipt for its own submission only; a
      local submission is never promoted to recipient delivery.
    * Errors are secret-free and carry no account-seed material.
    """

    def __init__(
        self,
        config: SessionConfig,
        on_batch: Callable[[int, PollBatch], Awaitable[None]],
        *,
        client_factory: Callable[[], SessionClient] | None = None,
        cursor_provider: Callable[[int], str] | None = None,
        community_sink: Callable[[str, object], Awaitable[None]] | None = None,
        room_cursor_provider: Callable[[str], int] | None = None,
        rng: random.Random | None = None,
        watch_grace_seconds: float = 5.0,
        send_drain_seconds: float = 5.0,
    ) -> None:
        """Bind config, admission callback and injectable seams for tests.

        ``on_batch`` and ``cursor_provider`` run on the event loop: the
        adapter owns the durable cursors ``cursor_provider`` returns and
        advances them only after :meth:`on_batch` admitted a batch.
        ``community_sink`` and ``room_cursor_provider`` are the room
        counterparts: one configured Community room URL at a time, the
        adapter owning the durable room sequence and advancing it only
        after :meth:`community_sink` admitted the verified page.
        """
        if config.rooms and (community_sink is None or room_cursor_provider is None):
            raise AdapterSendError(
                "Session rooms require the community admission sink and the "
                "room sequence cursor provider"
            )
        self.config = config
        self._on_batch = on_batch
        self._client_factory = client_factory
        self._cursor_provider = cursor_provider or (lambda _ns: "")
        self._community_sink = community_sink
        self._room_cursor_provider = room_cursor_provider or (lambda _url: 0)
        self._rng = rng or random.Random()
        self._watch_grace = watch_grace_seconds
        self._send_drain = send_drain_seconds
        self._phase = _Phase.NEW
        self._stop_lock = asyncio.Lock()
        self.state = "unknown"
        self._loop: asyncio.AbstractEventLoop | None = None
        self._jobs: queue.Queue[_Job] = queue.Queue()
        self._retire = threading.Event()
        self._exited = threading.Event()
        self._exit_notify: asyncio.Event | None = None
        self._thread: threading.Thread | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._stalled_poll: asyncio.Future | None = None
        self._backoff = config.poll_interval_seconds
        self.own_session_id: str | None = None
        self.polls = 0
        self.poll_failures = 0
        self.stalled_polls = 0
        self.unresolved_polls = 0
        self.ingress_failures = 0
        self.sends = 0
        self.ambiguous_sends = 0
        # Namespaces whose most recent settled poll stopped at an
        # unresolved record; drives the once-per-gap warning.
        self._gap_namespaces: set[int] = set()

    # --- lifecycle ------------------------------------------------------

    def _transition(self, phase: _Phase) -> None:
        if phase is self._phase:
            return
        if phase not in _PHASE_TRANSITIONS[self._phase]:
            raise RuntimeError("Invalid Session transport lifecycle transition")
        self._phase = phase

    @property
    def _accepting(self) -> bool:
        return self._phase in (_Phase.STARTING, _Phase.ACTIVE)

    def _set_state(self, state: str) -> None:
        if self._phase in (_Phase.STOPPING, _Phase.STOPPED, _Phase.ABANDONED):
            return
        self.state = state

    async def start(self) -> None:
        """Open the client on the worker and start the bounded poll loop.

        Raises ``AdapterSendError`` when the worker did not start inside
        ``connect_timeout_seconds`` and re-raises the client's own error
        otherwise. Startup cleanup is bounded like the IRC session's.
        """
        if self._phase is not _Phase.NEW:
            raise RuntimeError("Session transport is already active or retired")
        self._transition(_Phase.STARTING)
        self._set_state("starting")
        loop = asyncio.get_running_loop()
        self._loop = loop
        self._retire = threading.Event()
        self._exited = threading.Event()
        self._exit_notify = asyncio.Event()
        self._jobs = queue.Queue()
        self._thread = threading.Thread(
            target=self._worker_main,
            name=f"session-worker:{self.config.adapter_id}",
            daemon=True,
        )
        self._thread.start()
        open_job = None
        try:
            open_job = self._submit("open", ())
            own = await asyncio.wait_for(
                asyncio.shield(open_job.future),
                self.config.connect_timeout_seconds,
            )
        except asyncio.CancelledError:
            self._abandon_job(open_job)
            await self._bounded_retire()
            raise
        except Exception as exc:
            self._abandon_job(open_job)
            await self._bounded_retire()
            if isinstance(exc, (SessionClientError, ValueError)):
                raise
            raise AdapterSendError(
                "Session worker did not start inside connect_timeout_seconds"
            ) from None
        if self._phase is not _Phase.STARTING:
            # Stop took ownership while the open was in flight: the open
            # result must not publish an identity for a transport this
            # start no longer owns.
            raise RuntimeError("Session transport startup was interrupted by stop")
        self.own_session_id = own
        self._transition(_Phase.ACTIVE)
        self._set_state("healthy")
        self._backoff = self.config.poll_interval_seconds
        self._poll_task = asyncio.create_task(
            self._poll_loop(), name=f"session-poll:{self.config.adapter_id}"
        )

    @staticmethod
    def _abandon_job(job: _Job | None) -> None:
        if job is not None:
            job.abandoned = True
            job.expire_if_unclaimed()
            if (
                job.future is not None
                and job.future.done()
                and not job.future.cancelled()
            ):
                job.future.exception()

    async def _bounded_retire(self) -> None:
        """Best-effort bounded cleanup after a failed startup."""
        try:
            await asyncio.wait_for(self._retire_and_join(), 5.0)
        except Exception:
            _logger.warning("Session startup cleanup retained unfinished work")

    # --- worker thread ----------------------------------------------------

    def _worker_main(self) -> None:
        """Serialize every SDK call; retire promptly between jobs."""
        client: SessionClient | None = None
        room_clients: dict[str, object] = {}
        try:
            while True:
                try:
                    job = self._jobs.get(timeout=_QUEUE_POLL_SECONDS)
                except queue.Empty:
                    if self._retire.is_set():
                        return
                    continue
                if self._retire.is_set():
                    self._settle(job, None, _WorkerRetired())
                    continue
                if not job.claim():
                    # An expired queued job never starts: its caller gave
                    # up before the worker reached it, so its outcome has
                    # no reader and nothing was sent or retrieved.
                    self._settle(job, None, None)
                    continue
                try:
                    if job.kind == "open":
                        client = self._build_client()
                        client.open()
                        result = client.own_session_id()
                    else:
                        result = self._run_job(client, job, room_clients)
                except Exception as exc:
                    self._settle(job, None, exc)
                else:
                    self._settle(job, result, None)
        finally:
            for room_client in room_clients.values():
                try:
                    close = getattr(room_client, "close", None)
                    if close is not None:
                        close()
                except Exception:
                    _logger.warning("Session room client did not close cleanly")
            if client is not None:
                try:
                    client.close()
                except Exception:
                    _logger.warning("Session client did not close cleanly")
            self._exited.set()
            self._notify_exit()

    def _notify_exit(self) -> None:
        """Wake loop-side joins from the worker thread itself."""
        loop = self._loop
        notify = self._exit_notify
        if loop is not None and notify is not None:
            try:
                loop.call_soon_threadsafe(notify.set)
            except RuntimeError:
                # The loop closed during shutdown; nobody is waiting.
                pass

    def _run_job(self, client: SessionClient, job: _Job, room_clients: dict):
        if client is None:
            raise AdapterSendError("Session transport is not ready")
        if job.kind == "poll":
            namespace, cursor, timeout = job.args
            return client.poll(namespace, cursor, timeout)
        if job.kind == "send":
            peer, text, timeout = job.args
            return client.send(peer, text, timeout)
        if job.kind == "community_poll":
            url, sequence, timeout = job.args
            return self._room_client(client, room_clients, url).poll(sequence, timeout)
        if job.kind == "community_send":
            url, text, timeout = job.args
            return self._room_client(client, room_clients, url).send(text, timeout)
        raise RuntimeError(f"unknown worker job kind: {job.kind}")

    def _room_client(self, client: SessionClient, room_clients: dict, url: str):
        """One room client per configured room, built and owned on the worker.

        The room client binds the account's offline-derived signing key, so
        it lives inside the worker like the account client and is closed by
        the worker's cleanup, never from the event loop.
        """
        existing = room_clients.get(url)
        if existing is not None:
            return existing
        built = client.community(url)
        room_clients[url] = built
        return built

    def _build_client(self) -> SessionClient:
        if self._client_factory is not None:
            return self._client_factory()
        # Reached only in production; the SDK-bound client module is
        # imported lazily so this file never imports the SDK.
        from .client import RealSessionClient

        return RealSessionClient(self.config)

    def _settle(self, job: _Job, result: object, error: BaseException | None) -> None:
        loop = self._loop
        future = job.future
        if loop is None or future is None:
            return

        def deliver() -> None:
            if future.done():
                # The awaiter gave up (stalled poll, ambiguous send, stop);
                # the settled outcome has no reader and is intentionally
                # dropped here.
                return
            if job.abandoned:
                # Consume the outcome of a job whose last reader left: an
                # exception parked on an unawaited future would surface as
                # an unhandled future error on the loop.
                future.cancel()
                return
            if error is not None:
                if isinstance(error, _WorkerRetired):
                    if job.kind == "send":
                        # The worker never ran the submission, so a send
                        # resolves as not-submitted instead of a None
                        # receipt; polls just end their cycle quietly.
                        future.set_exception(
                            _SendNotSubmitted(NOT_SUBMITTED_SEND_WORDING)
                        )
                    else:
                        future.set_result(None)
                else:
                    future.set_exception(error)
            else:
                future.set_result(result)

        try:
            loop.call_soon_threadsafe(deliver)
        except RuntimeError:
            # The loop closed during shutdown; nothing is awaiting results.
            pass

    def _submit(self, kind: str, args: tuple) -> _Job:
        loop = self._loop
        if loop is None or self._phase in (
            _Phase.STOPPING,
            _Phase.STOPPED,
            _Phase.ABANDONED,
        ):
            raise AdapterSendError("Session transport is not accepting work")
        job = _Job(kind, args)
        future = loop.create_future()
        job.future = future
        self._jobs.put(job)
        return job

    # --- polling ----------------------------------------------------------

    async def _poll_loop(self) -> None:
        try:
            while self._accepting:
                delay = await self._poll_cycle()
                await self._sleep_responsive(delay)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._accepting:
                self._set_state("failed")
                _logger.warning("Session poll loop ended: %s", type(exc).__name__)

    async def _poll_cycle(self) -> float:
        """Poll every configured namespace once; return the next sleep."""
        if self._stalled_poll is not None:
            if not self._stalled_poll.done():
                return self._backoff_delay()
            self._stalled_poll = None
        failure = False
        gap = False
        for namespace in self.config.namespaces:
            if not self._accepting:
                return 0.0
            cursor = self._cursor_provider(namespace)
            self.polls += 1
            job = self._submit(
                "poll",
                (namespace, cursor, self.config.poll_timeout_seconds),
            )
            try:
                batch = await asyncio.wait_for(
                    asyncio.shield(job.future),
                    self.config.poll_timeout_seconds + self._watch_grace,
                )
            except TimeoutError:
                # One outstanding poll: if the worker never claimed this
                # job, mark it expired so it is skipped instead of
                # queueing behind the blocked poll as a stale duplicate.
                self._abandon_job(job)
                self._stalled_poll = job.future
                self.stalled_polls += 1
                self._set_state("degraded")
                return self._backoff_delay()
            except asyncio.CancelledError:
                self._abandon_job(job)
                raise
            except Exception:
                # A settled failure belongs to this namespace alone: keep
                # its checkpoint untouched and continue with the later
                # namespaces so one failing namespace cannot starve them.
                self.poll_failures += 1
                self._set_state("degraded")
                failure = True
                continue
            if batch is None:
                return 0.0
            try:
                await self._on_batch(namespace, batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                # An admission failure leaves the durable cursor untouched;
                # the swarm re-delivers the batch and hash dedup absorbs
                # the messages that were already admitted. Later namespaces
                # keep polling this cycle; a worker call that is still
                # blocked is handled by the stall path above instead.
                self.ingress_failures += 1
                self._set_state("degraded")
                failure = True
                continue
            if batch.unresolved_count:
                # The settled prefix stopped at a record the client could
                # not resolve: the namespace re-retrieves the window every
                # cycle until the record expires from the swarm store, so
                # the wedge reads degraded without backing off.
                self.unresolved_polls += 1
                self._note_unresolved_gap(namespace)
                gap = True
            else:
                self._gap_namespaces.discard(namespace)
        for url in self.config.rooms:
            if not self._accepting:
                return 0.0
            sequence = self._room_cursor_provider(url)
            self.polls += 1
            job = self._submit(
                "community_poll",
                (url, sequence, self.config.poll_timeout_seconds),
            )
            try:
                batch = await asyncio.wait_for(
                    asyncio.shield(job.future),
                    self.config.poll_timeout_seconds + self._watch_grace,
                )
            except TimeoutError:
                self._abandon_job(job)
                self._stalled_poll = job.future
                self.stalled_polls += 1
                self._set_state("degraded")
                return self._backoff_delay()
            except asyncio.CancelledError:
                self._abandon_job(job)
                raise
            except Exception:
                # One unreadable page belongs to this room alone: its
                # checkpoint stays untouched and the page re-retrieves on
                # a later cycle; the remaining rooms keep their cycle.
                self.poll_failures += 1
                self._set_state("degraded")
                failure = True
                continue
            if batch is None:
                return 0.0
            try:
                await self._community_sink(url, batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                # An admission failure leaves the room sequence untouched;
                # the verified page re-retrieves and post-ID dedup absorbs
                # the posts that were already admitted.
                self.ingress_failures += 1
                self._set_state("degraded")
                failure = True
                continue
        if failure:
            return self._backoff_delay()
        self._backoff = self.config.poll_interval_seconds
        self._set_state("degraded" if gap else "healthy")
        return self.config.poll_interval_seconds

    def _note_unresolved_gap(self, namespace: int) -> None:
        """Warn once when a namespace's retrieval window first stops short.

        The gap persists until the record expires from the swarm store,
        so the warning marks the namespace's first gap poll, not every
        poll of the wedged window.
        """
        if namespace in self._gap_namespaces:
            return
        self._gap_namespaces.add(namespace)
        _logger.warning(
            "Session namespace %d has an unresolved record at the head of "
            "its retrieval window: the settled prefix stops before it, "
            "records behind it wait, and the window re-retrieves until "
            "the record expires from the swarm store",
            namespace,
        )

    def _backoff_delay(self) -> float:
        """Bounded exponential backoff with +-25 percent jitter.

        The configured maximum bounds the final jittered delay, so jitter
        can stretch a retry wait above the cap only down to the minimum.
        """
        delay = min(self._backoff, self.config.poll_max_delay_seconds)
        self._backoff = min(self._backoff * 2, self.config.poll_max_delay_seconds)
        jittered = delay * self._rng.uniform(0.75, 1.25)
        return max(0.05, min(jittered, self.config.poll_max_delay_seconds))

    async def _sleep_responsive(self, delay: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        while True:
            if not self._accepting:
                return
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            await asyncio.sleep(min(remaining, _SLEEP_SLICE_SECONDS))

    # --- sends --------------------------------------------------------------

    async def send(self, peer: str, text: str) -> SendReceipt:
        """Submit one text through the worker and await the swarm receipt.

        Once the job is submitted the blocking SDK request cannot be
        cancelled. A wait that ends first (timeout or cancellation) drains
        the submission briefly: a settled receipt is honest knowledge and
        travels out (returned, or carried by :class:`SendCancelled` when
        the caller was cancelled); an unsettled submission is classified
        ambiguous. Cancellation propagates with any known receipt so
        the adapter can checkpoint the exact attempt before unwinding.
        """
        if self._phase is not _Phase.ACTIVE:
            raise AdapterSendError("Session transport is not ready")
        if (
            not self.config.is_allowed(peer)
            or not isinstance(text, str)
            or not text.strip()
            or len(text.encode("utf-8")) > self.config.max_text_bytes
        ):
            raise AdapterPermanentError(
                "Session requires an allowlisted peer and nonempty text within the configured byte budget"
            )
        job = self._submit("send", (peer, text, self.config.send_timeout_seconds))
        return await self._await_submission(job)  # type: ignore[return-value]

    async def send_community(self, room: str, text: str) -> "CommunityReceipt":
        """Submit one signed room post and await the room receipt.

        The same ownership rules as :meth:`send` apply, with the room
        receipt in place of the swarm receipt: a settled acceptance names
        the server-assigned post identity; an uncertain outcome is
        classified ambiguous and never retried here.
        """
        if self._phase is not _Phase.ACTIVE:
            raise AdapterSendError("Session transport is not ready")
        if (
            not self.config.is_room(room)
            or not isinstance(text, str)
            or not text.strip()
            or len(text.encode("utf-8")) > self.config.max_text_bytes
        ):
            raise AdapterPermanentError(
                "Session requires a configured Community room and nonempty "
                "text within the configured byte budget"
            )
        job = self._submit(
            "community_send", (room, text, self.config.send_timeout_seconds)
        )
        return await self._await_submission(job)  # type: ignore[return-value]

    async def _await_submission(self, job: _Job):
        """Await one claimed send job and classify every settled outcome.

        Shared by peer sends and room posts: the classification and its
        counters are identical, and a settled receipt of either kind is a
        fact, never a failure.
        """
        future = job.future
        assert future is not None
        try:
            receipt_ = await asyncio.wait_for(
                asyncio.shield(future), self.config.send_timeout_seconds
            )
            self.sends += 1
            return receipt_
        except TimeoutError:
            try:
                outcome = await self._drain(future)
            except asyncio.CancelledError:
                receipt = self._settled_receipt(future)
                if receipt is not None:
                    self.sends += 1
                    raise SendCancelled(receipt) from None
                job.abandoned = True
                if job.expire_if_unclaimed():
                    raise
                self.ambiguous_sends += 1
                raise SendCancelled() from None
            if outcome is not None and not isinstance(outcome, BaseException):
                # Late but settled: the receipt is a fact, not a failure.
                self.sends += 1
                return outcome
            if isinstance(outcome, SessionClientAmbiguousSend):
                self.ambiguous_sends += 1
                raise AdapterSendError(
                    AMBIGUOUS_SEND_WORDING, transient=False
                ) from None
            if isinstance(outcome, SessionClientPermanentError):
                self.sends += 1
                raise AdapterPermanentError(
                    "Session rejected the send permanently"
                ) from None
            if isinstance(outcome, _SendNotSubmitted):
                # The stop retired the queued submission before the worker
                # reached it: nothing was sent, so this attempt is not a
                # send and the outcome stays retryable.
                raise AdapterSendError(NOT_SUBMITTED_SEND_WORDING) from None
            if isinstance(outcome, SessionClientError):
                self.sends += 1
                raise AdapterSendError("Session send failed") from None
            # The submission is still pending: the wait ended without
            # knowledge, so this job's settled outcome has no reader.
            job.abandoned = True
            if job.expire_if_unclaimed():
                # Expiry won: the queued submission never started, so
                # nothing was sent and a retry is safe.
                raise AdapterSendError(NOT_SUBMITTED_SEND_WORDING) from None
            self.ambiguous_sends += 1
            raise AdapterSendError(AMBIGUOUS_SEND_WORDING, transient=False) from None
        except asyncio.CancelledError:
            if job.expire_if_unclaimed():
                job.abandoned = True
                raise
            try:
                outcome = await self._drain(future)
            except asyncio.CancelledError:
                receipt = self._settled_receipt(future)
                if receipt is not None:
                    self.sends += 1
                    raise SendCancelled(receipt) from None
                job.abandoned = True
                self.ambiguous_sends += 1
                raise SendCancelled() from None
            if outcome is not None and not isinstance(outcome, BaseException):
                self.sends += 1
                raise SendCancelled(outcome) from None
            if outcome is None or isinstance(outcome, SessionClientAmbiguousSend):
                job.abandoned = True
                self.ambiguous_sends += 1
                raise SendCancelled() from None
            if isinstance(outcome, _SendNotSubmitted):
                # The worker retired the queued submission before reaching
                # it: nothing was sent, so this attempt is not a send.
                raise
            self.sends += 1
            raise
        except SessionClientAmbiguousSend:
            self.ambiguous_sends += 1
            raise AdapterSendError(AMBIGUOUS_SEND_WORDING, transient=False) from None
        except _SendNotSubmitted:
            raise AdapterSendError(NOT_SUBMITTED_SEND_WORDING) from None
        except SessionClientPermanentError:
            # A refusal no retry can correct must surface as permanent: a
            # transient mapping here would retry a delivery that can never
            # succeed.
            self.sends += 1
            raise AdapterPermanentError(
                "Session rejected the send permanently"
            ) from None
        except SessionClientError:
            self.sends += 1
            raise AdapterSendError("Session send failed") from None

    async def _drain(self, future: asyncio.Future) -> object:
        """Briefly await a shielded job.

        Returns the receipt when the job settled with one, ``None`` while
        the outcome is still pending, or the settled exception otherwise
        (:class:`SessionClientAmbiguousSend` for an unknown acceptance, the
        typed client error for a settled failure). A cancellation
        delivered while draining propagates to the caller.
        """
        try:
            return await asyncio.wait_for(asyncio.shield(future), self._send_drain)
        except TimeoutError:
            return None
        except SessionClientAmbiguousSend as exc:
            return exc
        except Exception as exc:
            return exc

    @staticmethod
    def _settled_receipt(future: asyncio.Future) -> SendReceipt | None:
        """The receipt a job settled with while its drain was cancelled.

        A cancellation that lands between the job's settlement and the
        drain's resumption interrupts the drain before it can return; the
        settled evidence still travels out instead of degrading to
        unknown acceptance.
        """
        if future.done() and not future.cancelled():
            try:
                result = future.result()
            except Exception:
                return None
            if isinstance(result, SendReceipt):
                return result
        return None

    # --- stop -----------------------------------------------------------------

    async def stop(self, timeout: float = 5.0) -> None:
        """Retire the transport, retaining an in-flight worker if needed.

        A worker still inside a blocking SDK call cannot be interrupted;
        the transport reports the retained ownership instead of pretending
        the worker finished, and a later stop joins the settled worker.
        """
        validate_stop_timeout(timeout)
        deadline = asyncio.get_running_loop().time() + timeout
        try:
            async with asyncio.timeout_at(deadline):
                await self._stop_lock.acquire()
        except TimeoutError:
            raise RuntimeError(
                "Session transport stop is still owned by another caller"
            ) from None
        try:
            await self._stop_owned(deadline)
        finally:
            self._stop_lock.release()

    async def _stop_owned(self, deadline: float) -> None:
        if self._phase is _Phase.NEW:
            self._transition(_Phase.STOPPING)
            self._transition(_Phase.STOPPED)
            return
        if self._phase is _Phase.STOPPED:
            return
        loop = asyncio.get_running_loop()
        self._transition(_Phase.STOPPING)
        self._retire.set()
        self.state = "stopping"
        poll_task = self._poll_task
        if poll_task is not None and not poll_task.done():
            if not poll_task.cancelling():
                # A stop retry reaches an already-cancelling poll task:
                # another cancellation injected mid-unwind could abort an
                # admission cleanup step, so the first cancellation stands
                # and the wait below bounds the settle.
                poll_task.cancel()
            await asyncio.wait([poll_task], timeout=max(0.0, deadline - loop.time()))
        if poll_task is not None and not poll_task.done():
            # Admission is still unwinding past cancellation; shutdown
            # stays incomplete and the task stays referenced so a later
            # stop can finish the wait.
            self._poll_task = poll_task
            self._transition(_Phase.ABANDONED)
            self.state = "failed"
            raise RuntimeError(
                "Session transport poll cycle is still settling admission; "
                "the transport retains the poll task until it finishes"
            )
        self._poll_task = None
        if self._thread is None or not self._thread.is_alive():
            self._transition(_Phase.STOPPED)
            self.state = "unknown"
            return
        if await self._join_worker(deadline - loop.time()):
            self._transition(_Phase.STOPPED)
            self.state = "unknown"
            return
        self._transition(_Phase.ABANDONED)
        self.state = "failed"
        raise RuntimeError(
            "Session transport still owns in-flight SDK work; the worker "
            "thread is retained until the blocking call finishes"
        )

    async def _join_worker(self, remaining: float) -> bool:
        if self._thread is None or not self._thread.is_alive():
            return True
        if remaining <= 0:
            return False
        # The worker notifies the loop when it exits, so a join that gives
        # up leaves no blocked wait behind in an executor thread.
        notify = self._exit_notify
        if notify is None:
            return False
        try:
            await asyncio.wait_for(notify.wait(), remaining)
        except TimeoutError:
            return False
        return True

    async def _retire_and_join(self) -> None:
        self._retire.set()
        if self._poll_task is not None and not self._poll_task.done():
            self._poll_task.cancel()
        notify = self._exit_notify
        if notify is None:
            raise AdapterSendError("Session transport was never started")
        await asyncio.wait_for(notify.wait(), 5.0)

    # --- observations -------------------------------------------------------

    def health_snapshot(self) -> str:
        if self._phase is _Phase.ABANDONED or self.state == "failed":
            return "failed"
        if self._phase in (
            _Phase.NEW,
            _Phase.STARTING,
            _Phase.STOPPING,
            _Phase.STOPPED,
        ):
            return "unknown"
        if self._phase is _Phase.ACTIVE:
            # A live transport is healthy only while its poll cycles are
            # succeeding; a stalled or failing cycle reads degraded.
            return "healthy" if self.state == "healthy" else "degraded"
        return "degraded"

    def diagnostics(self) -> dict[str, object]:
        """Counters without credentials."""
        return {
            "state": self.state,
            "health": self.health_snapshot(),
            "polls": self.polls,
            "poll_failures": self.poll_failures,
            "stalled_polls": self.stalled_polls,
            "unresolved_polls": self.unresolved_polls,
            "ingress_failures": self.ingress_failures,
            "sends": self.sends,
            "ambiguous_sends": self.ambiguous_sends,
        }
