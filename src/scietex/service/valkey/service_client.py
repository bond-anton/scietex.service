"""Worker-side client for calling another service's tasks over Valkey.

A worker that needs another service's capability — a DAC calibration sweep
reading an ADC input — submits a task envelope to that service's stream and
waits on its tracking record. ``scietex.api156.core`` already ships a
``TaskClient`` with the same wire contract, but that one is built for the API:
it needs the API's ``CacheServerClient`` and is bound to one service name at
construction. A worker neither ships nor may depend on the API framework — the
same one-way boundary that makes core vendor its wire structs — so this client
is the worker-side equivalent: it runs against a raw
:data:`~scietex.service.valkey._glide.ClientProvider` and addresses the target
service per call.

The wire format is the one the worker consumes; nothing here re-derives it:

- submit stream ``scietex:{service}:tasks``, single field ``b"task"`` carrying
  ``msgpack(TaskEnvelope(version=1, data=msgpack(TaskData)))``;
- tracking key ``scietex:{service}:task:{task_id}`` holding
  ``msgpack(TaskStatus)`` under a TTL.

Two ordering rules are load-bearing and are why this module exists at all:

- the initial ``queued`` record is written **before** the ``XADD``. The
  worker's ``TaskStatusStore.update_progress`` drops progress for a task with
  no record, and a submission whose record never existed would sit pending
  until the caller's deadline;
- ``TaskData.timeout`` must be a ``TaskTimeout`` instance. A ``None`` there
  fails the worker's envelope decode, and the entry stays pending forever with
  no error returned to the caller.

:class:`~scietex.service.valkey.tracking.TaskStatusStore` cannot write that
initial record: it is constructed for one service name and its writes are
deliberately failure-swallowing (tracking is observability for the worker, but
for a submitter a lost record is a lost task). The single ``queued`` record is
therefore written here, reusing the shared ``build_running_status`` builder and
the same key layout, TTL and encoding the store uses.
"""

import asyncio
import time
from uuid import UUID, uuid4

import msgspec

from ..task_handler import TaskData, TaskStatus, TaskTimeout
from ..task_handler.wire import encode_task_envelope
from ..task_status import build_running_status
from ._glide import ClientProvider, ExpirySet, ExpiryType, GlideClient
from .transport import TASK_FIELD

#: Statuses after which the tracking record will not change again. ``cancelled``
#: is included: a deliberate ``task:cancel`` produces it, and a wait loop that
#: skipped it would block until its deadline on an already-finished task.
_TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})

#: Deadline ``call`` applies when the caller passes no ``timeout``. A task
#: submitted without a timeout is still bounded by the worker's configured
#: ``task_timeout``; this is only the caller's safety net against an entry that
#: never gets processed, so it does not hang forever.
DEFAULT_CALL_TIMEOUT: float = 30.0


class ServiceTaskError(Exception):
    """A task did not complete successfully.

    Carries the tracking record's ``error_code``/``error`` verbatim so the
    caller can branch on the worker's taxonomy instead of parsing a message.
    """

    def __init__(self, error_code: str, error: str, *, retryable: bool = False) -> None:
        super().__init__(f"{error_code}: {error}" if error_code else error)
        self.error_code = error_code
        self.error = error
        self.retryable = retryable


class ServiceTaskTimeout(ServiceTaskError):
    """The task did not reach a terminal state before the caller's deadline.

    A subclass of :class:`ServiceTaskError` so a caller that only cares about
    failure catches both; check the type when the distinction matters.
    """

    def __init__(self, message: str) -> None:
        super().__init__("TIMEOUT", message)


class ServiceTaskClient:
    """Submit tasks to a service's Valkey stream and await their tracking records.

    Args:
        client_provider: Late-bound getter for the connected ``GlideClient``,
            the same seam the worker collaborators use.
        tracking_ttl: TTL in seconds for the submitter's tracking record.
        poll_interval: Seconds between tracking reads while waiting.
    """

    def __init__(
        self,
        client_provider: ClientProvider,
        *,
        tracking_ttl: int = 86_400,
        poll_interval: float = 0.05,
    ) -> None:
        self._client_provider = client_provider
        self._tracking_ttl = tracking_ttl
        self._poll_interval = poll_interval
        self._encoder = msgspec.msgpack.Encoder()
        self._status_decoder = msgspec.msgpack.Decoder(TaskStatus)

    async def submit(
        self,
        service: str,
        task: str,
        payload: bytes = b"",
        *,
        timeout: float | None = None,
    ) -> UUID:
        """Enqueue a task on ``service`` and return its id.

        Writes the ``queued`` tracking record first, then appends the envelope
        to the service's task stream. The record must exist before the entry is
        visible, or the worker's progress updates are dropped and the caller
        has nothing to poll.
        """
        task_id = uuid4()
        task_data = TaskData(
            task_id=str(task_id),
            task=task,
            timeout=TaskTimeout(timeout=timeout),
            canceled_action="requeue",
            payload=payload,
        )
        status = build_running_status(task_id, service, task_data, status="queued")
        client = self._client()
        await client.set(
            self._tracking_key(service, task_id),
            value=self._encoder.encode(status),
            expiry=ExpirySet(ExpiryType.SEC, self._tracking_ttl),
        )
        await client.xadd(self._stream_key(service), [(TASK_FIELD, encode_task_envelope(task_data))])
        return task_id

    async def get_status(self, service: str, task_id: UUID) -> TaskStatus | None:
        """Read a task's tracking record.

        Returns ``None`` when the record is absent, expired, or undecodable —
        an absent record is a legitimate state for a poller, never an error by
        itself.
        """
        client = self._client()
        raw = await client.get(self._tracking_key(service, task_id))
        if raw is None:
            return None
        try:
            return self._status_decoder.decode(raw)
        except msgspec.DecodeError:
            return None

    async def wait(self, service: str, task_id: UUID, *, timeout: float) -> TaskStatus:
        """Poll a task's tracking record until it reaches a terminal status.

        Raises:
            ServiceTaskTimeout: the deadline passed before a terminal status.
        """
        deadline = time.monotonic() + timeout
        while True:
            status = await self.get_status(service, task_id)
            if status is not None and status.status in _TERMINAL_STATUSES:
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ServiceTaskTimeout(
                    f"Task {task_id} on service {service!r} did not reach a terminal state within {timeout}s"
                )
            await asyncio.sleep(min(self._poll_interval, remaining))

    async def call(
        self,
        service: str,
        task: str,
        payload: bytes = b"",
        *,
        timeout: float | None = None,
    ) -> bytes:
        """Submit a task, wait for it, and return its result payload.

        ``timeout`` bounds both the task and this call's wait; when it is
        ``None`` the wait uses :data:`DEFAULT_CALL_TIMEOUT` so an entry that is
        never processed cannot block the caller indefinitely.

        Raises:
            ServiceTaskError: the task reached ``failed`` or ``cancelled``, or
                the client is not connected. ``error_code``/``error`` come from
                the tracking record.
            ServiceTaskTimeout: the wait deadline passed.
        """
        task_id = await self.submit(service, task, payload, timeout=timeout)
        status = await self.wait(service, task_id, timeout=timeout if timeout is not None else DEFAULT_CALL_TIMEOUT)
        if status.status != "completed":
            raise ServiceTaskError(status.error_code, status.error)
        return status.result if status.result is not None else b""

    def _client(self) -> GlideClient:
        client = self._client_provider()
        if client is None:
            raise ServiceTaskError("CLIENT_UNAVAILABLE", "Valkey client is not connected")
        return client

    @staticmethod
    def _stream_key(service: str) -> str:
        """Valkey stream a service's workers consume from."""
        return f"scietex:{service}:tasks"

    @staticmethod
    def _tracking_key(service: str, task_id: UUID) -> str:
        """Valkey key holding a task's tracking record."""
        return f"scietex:{service}:task:{task_id}"
