"""ServiceTaskClient tests: wire round-trip, terminal handling, and deadlines.

The fake client records every ``set``/``xadd`` and answers ``get`` from a
per-task responder, so a test can script a tracking record for a task id that
``call`` generates internally.
"""

from collections.abc import Callable
from uuid import UUID, uuid4

import msgspec
import pytest

from scietex.service.task_handler import TaskStatus, TaskTimeout
from scietex.service.task_handler.wire import decode_task_envelope
from scietex.service.valkey import ServiceTaskClient, ServiceTaskError, ServiceTaskTimeout
from scietex.service.valkey._glide import ExpirySet, ExpiryType
from scietex.service.valkey.transport import TASK_FIELD

Responder = Callable[[str, UUID], TaskStatus | None]


class FakeClient:
    """Mocking Valkey client that records writes and answers tracking reads."""

    def __init__(self, responder: Responder | None = None) -> None:
        self.events: list[str] = []
        self.sets: list[tuple[str, bytes, ExpirySet | None]] = []
        self.gets: list[str] = []
        self.added: list[tuple[str, list[tuple[bytes, bytes]]]] = []
        self._responder = responder

    async def set(self, key, value=None, expiry=None):
        self.events.append("set")
        self.sets.append((key, value, expiry))
        return b"OK"

    async def get(self, key):
        self.gets.append(key)
        if self._responder is None:
            return None
        service, _, task_id = key.removeprefix("scietex:").rpartition(":task:")
        status = self._responder(service, UUID(task_id))
        return None if status is None else msgspec.msgpack.encode(status)

    async def xadd(self, key, pairs):
        self.events.append("xadd")
        self.added.append((key, pairs))
        return b"1-0"


def _status(
    service: str,
    task_id: UUID,
    status: str,
    *,
    result: bytes | None = None,
    error: str = "",
    error_code: str = "",
) -> TaskStatus:
    return TaskStatus(
        task_id=str(task_id),
        service=service,
        task="adc:read",
        status=status,
        result=result,
        error=error,
        error_code=error_code,
    )


@pytest.mark.asyncio
async def test_submit_writes_queued_record_then_envelope():
    """submit writes the queued record first, then XADDs the envelope, and the
    envelope decodes to the expected TaskData with a TaskTimeout instance."""
    client = FakeClient()
    sent = ServiceTaskClient(lambda: client, tracking_ttl=600)

    task_id = await sent.submit("adc", "adc:read", b"\x01\x02", timeout=15.0)

    assert isinstance(task_id, UUID)
    # The record must exist before the entry is visible to the worker.
    assert client.events == ["set", "xadd"]

    key, value, expiry = client.sets[0]
    assert key == f"scietex:adc:task:{task_id}"
    assert expiry == ExpirySet(ExpiryType.SEC, 600)
    record = msgspec.msgpack.decode(value, type=TaskStatus)
    assert record.status == "queued"
    assert record.task_id == str(task_id)
    assert record.service == "adc"
    assert record.task == "adc:read"

    stream, pairs = client.added[0]
    assert stream == "scietex:adc:tasks"
    assert [field for field, _payload in pairs] == [TASK_FIELD]
    task = decode_task_envelope(pairs[0][1])
    assert task is not None
    assert task.task_id == str(task_id)
    assert task.task == "adc:read"
    assert task.canceled_action == "requeue"
    assert task.payload == b"\x01\x02"
    # A None timeout here is what leaves the entry pending forever on the worker.
    assert isinstance(task.timeout, TaskTimeout)
    assert task.timeout.timeout == 15.0
    assert task.timeout.timeout_action == "requeue"


@pytest.mark.asyncio
async def test_submit_uses_the_default_tracking_ttl():
    """The tracking record carries the default 86 400 s TTL."""
    client = FakeClient()
    sent = ServiceTaskClient(lambda: client)

    await sent.submit("adc", "adc:read")

    _key, _value, expiry = client.sets[0]
    assert expiry == ExpirySet(ExpiryType.SEC, 86_400)


@pytest.mark.asyncio
async def test_wait_returns_cancelled_instead_of_hanging():
    """A terminal `cancelled` record ends the wait; the deadline is untouched."""
    client = FakeClient(lambda service, task_id: _status(service, task_id, "cancelled", error="canceled"))
    sent = ServiceTaskClient(lambda: client, poll_interval=0.01)
    task_id = uuid4()

    status = await sent.wait("adc", task_id, timeout=0.5)

    assert status.status == "cancelled"
    assert client.gets == [f"scietex:adc:task:{task_id}"]


@pytest.mark.asyncio
async def test_call_raises_with_the_records_error_code():
    """A `failed` record raises ServiceTaskError carrying error/error_code."""
    client = FakeClient(
        lambda service, task_id: _status(service, task_id, "failed", error="ADC busy", error_code="DEVICE_BUSY")
    )
    sent = ServiceTaskClient(lambda: client, poll_interval=0.01)

    with pytest.raises(ServiceTaskError) as excinfo:
        await sent.call("adc", "adc:read", timeout=1.0)

    assert excinfo.value.error_code == "DEVICE_BUSY"
    assert excinfo.value.error == "ADC busy"
    assert excinfo.value.retryable is False


@pytest.mark.asyncio
async def test_call_returns_the_result_payload():
    """A `completed` record returns its result payload."""
    client = FakeClient(lambda service, task_id: _status(service, task_id, "completed", result=b"\x0a\x0b"))
    sent = ServiceTaskClient(lambda: client, poll_interval=0.01)

    assert await sent.call("adc", "adc:read", timeout=1.0) == b"\x0a\x0b"


@pytest.mark.asyncio
async def test_wait_times_out_when_the_record_never_appears():
    """A record that never exists is not an error by itself; the deadline decides."""
    client = FakeClient()
    sent = ServiceTaskClient(lambda: client, poll_interval=0.01)
    task_id = uuid4()

    with pytest.raises(ServiceTaskTimeout) as excinfo:
        await sent.wait("adc", task_id, timeout=0.05)

    assert excinfo.value.error_code == "TIMEOUT"
    # It kept polling until the deadline rather than failing on the first miss.
    assert len(client.gets) > 1
    assert set(client.gets) == {f"scietex:adc:task:{task_id}"}


@pytest.mark.asyncio
async def test_call_times_out_rather_than_blocking_past_its_deadline():
    """call with no terminal record raises ServiceTaskTimeout at its own deadline."""
    client = FakeClient()
    sent = ServiceTaskClient(lambda: client, poll_interval=0.01)

    with pytest.raises(ServiceTaskTimeout):
        await sent.call("adc", "adc:read", timeout=0.05)


@pytest.mark.asyncio
async def test_missing_client_raises_instead_of_submitting():
    """A disconnected provider fails the submit: there is nowhere to write."""
    sent = ServiceTaskClient(lambda: None)

    with pytest.raises(ServiceTaskError) as excinfo:
        await sent.submit("adc", "adc:read")

    assert excinfo.value.error_code == "CLIENT_UNAVAILABLE"
