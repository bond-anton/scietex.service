"""ValkeyTransport control-stream intake tests (AR-123 §4).

Exercises the ``XREADGROUP`` intake path for the per-worker directed control
stream and the service-scoped broadcast control stream: enqueue, no-lease,
deferral, group-position advance, fan-out, and the ack/requeue/on_started/
on_drain control branches. Retention/TTL (step 6) is out of scope here.

Both control lanes are read in the worker's own consumer group, so the tests
drive a shared in-process backend rather than canned ``XREAD`` results: the
group position is server state, not transport state.
"""

from collections.abc import Callable
from uuid import UUID

import pytest

from scietex.service import ValkeyWorker
from scietex.service.task_handler import CONFIG_APPLY_TASK_NAME, TASK_CANCEL_TASK_NAME
from scietex.service.task_handler.schemas import TaskData, TaskResult, TaskTimeout
from scietex.service.task_handler.wire import encode_task_envelope
from scietex.service.valkey._glide import RequestError, StreamGroupOptions
from scietex.service.valkey.config import ValkeyConfig, ValkeyWorkerConfig
from scietex.service.valkey.transport import TASK_FIELD

from ._helpers import DummyClient, _SharedStreams


class _Sink:
    """Minimal ``TaskSink``: records accepted tasks and rejects on demand.

    ``accept`` is either a constant bool or a per-task predicate, so a test can
    reject data while still accepting control (or vice versa).
    """

    def __init__(self, accept: bool | Callable[[TaskData], bool] = True):
        self.enqueued: list[TaskData] = []
        self._accept = accept

    def _accepts(self, task_data: TaskData) -> bool:
        return self._accept(task_data) if callable(self._accept) else self._accept

    def enqueue_task(self, task_data: TaskData) -> bool:
        if self._accepts(task_data):
            self.enqueued.append(task_data)
            return True
        return False

    def enqueue_control_task(self, task_data: TaskData) -> bool:
        if self._accepts(task_data):
            self.enqueued.append(task_data)
            return True
        return False

    def task_queue_full(self) -> bool:
        return False


def _control_task(task_id: UUID) -> TaskData:
    """Build a directed control ``TaskData`` (a ``cancel_task`` command)."""
    return TaskData(
        task_id=str(task_id),
        task=TASK_CANCEL_TASK_NAME,
        payload=b"",
        timeout=TaskTimeout(timeout=None, timeout_action="discard"),
        canceled_action="discard",
    )


def _broadcast_task(task_id: UUID) -> TaskData:
    """Build a broadcast control ``TaskData`` (a ``config:apply`` command)."""
    return TaskData(
        task_id=str(task_id),
        task=CONFIG_APPLY_TASK_NAME,
        payload=b"",
        timeout=TaskTimeout(timeout=None, timeout_action="discard"),
        canceled_action="discard",
    )


def _control_worker(client: DummyClient, **config) -> ValkeyWorker:
    """Build a ValkeyWorker with an injected client, ready to fetch."""
    worker = ValkeyWorker(ValkeyWorkerConfig(service_name="svc", valkey_config=ValkeyConfig(), **config))
    worker._client = client
    worker._transport.recovered = True  # skip recovery; exercise the control read only
    return worker


async def _ready_worker(backend: _SharedStreams, **config) -> tuple[ValkeyWorker, DummyClient]:
    """Build a worker whose data and control groups all exist in ``backend``.

    The groups are created explicitly (not through ``initialize()``) so the read
    tests stay decoupled from the worker lifecycle.
    """
    client = DummyClient(streams=backend)
    worker = _control_worker(client, **config)
    try:
        await client.xgroup_create(
            worker._task_stream_name,
            worker._task_group_name,
            "0-0",
            StreamGroupOptions(make_stream=True),
        )
    except RequestError as exc:
        # Two workers on one backend share the service-scoped data group.
        assert "BUSYGROUP" in str(exc)
    assert await worker._create_control_groups(client) is True
    return worker, client


def _publish(backend: _SharedStreams, stream_name: str, task_data: TaskData) -> bytes:
    """Append ``task_data`` to ``stream_name`` and return its entry id."""
    return backend.xadd(stream_name, [(TASK_FIELD, encode_task_envelope(task_data))])


@pytest.mark.asyncio
async def test_directed_read_enqueues_control_task_without_lease():
    """A control envelope on the directed stream is enqueued, mapped to its
    (stream, entry id), and never leased (AR-123 §4.5/§4.6)."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    backend = _SharedStreams()
    worker, client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_stream_name, task_data)
    sink = _Sink()

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert sink.enqueued == [task_data]
    assert worker._control_entry_ids[control_id] == (worker._control_stream_name, entry_id)
    # No lease write for control: the only key writes would come from lease/status
    # stores, and neither runs during fetch for a control entry.
    assert client.sets == []


@pytest.mark.asyncio
async def test_non_control_entry_on_control_stream_is_enqueued_as_control():
    """A task read from a control stream is delivered to the control lane
    regardless of its task type: the lane is decided by the channel, not by
    classifying the payload, so nothing is skipped at the transport."""
    data_id = UUID("11111111-1111-1111-1111-111111111111")
    data_task = TaskData(task_id=str(data_id), task="dummy", payload=b"{}")
    backend = _SharedStreams()
    worker, _client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_stream_name, data_task)
    sink = _Sink()

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert sink.enqueued == [data_task]
    assert worker._control_entry_ids[data_id] == (worker._control_stream_name, entry_id)


@pytest.mark.asyncio
async def test_control_lane_full_defers_then_retries():
    """A rejected control entry is held in the bounded deferred buffer and
    retried on the next poll once the lane accepts it."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    backend = _SharedStreams()
    worker, _client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_stream_name, task_data)
    sink = _Sink(accept=False)

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is False
    assert sink.enqueued == []
    assert len(worker._transport._control_deferred) == 1

    # Lane frees up; the next fetch flushes the deferred entry (no new read).
    sink._accept = True
    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert len(worker._transport._control_deferred) == 0
    assert sink.enqueued == [task_data]
    assert worker._control_entry_ids[control_id] == (worker._control_stream_name, entry_id)


@pytest.mark.asyncio
async def test_ack_control_xacks_and_deletes_entry_without_lease_delete():
    """A successful control ack XACKs the entry, XDELs it, and writes a terminal
    record, with no lease delete (AR-123 §4.5)."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    backend = _SharedStreams()
    worker, client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_stream_name, task_data)
    assert await worker._transport.fetch(_Sink()) is True

    await worker.on_task_completed(task_data, TaskResult(status="success"))

    assert client.acked == [(worker._control_stream_name, worker._control_group_name, [entry_id])]
    assert client.deleted == [(worker._control_stream_name, [entry_id])]
    assert client.deleted_keys == []


@pytest.mark.asyncio
async def test_requeue_control_is_a_noop():
    """requeue() never re-publishes a control command (AR-123 §4.7): no XADD."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    client = DummyClient()
    worker = _control_worker(client)
    worker._control_entry_ids[control_id] = (worker._control_stream_name, b"1-0")

    await worker._transport.requeue(task_data)

    assert client.added == []


@pytest.mark.asyncio
async def test_on_started_control_writes_running_record_but_no_lease():
    """on_started() publishes the running record for a control task but skips
    the lease write (AR-123 §4.5/§4.6)."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    client = DummyClient()
    worker = _control_worker(client)
    worker._control_entry_ids[control_id] = (worker._control_stream_name, b"1-0")

    await worker.on_task_started(task_data)

    assert len(client.sets) == 1
    key, _value, _expiry = client.sets[0]
    assert key == worker._task_status.key(control_id)
    assert key != worker._task_lease.key(control_id)


@pytest.mark.asyncio
async def test_on_drain_control_does_not_delete_lease():
    """on_drain() releases no lease for a control entry (AR-123 §4.6)."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    client = DummyClient()
    worker = _control_worker(client)
    worker._control_entry_ids[control_id] = (worker._control_stream_name, b"1-0")

    await worker._transport.on_drain(task_data)

    assert client.deleted_keys == []


@pytest.mark.asyncio
async def test_control_read_happens_when_data_lane_is_full():
    """Control is polled even when the data deferred buffer is at capacity (so
    the data read is skipped): the control entry is still enqueued (AR-123 §4.4)."""
    control_id = UUID("22222222-2222-2222-2222-222222222222")
    task_data = _control_task(control_id)
    backend = _SharedStreams()
    worker, client = await _ready_worker(backend, task_fetch_batch_size=2)
    # Seed the data deferred buffer to capacity; a sink that rejects data but
    # accepts control keeps it full, so the data read is skipped.
    for i in range(2):
        d_id = UUID(f"aaaaaaaa-aaaa-aaaa-aaaa-{i:012d}")
        worker._transport._deferred.append((d_id, TaskData(task_id=str(d_id), task="dummy", payload=b"{}"), b"1-0"))
    _publish(backend, worker._control_stream_name, task_data)
    sink = _Sink(accept=lambda t: t.task == TASK_CANCEL_TASK_NAME)

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert sink.enqueued == [task_data]
    assert all(worker._task_stream_name not in call[0] for call in client.xreadgroup_calls), (
        "data read must be skipped while the deferred buffer is full"
    )
    assert any(worker._control_stream_name in call[0] for call in client.xreadgroup_calls), (
        "control read must still happen despite data backpressure"
    )


@pytest.mark.asyncio
async def test_control_group_position_advances_after_read():
    """A control read advances the group's ``last-delivered-id`` so the next
    read resumes after it (the durable replacement for the old in-memory
    cursor)."""
    first_id = UUID("11111111-1111-1111-1111-111111111111")
    second_id = UUID("22222222-2222-2222-2222-222222222222")
    backend = _SharedStreams()
    worker, _client = await _ready_worker(backend)
    sink = _Sink()

    first_entry = _publish(backend, worker._control_stream_name, _control_task(first_id))
    await worker._transport.fetch(sink)
    assert backend.group_position(worker._control_stream_name, worker._control_group_name) == first_entry

    second_entry = _publish(backend, worker._control_stream_name, _control_task(second_id))
    await worker._transport.fetch(sink)

    assert backend.group_position(worker._control_stream_name, worker._control_group_name) == second_entry
    assert [task.task_id for task in sink.enqueued] == [str(first_id), str(second_id)]


@pytest.mark.asyncio
async def test_broadcast_read_enqueues_control_task():
    """A control envelope on the service-scoped broadcast stream is enqueued and
    mapped to its (broadcast stream, entry id) pair (AR-123 §4.4)."""
    control_id = UUID("33333333-3333-3333-3333-333333333333")
    task_data = _broadcast_task(control_id)
    backend = _SharedStreams()
    worker, client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_broadcast_stream_name, task_data)
    sink = _Sink()

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert sink.enqueued == [task_data]
    assert worker._control_entry_ids[control_id] == (worker._control_broadcast_stream_name, entry_id)
    assert client.sets == []


@pytest.mark.asyncio
async def test_broadcast_read_uses_broadcast_stream_name_and_group():
    """The broadcast read issues ``XREADGROUP`` against the broadcast stream in
    this worker's control group (AR-123 §4.4)."""
    control_id = UUID("33333333-3333-3333-3333-333333333333")
    task_data = _broadcast_task(control_id)
    backend = _SharedStreams()
    worker, client = await _ready_worker(backend)
    _publish(backend, worker._control_broadcast_stream_name, task_data)
    sink = _Sink()

    await worker._transport.fetch(sink)

    broadcast_calls = [c for c in client.xreadgroup_calls if worker._control_broadcast_stream_name in c[0]]
    assert broadcast_calls[0][0] == {worker._control_broadcast_stream_name: ">"}
    assert broadcast_calls[0][1] == worker._control_group_name


@pytest.mark.asyncio
async def test_two_workers_each_read_same_broadcast_entry():
    """Two workers reading the broadcast stream in their own consumer groups both
    receive the same entry — per-worker groups preserve fan-out while keeping
    each position durable (AR-123 §4.1)."""
    control_id = UUID("44444444-4444-4444-4444-444444444444")
    task_data = _broadcast_task(control_id)
    backend = _SharedStreams()
    worker_a, _client_a = await _ready_worker(backend)
    worker_b, _client_b = await _ready_worker(backend)
    entry_id = _publish(backend, worker_a._control_broadcast_stream_name, task_data)
    sink_a, sink_b = _Sink(), _Sink()

    await worker_a._transport.fetch(sink_a)
    await worker_b._transport.fetch(sink_b)

    assert sink_a.enqueued == [task_data]
    assert sink_b.enqueued == [task_data]
    assert worker_a._control_group_name != worker_b._control_group_name
    assert worker_a._control_entry_ids[control_id] == (worker_a._control_broadcast_stream_name, entry_id)
    assert worker_b._control_entry_ids[control_id] == (worker_b._control_broadcast_stream_name, entry_id)


@pytest.mark.asyncio
async def test_broadcast_lane_full_defers_then_retries():
    """A rejected broadcast entry is held in the broadcast deferred buffer and
    retried on the next poll once the lane accepts it (AR-123 §4.4)."""
    control_id = UUID("33333333-3333-3333-3333-333333333333")
    task_data = _broadcast_task(control_id)
    backend = _SharedStreams()
    worker, _client = await _ready_worker(backend)
    entry_id = _publish(backend, worker._control_broadcast_stream_name, task_data)
    sink = _Sink(accept=False)

    enqueued = await worker._transport.fetch(sink)

    assert enqueued is False
    assert sink.enqueued == []
    assert len(worker._transport._broadcast_deferred) == 1
    assert len(worker._transport._control_deferred) == 0

    # Lane frees up; the next fetch flushes the broadcast deferred entry.
    sink._accept = True
    enqueued = await worker._transport.fetch(sink)

    assert enqueued is True
    assert len(worker._transport._broadcast_deferred) == 0
    assert sink.enqueued == [task_data]
    assert worker._control_entry_ids[control_id] == (worker._control_broadcast_stream_name, entry_id)
