"""Regression tests for the control-lane dropped-command bug (AR-123).

Before the durable-consumer-group fix, ``ValkeyTransport`` read both control
streams with plain ``XREAD`` and seeded the cursor from the stream tail on the
first read. Any control command published between worker startup and that first
read was skipped. The fix reads both lanes with ``XREADGROUP ">"`` from
per-worker groups whose positions the server persists.

The delivery regressions create the control groups explicitly (using the
worker's derived group name) before publishing, so the same test runs against
the pre-fix source: the group is simply unused there because ``XREAD`` does not
consult it, and the tail-seeded cursor still loses the entry.

The remaining tests cover what the fix depends on: group creation is idempotent
across restarts and keeps the position, a raising handler never ``XACK``s, and
the broadcast lane does not replay a command to a restarted worker on the same
group.
"""

import asyncio
import logging
import time
from typing import cast
from uuid import uuid4

import pytest

from scietex.service import ValkeyWorker
from scietex.service.task_handler.basic import TaskHandler
from scietex.service.task_handler.capabilities import TaskCapabilities
from scietex.service.task_handler.schemas import TaskData, TaskResult, TaskTimeout, task_data_id
from scietex.service.valkey._glide import GlideClient, RequestError, StreamGroupOptions
from scietex.service.valkey.config import ValkeyConfig, ValkeyWorkerConfig
from scietex.service.valkey.control import ValkeyControlPublisher

from ._helpers import DummyClient, _SharedStreams

_SERVICE = "svc"
#: ``CONTROL_GROUP_SUFFIX`` in ``config.py``. Spelled out rather than imported
#: so this module also imports against the pre-fix source, which lacks it.
_CONTROL_GROUP_SUFFIX = ":control"


class _CountingControlHandler(TaskHandler):
    """Control handler that records each handled command."""

    control = True

    def __init__(self, name, context, *, handled: list[str]):
        super().__init__(name, context)
        self._handled = handled

    @property
    def supported_tasks(self) -> list[str]:
        return ["count_control"]

    async def handle(self, task_data: TaskData, *, capabilities: TaskCapabilities) -> TaskResult:
        self._handled.append(task_data.task_id)
        return TaskResult(status="success")


class _FailingControlHandler(TaskHandler):
    """Control handler that records the attempt then raises, so the command
    settles as an error without being acknowledged."""

    control = True

    def __init__(self, name, context, *, attempts: list[str]):
        super().__init__(name, context)
        self._attempts = attempts

    @property
    def supported_tasks(self) -> list[str]:
        return ["fail_control"]

    async def handle(self, task_data: TaskData, *, capabilities: TaskCapabilities) -> TaskResult:
        self._attempts.append(task_data.task_id)
        raise ValueError("control handler failure")


def _control_command(task: str) -> TaskData:
    """Build a control command for a test handler registered on the control lane."""
    return TaskData(
        task_id=str(uuid4()),
        task=task,
        payload=b"{}",
        timeout=TaskTimeout(timeout=None, timeout_action="discard"),
        canceled_action="discard",
    )


def _control_group_name(worker: ValkeyWorker) -> str:
    """The group name ``initialize()`` derives: consumer name + the suffix."""
    return f"{worker._consumer_name}{_CONTROL_GROUP_SUFFIX}"


async def _ensure_group(client: DummyClient, stream_name: str, group_name: str, start_id: str) -> None:
    """Create a group like ``initialize()`` does, tolerating an existing one."""
    try:
        await client.xgroup_create(
            stream_name,
            group_name,
            start_id,
            StreamGroupOptions(make_stream=True),
        )
    except RequestError as exc:
        assert "BUSYGROUP" in str(exc)


async def _prepare_worker(
    backend: _SharedStreams,
    *,
    consumer_name: str | None = None,
) -> tuple[ValkeyWorker, DummyClient]:
    """Build a worker whose data and control groups exist in ``backend``.

    The control groups are created explicitly with the name ``initialize()``
    would derive, so the delivery tests do not depend on the fixed worker
    creating them itself.
    """
    config_kwargs: dict = {"service_name": _SERVICE, "valkey_config": ValkeyConfig()}
    if consumer_name is not None:
        config_kwargs["consumer_name"] = consumer_name
    client = DummyClient(streams=backend)
    worker = ValkeyWorker(ValkeyWorkerConfig(**config_kwargs))
    worker._client = client
    # Skip startup recovery: the fake backend's XAUTOCLAIM result is the
    # client's canned ``None``, not a recoverable pending list.
    worker._transport.recovered = True
    group = _control_group_name(worker)
    await _ensure_group(client, worker._task_stream_name, worker._task_group_name, "0-0")
    await _ensure_group(client, worker._control_stream_name, group, "0-0")
    await _ensure_group(client, worker._control_broadcast_stream_name, group, "$")
    return worker, client


def _publisher_for(worker: ValkeyWorker, backend: _SharedStreams) -> ValkeyControlPublisher:
    """Publisher bound to the worker's own stream names.

    The worker's names are already formatted, so the publisher's
    ``{instance_id}`` substitution is a no-op and the routing cannot drift from
    what the worker reads.
    """
    return ValkeyControlPublisher(
        client=cast(GlideClient, DummyClient(streams=backend)),
        control_stream_name=worker._control_stream_name,
        control_broadcast_stream_name=worker._control_broadcast_stream_name,
        control_stream_maxlen=1000,
        status_key_prefix=f"scietex:{_SERVICE}:task",
        logger=logging.getLogger("test_control_consumer_groups"),
    )


async def _wait_until(predicate, *, timeout: float = 2.0) -> None:
    """Poll ``predicate`` until it returns truthy, failing after ``timeout``."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition not met within timeout")


@pytest.mark.asyncio
async def test_directed_command_published_before_first_read_is_handled():
    """A directed command published before the worker's first poll is delivered.

    The group exists at ``0-0`` before the publish (as ``initialize()`` creates
    it). Pre-fix, the first read ignored the group and seeded its cursor at the
    stream tail, losing the entry; the handler then never ran.
    """
    backend = _SharedStreams()
    worker, _client = await _prepare_worker(backend)
    handled: list[str] = []
    worker.add_task_handler(_CountingControlHandler, handled=handled)
    await worker._start_task_handler("_CountingControlHandler")

    command = _control_command("count_control")
    await _publisher_for(worker, backend).direct(worker.instance_id, command)

    delivered = await worker.fetch_tasks()
    assert delivered is True, "directed command published before the first read was dropped"
    assert worker._control_entry_ids[task_data_id(command)][0] == worker._control_stream_name
    await worker._executor.run_once()
    await _wait_until(lambda: len(handled) == 1)
    await _wait_until(lambda: not worker.running_tasks)

    assert handled == [command.task_id]


@pytest.mark.asyncio
async def test_broadcast_command_published_before_first_read_is_handled():
    """A broadcast command published before the worker's first poll is delivered.

    The broadcast group exists at the stream start before the publish (it is
    created on an empty stream, so ``$`` resolves to ``0-0``). Pre-fix, the
    first read seeded the cursor at the tail and lost the entry.
    """
    backend = _SharedStreams()
    worker, _client = await _prepare_worker(backend)
    handled: list[str] = []
    worker.add_task_handler(_CountingControlHandler, handled=handled)
    await worker._start_task_handler("_CountingControlHandler")

    command = _control_command("count_control")
    await _publisher_for(worker, backend).broadcast(command)

    delivered = await worker.fetch_tasks()
    assert delivered is True, "broadcast command published before the first read was dropped"
    assert worker._control_entry_ids[task_data_id(command)][0] == worker._control_broadcast_stream_name
    await worker._executor.run_once()
    await _wait_until(lambda: len(handled) == 1)
    await _wait_until(lambda: not worker.running_tasks)

    assert handled == [command.task_id]


@pytest.mark.asyncio
async def test_control_group_creation_is_idempotent_and_keeps_position():
    """Re-running group creation, or a second worker on the same streams,
    tolerates ``BUSYGROUP`` without resetting a group's position."""
    backend = _SharedStreams()
    worker, client = await _prepare_worker(backend)
    publisher = _publisher_for(worker, backend)
    group = _control_group_name(worker)
    directed = worker._control_stream_name
    broadcast = worker._control_broadcast_stream_name

    await publisher.direct(worker.instance_id, _control_command("count_control"))
    await publisher.broadcast(_control_command("count_control"))
    assert await worker.fetch_tasks() is True
    directed_entry = backend.entry_ids(directed)[-1]
    broadcast_entry = backend.entry_ids(broadcast)[-1]
    assert backend.group_position(directed, group) == directed_entry
    assert backend.group_position(broadcast, group) == broadcast_entry

    # Second initialization on the same client: the groups already exist.
    assert await worker._create_control_groups(client) is True
    assert backend.group_position(directed, group) == directed_entry
    assert backend.group_position(broadcast, group) == broadcast_entry
    assert len(backend.xinfo_groups(directed)) == 1
    assert len(backend.xinfo_groups(broadcast)) == 1

    # A replacement worker resolving to the same consumer adopts the existing
    # groups instead of recreating them at the start or the stream tail.
    replacement, replacement_client = await _prepare_worker(backend, consumer_name=worker._consumer_name)
    assert await replacement._create_control_groups(replacement_client) is True
    assert backend.group_position(directed, group) == directed_entry
    assert backend.group_position(broadcast, group) == broadcast_entry
    assert len(backend.xinfo_groups(directed)) == 1
    assert len(backend.xinfo_groups(broadcast)) == 1


@pytest.mark.asyncio
async def test_raising_control_handler_leaves_entry_pending_without_ack():
    """A handler failure leaves the entry pending and unacked; a later command
    still acks normally, so the control loop survived the failure."""
    backend = _SharedStreams()
    worker, client = await _prepare_worker(backend)
    attempts: list[str] = []
    handled: list[str] = []
    worker.add_task_handler(_FailingControlHandler, attempts=attempts)
    await worker._start_task_handler("_FailingControlHandler")
    worker.add_task_handler(_CountingControlHandler, handled=handled)
    await worker._start_task_handler("_CountingControlHandler")

    publisher = _publisher_for(worker, backend)
    stream = worker._control_stream_name
    group = _control_group_name(worker)

    failing = _control_command("fail_control")
    await publisher.direct(worker.instance_id, failing)
    failed_entry = backend.entry_ids(stream)[-1]
    assert await worker.fetch_tasks() is True
    await worker._executor.run_once()
    await _wait_until(lambda: len(attempts) == 1)
    await _wait_until(lambda: not worker.running_tasks)

    assert client.acked == [], "a failed control handler must not XACK"
    assert client.deleted == [], "a failed control handler must not XDEL"
    assert backend.xpending(stream, group)[0] == 1
    assert failed_entry in backend.entry_ids(stream)

    succeeding = _control_command("count_control")
    await publisher.direct(worker.instance_id, succeeding)
    succeeded_entry = backend.entry_ids(stream)[-1]
    assert await worker.fetch_tasks() is True
    await worker._executor.run_once()
    await _wait_until(lambda: len(handled) == 1)
    await _wait_until(lambda: not worker.running_tasks)

    assert handled == [succeeding.task_id]
    assert client.acked == [(stream, group, [succeeded_entry])]
    # Only the failed command is still pending; the successful one was acked.
    assert backend.xpending(stream, group)[0] == 1
    assert failed_entry in backend.entry_ids(stream)
    assert succeeded_entry not in backend.entry_ids(stream)


@pytest.mark.asyncio
async def test_broadcast_command_is_not_replayed_to_restarted_worker_on_same_group():
    """A restarted worker on the same group does not handle a broadcast command
    again, even though the entry is still in the stream.

    The first worker's failing handler leaves the entry unacked and in the
    stream, so a fresh group at ``0-0`` would redeliver it. Only the persisted
    group position can prevent the replay.
    """
    backend = _SharedStreams()
    consumer_name = f"scietex:{_SERVICE}:replay"
    worker, _client = await _prepare_worker(backend, consumer_name=consumer_name)
    attempts: list[str] = []
    worker.add_task_handler(_FailingControlHandler, attempts=attempts)
    await worker._start_task_handler("_FailingControlHandler")

    stream = worker._control_broadcast_stream_name
    group = _control_group_name(worker)
    await _publisher_for(worker, backend).broadcast(_control_command("fail_control"))
    entry_id = backend.entry_ids(stream)[-1]

    assert await worker.fetch_tasks() is True
    await worker._executor.run_once()
    await _wait_until(lambda: len(attempts) == 1)
    await _wait_until(lambda: not worker.running_tasks)
    assert entry_id in backend.entry_ids(stream), "the failed entry must remain for the replay proof"
    assert backend.xpending(stream, group)[0] == 1
    assert backend.group_position(stream, group) == entry_id

    # Same consumer => same group. The entry is still in the stream, so a
    # replay can only be prevented by the group's advanced position.
    restarted, restarted_client = await _prepare_worker(backend, consumer_name=consumer_name)
    assert await restarted._create_control_groups(restarted_client) is True
    restarted_attempts: list[str] = []
    restarted.add_task_handler(_FailingControlHandler, attempts=restarted_attempts)
    await restarted._start_task_handler("_FailingControlHandler")

    assert await restarted.fetch_tasks() is False, "broadcast command was replayed after a restart"
    assert restarted_attempts == []
    assert entry_id in backend.entry_ids(stream)
    assert backend.group_position(stream, group) == entry_id
