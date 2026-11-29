"""Tests for BasicWorker: ensure logging drain and graceful stop."""

import asyncio
import logging

import pytest
from scietex.logging import AsyncLoggingHandler

from scietex.service.basic_worker import BasicWorker, ServiceStatus
from scietex.service.config import WorkerConfig
from scietex.service.log_handlers import LoggerStatus
from scietex.service.manager import Manager


@pytest.mark.asyncio
async def test_graceful_shutdown():
    """Start the worker, enqueue some logs, then stop and ensure drain."""
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    # Start worker (initializes logging handlers and managers)
    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    # Put some log messages into the queue
    worker.logger.log(logging.INFO, "first message")
    worker.logger.log(logging.WARNING, "second message")

    # Ensure stop works
    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.STOPPED

    await worker.exit()
    assert worker.events["exit"].is_set()


@pytest.mark.asyncio
async def test_logging_handlers_restartable_after_shutdown():
    """After a shutdown, logging handlers must be marked STOPPED and be
    restarted in place (same instance) on the next start (scietex.logging >= 1.0)."""
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    statuses = worker._logging_lifecycle.statuses
    console = next(h for h in worker.logger.handlers if h.__class__.__name__ == "ConsoleHandler")
    assert statuses.get(console) == LoggerStatus.RUNNING
    first_handler = console

    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.STOPPED
    # Handlers must be recorded as STOPPED after shutdown.
    assert statuses.get(console) == LoggerStatus.STOPPED

    # Restart: the same handler instance is reused and restarted in place.
    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING
    assert statuses.get(console) == LoggerStatus.RUNNING
    second_handler = next(h for h in worker.logger.handlers if h.__class__.__name__ == "ConsoleHandler")
    assert second_handler is first_handler, "handler should be restarted in place, not replaced"

    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.STOPPED


@pytest.mark.asyncio
async def test_initialize_runs_before_managers_start():
    """initialize() must complete before any @Manager-decorated method runs.

    Managers may depend on resources created in initialize() (e.g. a Valkey
    client), so a manager must never race a not-yet-initialized worker.
    """

    class OrderingWorker(BasicWorker):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.order: list[str] = []

        async def initialize(self) -> bool:
            # Yield once so that, if managers were already started (the old,
            # buggy ordering), their first iteration would run before this
            # method records its event.
            await asyncio.sleep(0)
            self.order.append("initialize")
            return True

        @Manager(name="Ordering")
        async def _ordering_manager(self):
            self.order.append("manager")
            # Block so the manager records its event only once per iteration.
            await asyncio.sleep(3600)

    worker = OrderingWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(100):
        if "manager" in worker.order:
            break
        await asyncio.sleep(0.05)

    assert worker.order.index("initialize") < worker.order.index("manager")

    await worker.stop()
    await worker.exit()


@pytest.mark.asyncio
async def test_shutdown_cancellation_forces_stopped():
    """A cancelled shutdown must force STOPPED and allow a clean restart.

    Regression test for AR-017: if the _shutdown task is cancelled mid-shutdown,
    the worker must reach STOPPED (not remain STOPPING) so a later start() is
    not blocked.
    """

    class SlowCleanupWorker(BasicWorker):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.cleanup_started = asyncio.Event()
            self.block_cleanup = True

        async def cleanup(self):
            self.cleanup_started.set()
            if self.block_cleanup:
                await asyncio.sleep(3600)

    worker = SlowCleanupWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    await worker.stop()
    await worker.cleanup_started.wait()
    assert worker.state == ServiceStatus.STOPPING

    stop_task = next(t for t in asyncio.all_tasks() if t.get_name() == "Stop")
    stop_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stop_task

    assert worker.state == ServiceStatus.STOPPED

    # A cancelled shutdown must not block a subsequent start.
    worker.block_cleanup = False
    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.STOPPED


@pytest.mark.asyncio
async def test_signal_handler_no_reentry():
    """Firing the exit handler twice must run only one shutdown (AR-033)."""

    class CountingWorker(BasicWorker):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.shutdown_calls = 0

        async def _shutdown(self):
            self.shutdown_calls += 1
            await super()._shutdown()

    worker = CountingWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    worker._request_exit()
    worker._request_exit()

    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)

    assert worker.state == ServiceStatus.STOPPED
    assert worker.shutdown_calls == 1


@pytest.mark.asyncio
async def test_first_heartbeat_fires_promptly():
    """The first heartbeat must fire promptly, not after a full interval (AR-040)."""

    class HeartbeatWorker(BasicWorker):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.heartbeat_count = 0

        async def heartbeat(self):
            self.heartbeat_count += 1

    worker = HeartbeatWorker(
        WorkerConfig(
            service_name="test_service",
            version="1.0.0",
            heartbeat_interval=5,
        )
    )

    await worker.start()
    # The first beat must fire well before the 5s interval elapses.
    for _ in range(50):
        if worker.heartbeat_count >= 1:
            break
        await asyncio.sleep(0.05)

    assert worker.heartbeat_count >= 1

    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.STOPPED


@pytest.mark.asyncio
async def test_stop_alone_does_not_set_exit_event():
    """A bare stop() runs the full shutdown but must not set the exit event (AR-092).

    The exit event is set only when an exit was requested, so
    ``await worker.stop(); await worker.events["exit"].wait()`` would hang.
    """
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    await worker.stop()
    for _ in range(50):
        if worker.state == ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.05)

    assert worker.state == ServiceStatus.STOPPED
    assert not worker.events["exit"].is_set()
    assert not worker.events["exit_requested"].is_set()


@pytest.mark.asyncio
async def test_exit_sets_exit_event_from_running():
    """exit() from RUNNING must set the exit event and clear exit_requested (AR-092)."""
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    for _ in range(50):
        if worker.state == ServiceStatus.RUNNING:
            break
        await asyncio.sleep(0.05)
    assert worker.state == ServiceStatus.RUNNING

    await worker.exit()
    for _ in range(50):
        if worker.events["exit"].is_set():
            break
        await asyncio.sleep(0.05)

    assert worker.events["exit"].is_set()
    assert worker.state == ServiceStatus.STOPPED
    assert not worker.events["exit_requested"].is_set()


@pytest.mark.asyncio
async def test_cancelled_startup_after_managers_start_unwinds_them():
    """A cancelled startup after managers spawned must unwind them (AR-106).

    Regression test: if the Start task is cancelled after start_managers()
    has spawned manager tasks, the worker must stop those managers before
    forcing STOPPED. Without the unwind, the managers keep running under a
    terminal STOPPED state.
    """

    class RaceWorker(BasicWorker):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.manager_started = asyncio.Event()
            self.manager_cleaned = asyncio.Event()

        @Manager(name="Race")
        async def _race_manager(self):
            self.manager_started.set()
            try:
                await asyncio.sleep(3600)
            finally:
                self.manager_cleaned.set()

        async def _startup(self):
            orig_start_managers = self._manager_runtime.start_managers

            async def _cancel_after_start():
                await orig_start_managers()
                # _startup has no await after start_managers(), so a bare
                # cancel() would be deferred until _startup returns and never
                # reach its cancellation handler. Cancel, then yield once so
                # the cancellation is delivered at this await point, still
                # inside _startup's try block (AR-106).
                task = asyncio.current_task()
                assert task is not None
                task.cancel()
                await asyncio.sleep(0)

            self._manager_runtime.start_managers = _cancel_after_start
            await super()._startup()

    worker = RaceWorker(WorkerConfig(service_name="test_service", version="1.0.0"))

    await worker.start()
    await asyncio.wait_for(worker.manager_started.wait(), timeout=1.0)
    await asyncio.wait_for(worker.manager_cleaned.wait(), timeout=1.0)

    # _force_stopped() runs in the cancelled Start task after the unwind
    # completes; poll until the terminal state lands before asserting.
    for _ in range(50):
        if worker.state is ServiceStatus.STOPPED:
            break
        await asyncio.sleep(0.01)

    assert worker.state is ServiceStatus.STOPPED

    # Startup acquired the async logging handlers before it was cancelled, and a
    # force-stopped worker has no stop()/exit() path that would release them.
    # Stop them here: a console-handler task left running into the event-loop
    # teardown can hang pytest forever on Python 3.10, where asyncio.wait_for
    # may swallow a cancellation delivered at its timeout, so the loop gathers a
    # task that never finishes.
    for handler in worker.logger.handlers:
        if isinstance(handler, AsyncLoggingHandler):
            await handler.stop_logging(timeout=5.0)


def test_active_ttl_derives_from_interval_with_margin():
    """A default active TTL tolerates two missed beats (3x the interval)."""
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0", heartbeat_interval=10))

    assert worker.active_ttl == 30


def test_active_ttl_derivation_clamped_to_minimum():
    """A sub-second interval must not derive a TTL below one second.

    The expiry is written as ``int(ttl)`` seconds, so a derived TTL under one
    second would floor to zero and expire the key immediately.
    """
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0", heartbeat_interval=0.1))

    assert worker.active_ttl == 1


def test_inactive_ttl_derivation_clamped_to_minimum():
    """The inactive TTL is clamped the same way as the active one."""
    worker = BasicWorker(WorkerConfig(service_name="test_service", version="1.0.0", heartbeat_interval=0.1))

    assert worker.inactive_ttl == 1


def test_explicit_active_ttl_is_not_clamped():
    """An explicit TTL is range-checked at construction, not clamped."""
    worker = BasicWorker(
        WorkerConfig(service_name="test_service", version="1.0.0", heartbeat_interval=10, active_ttl=25)
    )

    assert worker.active_ttl == 25
    assert "Race" not in worker.manager_runtime.tasks
