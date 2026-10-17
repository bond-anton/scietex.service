"""Tests for the typed worker configuration objects (AR-046)."""

import logging
import os
from pathlib import Path

import msgspec
import pytest

from scietex.service.config import (
    DEFAULT_MANAGER_SLEEP_TIME,
    DEFAULT_MAX_CONCURRENT_TASKS,
    DEFAULT_TASK_CANCELLATION_TIMEOUT,
    DEFAULT_TASK_HANDLER_START_TIMEOUT,
    DEFAULT_TASK_HANDLER_STOP_TIMEOUT,
    DEFAULT_TASK_QUEUE_FETCH_TIMEOUT,
    DEFAULT_TASK_TIMEOUT,
    TaskProcessorConfig,
    WorkerConfig,
    resolve_reloadable_settings,
)
from scietex.service.config_reload import ReloadableSettings
from scietex.service.valkey.config import ValkeyConfig, ValkeyWorkerConfig


def test_worker_config_defaults_are_none():
    """A default WorkerConfig leaves all timing/retry fields None (the worker
    resolves them to the DEFAULT constants at read time)."""
    cfg = WorkerConfig()
    assert cfg.service_name == "service"
    assert cfg.version == "0.0.1"
    assert cfg.conf_dir is None
    assert cfg.logging_level == logging.DEBUG
    assert cfg.heartbeat_interval is None
    assert cfg.watchdog_interval is None
    assert cfg.logger_handler_timeout is None
    assert cfg.manager_shutdown_timeout is None
    assert cfg.manager_max_retries is None
    assert cfg.manager_restart_backoff is None


def test_worker_config_accepts_conf_dir_path():
    """conf_dir accepts a pathlib.Path at construction (msgspec stores it as an
    opaque custom type)."""
    cfg = WorkerConfig(conf_dir=Path("/tmp"))
    assert cfg.conf_dir == Path("/tmp")


def test_worker_config_in_range_values_accepted():
    cfg = WorkerConfig(
        heartbeat_interval=5,
        watchdog_interval=2,
        logger_handler_timeout=3,
        manager_shutdown_timeout=4,
        manager_max_retries=10,
        manager_restart_backoff=0.5,
    )
    assert cfg.heartbeat_interval == 5
    assert cfg.manager_max_retries == 10


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("heartbeat_interval", 0.0),
        ("heartbeat_interval", 601),
        ("watchdog_interval", 0.0),
        ("watchdog_interval", 601),
        ("logger_handler_timeout", 0.5),
        ("logger_handler_timeout", 11),
        ("manager_shutdown_timeout", 0.5),
        ("manager_shutdown_timeout", 11),
        ("manager_max_retries", -1),
        ("manager_max_retries", 101),
        ("manager_restart_backoff", -1),
        ("manager_restart_backoff", 61),
    ],
)
def test_worker_config_out_of_range_raises(field_name, value):
    with pytest.raises(msgspec.ValidationError):
        WorkerConfig(**{field_name: value})


@pytest.mark.parametrize(
    "service_name",
    [
        "",
        "has space",
        "has:colon",
        "has/slash",
        "-leading-dash",
        ".leading-dot",
        "a" * 256,
    ],
)
def test_worker_config_invalid_service_name_raises(service_name):
    """A name that is not a valid Valkey key discriminator is rejected.

    A colon in particular would produce a five-segment heartbeat key that
    discovery silently skips, hiding the worker.
    """
    with pytest.raises(msgspec.ValidationError):
        WorkerConfig(service_name=service_name)


@pytest.mark.parametrize(
    "service_name",
    ["svc", "example-worker", "ModbusService", "a.b_c-d", "a" * 255],
)
def test_worker_config_valid_service_name_accepted(service_name):
    cfg = WorkerConfig(service_name=service_name)
    assert cfg.service_name == service_name


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("max_concurrent_tasks", 0),
        ("task_manager_sleep_time", 0.0001),
        ("task_manager_sleep_time", 2),
        ("task_queue_manager_sleep_time", 0.0001),
        ("task_queue_manager_sleep_time", 2),
        ("task_handler_start_timeout", 0),
        ("task_handler_start_timeout", 61),
        ("task_handler_stop_timeout", 0),
        ("task_handler_stop_timeout", 61),
    ],
)
def test_task_processor_config_out_of_range_raises(field_name, value):
    with pytest.raises(msgspec.ValidationError):
        TaskProcessorConfig(**{field_name: value})


def test_task_processor_config_in_range_values_accepted():
    cfg = TaskProcessorConfig(
        queue_size=10,
        max_concurrent_tasks=5,
        task_manager_sleep_time=0.5,
        task_queue_manager_sleep_time=0.5,
        task_handler_start_timeout=30,
        task_handler_stop_timeout=30,
    )
    assert cfg.queue_size == 10
    assert cfg.max_concurrent_tasks == 5


def test_task_processor_config_timing_fields_default_none():
    """The task-level timing fields default to None (resolved by the worker at
    read time to their DEFAULT_* constants)."""
    cfg = TaskProcessorConfig()
    assert cfg.task_timeout is None
    assert cfg.task_queue_fetch_timeout is None
    assert cfg.task_cancellation_timeout is None


def test_task_processor_config_remote_config_defaults():
    """Remote-config fields default to disabled, the standard config.yml name,
    no signing key, and no startup timeout."""
    cfg = TaskProcessorConfig()
    assert cfg.remote_config_enabled is False
    assert cfg.config_file == "config.yml"
    assert cfg.config_signing_key is None
    assert cfg.config_startup_timeout is None


def test_task_processor_config_timing_fields_in_range_accepted():
    cfg = TaskProcessorConfig(
        task_timeout=10,
        task_queue_fetch_timeout=0.5,
        task_cancellation_timeout=2,
    )
    assert cfg.task_timeout == 10
    assert cfg.task_queue_fetch_timeout == 0.5
    assert cfg.task_cancellation_timeout == 2


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        # task_timeout: below the positive min (0.1) but above the unbounded
        # sentinel (<= 0) is invalid; above the max is invalid.
        ("task_timeout", 0.05),
        ("task_timeout", 3601),
        ("task_queue_fetch_timeout", 0.005),
        ("task_queue_fetch_timeout", 61),
        ("task_cancellation_timeout", 0.05),
        ("task_cancellation_timeout", 61),
        ("config_startup_timeout", -1.0),
        ("config_startup_timeout", 61.0),
    ],
)
def test_task_processor_config_timing_fields_out_of_range_raises(field_name, value):
    with pytest.raises(msgspec.ValidationError):
        TaskProcessorConfig(**{field_name: value})


@pytest.mark.parametrize("value", [0, -1, -5])
def test_task_timeout_unbounded_sentinel_accepted(value):
    """task_timeout <= 0 is the unbounded sentinel (watchdog never cancels) and
    must pass validation instead of being rejected by the [0.1, 3600] bound."""
    cfg = TaskProcessorConfig(task_timeout=value)
    assert cfg.task_timeout == value


@pytest.mark.parametrize("value", [-1, 101])
def test_task_processor_config_max_timeout_requeues_out_of_range_raises(value):
    """max_timeout_requeues outside [0, 100] is rejected at construction."""
    with pytest.raises(msgspec.ValidationError):
        TaskProcessorConfig(max_timeout_requeues=value)


@pytest.mark.parametrize("value", [0, 100, None])
def test_task_processor_config_max_timeout_requeues_accepted(value):
    """max_timeout_requeues accepts the bounds 0/100 and the None default."""
    cfg = TaskProcessorConfig(max_timeout_requeues=value)
    assert cfg.max_timeout_requeues == value


@pytest.mark.parametrize("value", [0.0, 60.0])
def test_config_startup_timeout_boundaries_accepted(value):
    cfg = TaskProcessorConfig(config_startup_timeout=value)
    assert cfg.config_startup_timeout == value


def test_config_is_immutable():
    cfg = WorkerConfig()
    with pytest.raises(AttributeError):
        setattr(cfg, "heartbeat_interval", 5)


# --------------------------------------------------------------------------- #
# resolve_reloadable_settings (AR-100).
# --------------------------------------------------------------------------- #


def _default_settings() -> ReloadableSettings:
    """The ReloadableSettings a fully-default config must resolve to."""
    return ReloadableSettings(
        max_concurrent_tasks=DEFAULT_MAX_CONCURRENT_TASKS,
        task_manager_sleep_time=DEFAULT_MANAGER_SLEEP_TIME,
        task_queue_manager_sleep_time=DEFAULT_MANAGER_SLEEP_TIME,
        task_handler_start_timeout=DEFAULT_TASK_HANDLER_START_TIMEOUT,
        task_handler_stop_timeout=DEFAULT_TASK_HANDLER_STOP_TIMEOUT,
        task_timeout=DEFAULT_TASK_TIMEOUT,
        task_queue_fetch_timeout=DEFAULT_TASK_QUEUE_FETCH_TIMEOUT,
        task_cancellation_timeout=DEFAULT_TASK_CANCELLATION_TIMEOUT,
    )


def test_resolve_reloadable_settings_all_none_uses_defaults():
    """A fully-default config resolves every field to its DEFAULT_* constant."""
    assert resolve_reloadable_settings(TaskProcessorConfig()) == _default_settings()


def test_resolve_reloadable_settings_explicit_values_win():
    """Explicit values pass through unchanged."""
    cfg = TaskProcessorConfig(
        max_concurrent_tasks=7,
        task_manager_sleep_time=0.5,
        task_queue_manager_sleep_time=0.6,
        task_handler_start_timeout=11.0,
        task_handler_stop_timeout=12.0,
        task_timeout=13.0,
        task_queue_fetch_timeout=14.0,
        task_cancellation_timeout=15.0,
    )
    assert resolve_reloadable_settings(cfg) == ReloadableSettings(
        max_concurrent_tasks=7,
        task_manager_sleep_time=0.5,
        task_queue_manager_sleep_time=0.6,
        task_handler_start_timeout=11.0,
        task_handler_stop_timeout=12.0,
        task_timeout=13.0,
        task_queue_fetch_timeout=14.0,
        task_cancellation_timeout=15.0,
    )


def test_resolve_reloadable_settings_unbounded_task_timeout_preserved():
    """A non-positive task_timeout is the unbounded sentinel, not the default."""
    resolved = resolve_reloadable_settings(TaskProcessorConfig(task_timeout=0))
    assert resolved.task_timeout == 0
    assert resolved.task_timeout != DEFAULT_TASK_TIMEOUT


def test_resolve_reloadable_settings_auto_tune_logs_info(caplog):
    """auto_tune with no explicit max derives from the CPU count and logs the
    INFO line once (logger=None stays silent)."""
    logger = logging.getLogger("scietex.service.tests.resolve")
    with caplog.at_level(logging.INFO):
        resolved = resolve_reloadable_settings(TaskProcessorConfig(auto_tune=True), logger=logger)
    assert resolved.max_concurrent_tasks == max(1, os.cpu_count() or 1)
    assert "Auto-tuned max_concurrent_tasks to" in caplog.text

    # logger=None is pure: no logging output.
    caplog.clear()
    with caplog.at_level(logging.INFO):
        resolve_reloadable_settings(TaskProcessorConfig(auto_tune=True))
    assert "Auto-tuned max_concurrent_tasks to" not in caplog.text


def test_valkey_worker_config_task_fetch_batch_size_raises_below_one():
    with pytest.raises(msgspec.ValidationError):
        ValkeyWorkerConfig(valkey_config=ValkeyConfig(), task_fetch_batch_size=0)


def test_valkey_worker_config_defaults():
    cfg = ValkeyWorkerConfig()
    assert cfg.valkey_config is None
    assert cfg.log_stream_name == "scietex:{service}:{instance_id}:log"
    assert cfg.task_fetch_batch_size == 10
    assert cfg.claim_min_idle_ms is None
    assert cfg.task_lease_ttl is None


def test_valkey_worker_config_claim_min_idle_ms_in_range_accepted():
    cfg = ValkeyWorkerConfig(valkey_config=ValkeyConfig(), claim_min_idle_ms=5000)
    assert cfg.claim_min_idle_ms == 5000


@pytest.mark.parametrize("value", [0, 3_600_001])
def test_valkey_worker_config_claim_min_idle_ms_out_of_range_raises(value):
    with pytest.raises(msgspec.ValidationError):
        ValkeyWorkerConfig(valkey_config=ValkeyConfig(), claim_min_idle_ms=value)


def test_valkey_worker_config_task_lease_ttl_in_range_accepted():
    cfg = ValkeyWorkerConfig(valkey_config=ValkeyConfig(), task_lease_ttl=30)
    assert cfg.task_lease_ttl == 30


@pytest.mark.parametrize("value", [0, 86_401])
def test_valkey_worker_config_task_lease_ttl_out_of_range_raises(value):
    with pytest.raises(msgspec.ValidationError):
        ValkeyWorkerConfig(valkey_config=ValkeyConfig(), task_lease_ttl=value)
