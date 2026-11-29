# AGENTS.md

## Language

**Always use English.** All replies, comments, documentation, commit messages,
and subagent handoffs in this repository must be written in English, regardless
of the OS locale or the user's language. Never switch to another language unless
explicitly asked.

## Quick Start

**Install dependencies:**
```bash
uv sync --extra dev --extra lint --extra test
```

`uv sync` creates a project-local `.venv` with all dependencies.
Run all commands (linters, tests, examples) within this environment.

**Developer commands:**
- `ruff check src/` — Run ruff checks (auto-fix: `ruff check --fix`)
- `ruff format src/` — Format code
- `ty check src/` — Type check on `src`
- `pytest tests/` — Run tests
- `tox` — Run tests with coverage (testing automation)

**Order matters:** `lint -> type -> test` (lint/type must pass before merge)

## Architecture

**Package structure:**
- `src/scietex/service/` — Python package
- `tests/` — Test suite
- `examples/` — Service blueprints (see below)

**Core classes:**
- `BasicWorker` — Base async worker with signal handling, logging, heartbeat, watchdog
- `TaskProcessor` — Extends worker with task queue, concurrent processing, watchdog timeout monitoring
- `ValkeyWorker` — Extends processor with Valkey (Redis) integration via `glide` client
- `MqttWorker` — Extends processor with MQTT 5 integration via `aiomqtt` client

**Transport layer:**
- `TaskTransport` — Protocol for the task-delivery backend (`fetch`/`requeue`/`on_started`/`ack`/`on_progress`/`on_drain`/`refresh_leases`/`recover_pending_tasks`); `TaskProcessor` composes one via the keyword-only `transport=` argument
- `TaskSink` — Protocol for the enqueue surface a transport delivers into (`task_queue_full`/`enqueue_task`)
- `InMemoryTransport` — Default in-process transport (deque-backed; feed it with `submit(task_data)`)
- `ValkeyTransport` (`scietex.service.valkey`) — Valkey-stream implementation, injected automatically by `ValkeyWorker`
- `MqttTransport` (`scietex.service.mqtt`) — MQTT 5 implementation draining a durable sqlite-backed inbox, injected automatically by `MqttWorker`
- The legacy hooks (`fetch_tasks`, `return_task_to_queue`, `on_task_started`, `on_task_completed`, `_write_task_progress`, `_on_queue_drain_task_processing`) remain on `TaskProcessor` as thin delegators to the transport
- **Control lane:** control-plane commands (`task:cancel`, `worker:start`, `worker:stop`, `worker:restart`, `worker:exit`, `config:apply`, `config:store`, `config:show` — the `CONTROL_TASK_NAMES` frozenset in `task_handler/schemas.py`, a catalogue not a routing table) run on a dedicated priority lane (`TaskProcessor.__control_queue`) and are not counted against `max_concurrent_tasks`, which now bounds the **data plane** only; the lane has its own concurrency ceiling (`DEFAULT_CONTROL_CONCURRENCY = 4` in `task_executor.py`). Lane routing is channel-driven, not type-driven: a handler declares `control: ClassVar[bool]` (default `False`) and `add_task_handler` files it in the control registry (`control_task_handlers`) or the data registry (`task_handlers`); a transport addresses the lane through the `TaskSink` surface it calls — `enqueue_control_task` for control, `enqueue_task` for data. Transports deliver control commands even when the data lane is full — `ValkeyTransport` holds un-enqueueable claimed entries in a bounded in-memory `_deferred` buffer.
- **Control-plane scope:** control-plane commands are addressed by channel, not by the data lane. Each transport has two control channels: a **directed** one per worker (`ValkeyTransport`: `scietex:{service}:control:{instance_id}`; `MqttTransport`: `scietex/{service}/control/{instance_id}`) and a **broadcast** one per service (`scietex:{service}:control` / `scietex/{service}/control`). A `task:cancel` or `worker:*` directed at the owning worker acts on that worker; a broadcast `config:apply`/`config:store`/`config:show` reaches every worker. Submitters address commands through the `ControlPublisher` protocol (`direct`/`broadcast`/`resolve_owner`), implemented per transport as `ValkeyControlPublisher`/`MqttControlPublisher`. Control is read with plain `XREAD` + a `$`-seeded in-memory cursor (no consumer groups), so a command published while a worker is down is skipped, not replayed; control is never retried. Retention mirrors the heartbeat: every control `XADD` uses `MAXLEN ~ control_stream_maxlen`, and the directed stream carries an `active_ttl` refreshed on the heartbeat tick, so a departed worker's directed stream expires on its own.
- **Control-plane producer surface:** `ControlPublisher` (`scietex.service.control`) is the transport-agnostic producer protocol; `ValkeyControlPublisher` (`scietex.service.valkey.control`) and `MqttControlPublisher` (`scietex.service.mqtt.control`) are the concrete implementations. `resolve_owner(task_id)` maps a task to its owning worker's `instance_id` — Valkey reads the tracking record's `TaskStatus.instance_id`, MQTT reads the retained owner marker `scietex/{service}/tasks/{task_id}/owner`. A publish failure is raised, never swallowed: a silently dropped command is a silently scoped one.

**Transport health (core, `scietex.service.health`):**
- `TransportHealth` — connection-health supervisor: aggregates failures, owns the single reconnect path, logs one CRITICAL per sustained outage; exposed via `ValkeyWorker.transport_health` and `MqttWorker.transport_health`. Hoisted from `valkey/health.py` to core in v4.4.0 and re-exported from `scietex.service.valkey.health` for back-compat.

**Remote configuration (core, `scietex.service.config_reload`):**
- `ConfigReloader` — transport-agnostic owner of the apply/reload/store/show pipeline (validate-before-swap, serialized behind an `asyncio.Lock`, replay protection). Calls back into the processor through injected callables; imports no transport package and no processor type.
- `ConfigSource` — core Protocol (`load`/`store`) both transports implement to deliver the desired-state envelope.
- `ConfigEnvelope` / `ConfigSections` / `DeclarativeSections` — frozen `forbid_unknown_fields` structs carrying patch dicts (`core: dict | None`, `services: dict[str, dict]`); `ReloadableSettings` is the resolved terminal snapshot; `RELOADABLE_FIELDS` is the eight-field hot-reload allowlist. `CONFIG_ENVELOPE_VERSION = 2` (v1 rejected).
- `ValkeyConfigSource` (`valkey/config_source.py`) — durable key `scietex:{service}:config` via `GET`/`SET`; `MqttConfigSource` (`mqtt/config_source.py`) — retained topic `scietex/{service}/config` via snapshot + retained publish.
- Built-in `config:apply` / `config:store` / `config:show` handlers (`task_handler/config.py`) plus the `register_config_settings(name, struct_type, apply=..., defaults=..., bootstrap=...)` extension point on `TaskProcessor` (L0 defaults + L1 bootstrap), with `seed_config_bootstrap()` / `current_config_settings(name)` for the layered merge.

**Valkey collaborators (internal, `scietex.service.valkey`):**
- `TaskLeaseManager` (`lease.py`) — per-entry lease store (`key`/`write`/`acquire`/`delete`/`refresh`)
- `TaskStatusStore` (`tracking.py`) — per-task status records (`record_running`/`record_terminal`/`update_progress`)
- `ValkeyConfigSource` (`config_source.py`) — durable-key `ConfigSource` for remote config (`load` does a live `GET`, `store` does `SET`)
- `ValkeyWorker.__init__(config=None, *, client_factory=None)` — `client_factory` is an async `(GlideClientConfiguration) -> Awaitable[GlideClient]` used by `connect()`, defaulting to `GlideClient.create`

**MQTT collaborators (internal, `scietex.service.mqtt`):**
- `MqttInbox` (`inbox.py`) — Protocol for the durable inbox (`put`/`mark_in_flight`/`mark_terminal`/`pending`/`recover`/`prune_expired`/`claim`/`release`/`refresh`/`close`); `SqliteMqttInbox` is the durable sqlite-backed implementation (a WAL-mode SQLite database with `entries` and `tombstones` tables)
- `MqttTransport` (`transport.py`) — drains the inbox into the processor queue, re-publishes on `requeue`, marks entries terminal on `ack`; publishes retained `TaskStatus` messages and throttled `TaskProgress` messages to per-task topics (a status publisher, not a store — no read-back API)
- `MqttConfigSource` (`config_source.py`) — retained-topic `ConfigSource` for remote config (`record`/`wait_for_snapshot`/`load`/`store`; `store` publishes retained with an optional `config_ttl` message-expiry)
- `MqttWorker.__init__(config=None, *, client_factory=None)` — `client_factory` is an async `(MqttConfig) -> Awaitable[Client]` used by `connect()`, defaulting to `_create_client`, which builds an `aiomqtt.Client` (MQTT 5) and enters its async context
- `AsyncMqttHandler` — log handler that owns its own connection (no `client=`), matching `AsyncValkeyHandler`

## Service Entry Points

Run examples with:
```bash
python -m examples.basic_worker           # BasicWorker
python -m examples.manager_cleanup        # @Manager with a cleanup= callable (AR-067)
python -m examples.manager_collision      # @Manager name-collision warning (AR-068)
python -m examples.task_processor         # TaskProcessor
python -m examples.named_task_handlers    # TaskProcessor with named handler instances (AR-053)
python -m examples.stateful_handler       # TaskProcessor with a stateful handler (shared state via **handler_kwargs)
python -m examples.valkey_async_service   # ValkeyWorker (requires valkey-glide)
python -m examples.valkey_pubsub_worker   # ValkeyWorker + PubSub control channels (requires valkey-glide)
python -m examples.valkey_perf            # ValkeyWorker throughput benchmark (requires valkey-glide)
python -m examples.progress_and_cancel    # TaskProcessor + progress reporting and cancellation (requires valkey-glide)
python -m examples.mqtt_worker            # MqttWorker (requires aiomqtt)
python -m examples.mqtt_perf              # MqttWorker throughput benchmark (requires aiomqtt)
python -m examples.remote_config          # MqttWorker remote configuration (requires aiomqtt)
```

**Worker lifecycle:**
1. `await worker.start()` — Initialize, start managers, set state=RUNNING
2. Managers run until `await worker.exit()` (triggered by SIGINT/SIGTERM)
3. `await worker.stop()` — Graceful shutdown: stop managers, cleanup, stop loggers
4. Wait for exit: `await worker.events["exit"].wait()`

## Configuration

**Config directory precedence:**
1. `conf_dir` argument (if provided and is a directory)
2. `SCIETEX_CONFIG_DIR` environment variable
3. `$XDG_CONFIG_HOME/scietex/`
4. `~/.config/scietex/`
5. `/etc/scietex/`
6. `/usr/local/etc/scietex/`
7. `./config/` (current working directory)
8. `~/.config/scietex/` — created if none of the above exist

The first existing directory is used; if none exist, `~/.config/scietex/`
is created.

**Valkey config:**
- Reads `valkey.yml` from config dir (YAML, uses `msgspec.yaml.decode`)
- Raises RuntimeError if the file is present but invalid; creates defaults only if missing
- Read deferred to first `connect()` (AR-066): constructing `ValkeyWorker()` with no explicit `valkey_config` does not touch the filesystem
- `ValkeyWorkerConfig.valkey_config` is `ValkeyConfig | None` (the raw-`GlideClientConfiguration` fallback was removed); PubSub listening is expressed via `ValkeyConfig.pubsub_config` (`ValkeyPubSubConfig(listening=..., parse_control_message=...)`)
- `ValkeyWorkerConfig.task_lease_ttl: int | None = None` — lease lifetime in seconds, bounds `[1, 86400]`; `None` derives `max(1, int(max(2*heartbeat_interval, 3*watchdog_interval)))`
- `ValkeyWorkerConfig.log_stream_name` defaults to `scietex:{service}:{instance_id}:log`, with `{service}` and `{instance_id}` substituted at construction — a **breaking change** from the previous shared `scietex:log`; explicitly setting `log_stream_name="scietex:log"` pins the old shared stream
- `ValkeyWorkerConfig.config_key` defaults to `scietex:{service}:config` — the durable desired-state key for remote config, `{service}` substituted at construction
- `ValkeyWorkerConfig.heartbeat_key` defaults to `scietex:{service}:{instance_id}:status` — the worker heartbeat key, `{service}` and `{instance_id}` substituted at construction; a custom template must keep the `:status` suffix and the `scietex:{service}:` prefix, or the worker-registry `SCAN` (`scietex:{service}:*:status`) will not find it
- `ValkeyWorkerConfig.task_stream_name` defaults to `scietex:{service}:tasks` — the task stream, `{service}` substituted at construction
- `ValkeyWorkerConfig.task_group_name` defaults to `scietex:{service}:task_group` — the consumer group, `{service}` substituted at construction
- `ValkeyWorkerConfig.consumer_name` defaults to `scietex:{service}:{instance_id}` — the consumer identifier, `{service}` and `{instance_id}` substituted at construction
- Install extras: `uv sync --extra valkey` or `pip install "scietex.service[valkey]"`

**MQTT config:**
- Reads `mqtt.yml` from config dir (YAML, uses `msgspec.yaml.decode`)
- Raises RuntimeError if the file is present but invalid; creates defaults only if missing
- Read deferred to first `connect()` (AR-066): constructing `MqttWorker()` with no explicit `mqtt_config` does not touch the filesystem
- `MqttWorkerConfig.mqtt_config` is `MqttConfig | None`; `MqttConfig` fields: `host`, `port`, `username`, `password`, `identifier`, `keepalive`, `clean_start`, `session_expiry_interval`, `transport`, `timeout`, `tls_insecure`, `tls_context`
- `MqttWorkerConfig` fields: `task_topic` (`scietex/{service}/tasks`), `task_qos` (default 2), `inbox_backend` (`"memory"`/`"none"`/`"sqlite"`, default `"sqlite"`), `inbox_path`, `inbox_ttl` (default 86400, range `[1, 2592000]`, `None` disables expiry), `log_topic` (`scietex/{service}/{instance_id}/log`), `log_qos` (default 0), `log_retain`, `status_publish_enabled` (default `True`), `status_topic_prefix` (default `scietex/{service}/tasks`), `status_qos` (default 1, range `[0, 2]`), `status_ttl` (default 86400, range `[1, 2592000]`, `None` disables expiry), `progress_qos` (default 0, range `[0, 2]`), `progress_min_interval` (default 1.0, range `[0.0, 3600.0]`), `progress_min_delta` (default 0.0, range `[0.0, 100.0]`), `config_topic` (`scietex/{service}/config`), `config_qos` (default 1, range `[0, 2]`), `config_ttl` (default 86400, range `[1, 2592000]`, `None` disables expiry)
- MQTT 5 only; the task id travels inside the encoded `TaskData` (its required `task_id` field), not as a separate user property
- Delivery semantics: aiomqtt v2.5.1 auto-acks at the broker when `on_message` returns, so wire QoS 2 is at-most-once at the app layer; the durable sqlite inbox restores at-least-once by persisting every received message before processing and deduping on replay via tombstones. `inbox_backend="memory"` (or its alias `"none"`) is the explicit at-most-once opt-out, backed by `MemoryInbox`
- No status store: `MqttTransport` publishes retained `TaskStatus` messages and throttled `TaskProgress` messages to per-task topics (`scietex/{service}/tasks/{task_id}/status` default QoS 1 retained, `.../progress` default QoS 0 not retained) — a publisher with no read-back API, not a store; `status_publish_enabled=False` restores the no-op; progress also remains in-process via `TaskCapabilities`
- Registry/heartbeat use retained-message topics `scietex/{service}/workers/{instance_id}`
- Install extras: `uv sync --extra mqtt` or `pip install "scietex.service[mqtt]"`

**Remote configuration:**
- Opt-in via `TaskProcessorConfig.remote_config_enabled=True` (default `False`); adds `config_file` (`"config.yml"`), `config_signing_key` (HMAC, `None` disables), and `config_startup_timeout` (MQTT bounded snapshot wait, default 2.0, range `[0.0, 60.0]`)
- Delivery: one durable desired-state location per transport — Valkey key `scietex:{service}:config` (`GET`/`SET`), MQTT retained topic `scietex/{service}/config`; commands travel as tasks (`config:apply`/`config:store`/`config:show`) through the existing pipeline
- Precedence at startup: constructor defaults (L0) < service bootstrap (L1) < `config.yml` (L2) < remote source (L3); invalid remote config never fails startup (availability-first)
- The payload is a `ConfigEnvelope` (msgpack, version `2`) wrapping **patch dicts** — a partial `core` patch plus optional registered service-section patches. Three-state rule: absent = inherit, `null` = clear, value = set. Only the 8 core fields (`max_concurrent_tasks`, `task_manager_sleep_time`, `task_queue_manager_sleep_time`, `task_handler_start_timeout`, `task_handler_stop_timeout`, `task_timeout`, `task_queue_fetch_timeout`, `task_cancellation_timeout`) are hot-reloadable — everything else is restart-required and unrepresentable remotely
- Extension point: `worker.register_config_settings(name, struct_type, apply=..., defaults=..., bootstrap=...)` adds a custom service settings struct (L0 base) + optional L1 bootstrap + apply hook without the core knowing its fields
- Full guide: `docs/remote_config.md`

## Task Handler System

**Workflow:**
1. Register handler: `processor.add_task_handler(HandlerClass)` — an optional keyword-only `name` (`add_task_handler(HandlerClass, name="...")`) lets multiple instances of one class coexist under distinct keys
2. Handler `supports(task_type)` must return `True`
3. Handler `is_ready` (initialized) required before processing
4. `handle(task_data, *, capabilities=...)` returns `TaskResult`; report progress via `capabilities.report_progress(value)`

**Task schemas (msgspec.Struct):**
- `TaskData`: `task_id: str`, `task: str`, `timeout: TaskTimeout`, `canceled_action: "requeue"|"discard"`, `payload: bytes`
- `TaskResult`: `status: "success"|"error"`, `error: str`, `payload: bytes`, `processed_at: datetime`, `error_code: str`, `retryable: bool`, `partial: bool`
- `TaskTimeout`: `timeout: float | None`, `timeout_action: "requeue"|"discard"`
- `TaskEnvelope`: `version: int = 1`, `data: bytes` — versioned transport envelope; encode/decode via `task_handler.wire` (`encode_task_envelope`/`decode_task_envelope`)
- `TaskStatus`: per-task tracking record — `task_id`, `service`, `task`, `status: "queued"|"running"|"completed"|"failed"|"cancelled"`, `progress: TaskProgress`, `result`, `data`, `error`, `error_code`, `created_at`/`updated_at`, `instance_id`
- `TaskProgress`: `progress: bool = False`, `value: float = 0.0` — granular progress; `value` is meaningful only when `progress` is True
- `CancelReason`: `Literal["deliberate", "timeout", "shutdown"]` — why a task was cancelled
- `TASK_CANCEL_TASK_NAME`: built-in `task:cancel` task-name string, served by `CancelTaskHandler`
- `CancelTaskRequest`: `target_task_id: str`, `reason: str = ""` — payload of a `task:cancel` task
- `CancelTaskResponse`: `target_task_id: str`, `outcome: str` — payload returned by a successful `task:cancel`
- `WORKER_START_TASK_NAME` / `WORKER_STOP_TASK_NAME` / `WORKER_RESTART_TASK_NAME` / `WORKER_EXIT_TASK_NAME`: built-in `worker:start`/`worker:stop`/`worker:restart`/`worker:exit` task-name strings, served by `WorkerControlHandler`
- `WorkerControlRequest`: `reason: str = ""` — payload of a `worker:*` task
- `WorkerControlResponse`: `action: str`, `accepted: bool = True` — payload returned by a successful `worker:*` task; the transition runs in the background, so `accepted` reports acceptance, not completion
- `CONTROL_TASK_NAMES`: the canonical enumeration of built-in control task names — a catalogue, not a routing table (routing is channel-driven)

## Testing

**Run tests:**
- All tests: `pytest tests/`
- Specific test file: `pytest tests/test_<name>.py`, or a package module: `pytest tests/valkey/test_lease.py`, `pytest tests/task_processor/test_cancellation.py`
- With coverage: `tox` (runs pytest with coverage reporting)

**Test helpers:**
- `pytest-asyncio` enabled
- Valkey worker tests live in `tests/valkey/` and mock `GlideClient` via a shared `DummyClient` in `tests/valkey/_helpers.py` — no Valkey server required for unit tests

**Integration tier (opt-in, real servers):**
- `tests/valkey/integration/` and `tests/mqtt/integration/` run end-to-end flows against a real server: worker start → enqueue → process → ack, control-plane directed/broadcast routing, MQTT inbox durability across reconnect. They prove what the mocked unit tests structurally cannot.
- Gated by env vars; unset means the whole directory skips, so the default suite stays hermetic:
  - `SCIETEX_TEST_VALKEY_URL` (`host:port`, default port 6379)
  - `SCIETEX_TEST_MQTT_HOST` / `SCIETEX_TEST_MQTT_PORT` (default 1883)
- Run them with: `SCIETEX_TEST_VALKEY_URL=localhost:6379 SCIETEX_TEST_MQTT_HOST=localhost pytest tests/`
- CI runs both tiers via the `redis` and `mosquitto` service containers in `.github/workflows/python-package.yml`.
- A skipped integration tier is **not** a green run: `-ra` prints the skip reason in every summary, and a "N passed, M skipped" tail says nothing about the tier that did not execute. Report which env-gated contours actually ran.
- The mocked unit tests remain the primary coverage; the integration tier is additive, never a replacement.

## Quirks & Gotchas

- **Import-time `ImportError` in `scietex.service.valkey` is swallowed** — package remains importable without `valkey-glide`; a non-`ImportError` bug (e.g. a broken glide install) propagates
- **Logging is async** — uses `ConsoleHandler` and `AsyncValkeyHandler` (both subclass `AsyncLoggingHandler`); shutdown has timeout
- **Manager restart** — fails restarts automatically on error (except `CancelledError`), up to `manager_max_retries` consecutive failures (default 5), after which it gives up
- **Valkey stream names:** `scietex:{service_name}:tasks` with group `scietex:{service_name}:task_group`
- **Transport seam:** `TaskProcessor` composes a `TaskTransport` (default `InMemoryTransport`); `ValkeyWorker` injects `ValkeyTransport`. The six legacy delivery hooks remain as thin delegators, so subclass overrides still work
- **Timeout defaults:** `task_timeout` (config `TaskProcessorConfig.task_timeout`) = 3s, `heartbeat_interval` = 10s, `watchdog_interval` = 1s
- **Python 3.10+ required** (per `requires-python = ">=3.10"`)
