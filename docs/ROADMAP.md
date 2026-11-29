# Roadmap

Planned work for future major versions. Items here are **not** committed to a
release date; they are tracked so architectural decisions made in earlier
versions are not lost. Each entry cites the review finding that motivated it.

## v6.3.0 — Control lanes read through durable consumer groups

**Motivation:** the v5.0.0 control plane read both Valkey control streams with
plain `XREAD` from an in-memory cursor **seeded from the stream tail at the first
read**. A command published in the window between a worker starting and its first
poll sat before the seeded position, so it was silently skipped: the submitter's
task stayed `queued` forever, with no error, no log line, and no way to tell the
command from one that had never been sent. The window is exactly when a client is
most likely to address a worker — it appears in the registry as soon as it
publishes its heartbeat, which happens before the intake loop settles.

**Decision (v6.3.0):** read both control lanes like the task lane, with
`XREADGROUP ">"` in a consumer group, so the **server** holds the read position.

- One group per worker, named `f"{consumer_name}{CONTROL_GROUP_SUFFIX}"` with
  `CONTROL_GROUP_SUFFIX = ":control"`. The suffix is on the *consumer*, not the
  stream, because the broadcast stream is service-scoped: a stream-derived name
  would be identical for every worker and the workers would then compete for
  broadcast entries instead of each receiving every one. `consumer_name` must
  therefore keep `{instance_id}`; no public config key is added.
- Both groups are created in `initialize()`, before the first read and before
  readiness, with `make_stream=True`; `BUSYGROUP` is tolerated (the existing
  position is kept) and logged at `WARNING`, and any other creation error fails
  startup. One INFO line per lane records group, consumer and
  `last-delivered-id`.
- **Directed** group starts at `0-0`: everything in that per-instance stream was
  addressed to this worker, including a command published before the first poll.
  An entry is `XACK`ed (then `XDEL`ed) only after a non-error handler result; a
  crash mid-handler leaves it pending, and nothing reclaims a control pending
  entry (`XAUTOCLAIM` remains data-only). So the directed lane is
  *at-least-once delivery, at-most-once effect* — the effect is abandoned on
  failure, exactly as before.
- **Broadcast** group starts at `$`: a previous boot's commands are never
  replayed. Replay is worse than loss here — a replayed `worker:stop` would stop
  a worker that had just been started. Broadcast is *at-most-once per worker*.
- Shutdown `XGROUP DELCONSUMER`s the directed lane and deletes the directed
  stream; the broadcast group is left in place so an in-process restart resumes
  rather than replays. A non-zero pending count per lane is logged at `WARNING`.

**Known sharp edge (documented, not fixed):** the transport maps every stream-read
error, `NOGROUP` included, to a connection failure and reconnects. A control
group that was never created therefore presents as a reconnect loop (DEBUG
`Failed to fetch/parse control task from Valkey stream: ... NOGROUP ...` on every
poll) instead of a clear configuration error. Check `XINFO GROUPS` on both control
streams and the startup `... control consumer group ready: group=...` line.

**Status: implemented** (v6.3.0). See
[docs/design/control_plane.md](design/control_plane.md) §4.1, §4.2, §4.9 and
[docs/control_plane.md](control_plane.md).

## v6.1.0 — Core settings in the heartbeat

**Motivation:** the API and UI need to display a worker's *effective* core
settings (the eight hot-reloadable fields after the L0–L3 merge) without
submitting a `config:show` task and polling for its result. The heartbeat is
already the liveness record every worker publishes and every client decodes, so
it is the natural carrier.

**Decision (v6.1.0):** `Heartbeat` gains two optional fields —
`core_settings` (the effective values of the eight hot-reloadable fields,
`msgspec.to_builtins` of the resolved snapshot) and `restart_required_fields`
(the concrete config fields that are not hot-reloadable). Both default to
`None` and are populated at every heartbeat write site via a shared
`TransportWorker._heartbeat_core_fields()` helper. Optional, like the version
fields, so the framework's own client keeps decoding heartbeats from workers
that predate them.

**Status: implemented** (v6.1.0).

## v6.0.0 — Layered config merge

**Motivation:** the v4.5.0/AR-117 config model had a single effective layer plus
a separate "declarative" view, and the remote envelope carried a *complete*
`ReloadableSettings` snapshot. That made partial overrides impossible (a producer
had to resend all eight core fields), conflated "inherit" with `None`, and left
the local `config.yml` and the remote source unable to compose field-by-field.

**Decision (v6.0.0):** the config model is four layers — L0 constructor defaults
→ L1 service bootstrap → L2 namespaced `config.yml` → L3 remote source — where
each layer is a **patch dict** merged field-by-field onto the one below, with the
three-state rule (absent = inherit, `null` = clear, value = set). `None` means
exactly one thing — *clear*; "inherit" is *absence*. The wire type is a dict, not
a struct; the merged dict is converted through the concrete struct at the
terminal resolver. `CONFIG_ENVELOPE_VERSION` is now `2`; v1 envelopes are
rejected with `INVALID_CONFIG`. The AR-117 `DeclarativeSettings`/`to_declarative`
helpers are removed; `config:show`'s `declarative_settings` is the merged patch
view ("what is explicitly set"). New public API: `config_merge.py`
(`merge`/`merge_all`/`resolve_section`), `register_section(defaults=, bootstrap=)`,
`seed_bootstrap()`, `current_settings(name)`.

**Status: implemented** (v6.0.0).
See [docs/design/layered_config_merge.md](design/layered_config_merge.md) and
[docs/remote_config.md](remote_config.md).

## v5.0.0 — Task id moves into `TaskData`

**Motivation:** the task id travelled as a sibling of the payload — a Valkey
stream field name, an MQTT 5 user property (`scietex-task-id`), and a separate
argument threaded through every transport hook. That made the id a
transport-level concern with three different encodings, and forced the MQTT
intake path to read the id from a user property before it could decode the
payload. A shared task registry (AR-123) needs the id to be intrinsic to the
task record, not a transport artifact.

**Decision (v5.0.0):** `TaskData` gains `task_id: str` as a **required field
with no default**. The `TaskEnvelope` structure is unchanged and `version`
stays `1`; the payload schema changed instead. A pre-v5 payload (no `task_id`)
fails the inner decode and is rejected — `decode_task_envelope` returns `None`.
This is a deliberate hard cut with no backward compatibility: the
unsupported-vs-malformed distinction (AR-098) is intentionally lost for this
case.

Consequences: the Valkey stream field name becomes the fixed constant
`TASK_FIELD = b"task"`; MQTT drops `TASK_ID_PROPERTY` and `_extract_task_id`
and decodes the envelope first; `MqttInbox.pending()`/`recover()` return
`list[TaskData]`; the transport hooks (`requeue`/`on_started`/`ack`/`on_drain`)
and `TaskSink.enqueue_task` drop their `task_id` sibling argument. The
in-process machinery stays UUID-keyed: `task_data_id(task_data)` in
`task_handler/schemas.py` is the single conversion point. `TaskStatus.task_id`
and `TaskCapabilities.task_id` are unchanged.

**Status: implemented** (v5.0.0).

## v5.0.0 — Cross-worker control plane

**Motivation:** AR-123 (docs/reviews/architecture/2026-09-20-1.md) — control-plane
commands are single-worker-scoped. `task:cancel` cancels only a task running on
the worker that reads the command (a target on another worker returns
`TASK_NOT_RUNNING`); `config:apply`/`config:store`/`config:show` affect only the
reading worker. With a fleet sharing one task source, a cancel silently no-ops
when it lands on the wrong worker, and a config change reaches one worker while
the rest converge only on their next startup/reload. The constraint is
documented as a scope boundary (D0).

**Planned change (D4):** add a durable unified control stream per transport — a
separate stream/topic with its own consumer semantics — carrying all control
commands. Cancel is delivered with per-worker addressing (targeted to the owning
worker); config commands are delivered with broadcast addressing (fan out to
every worker). The dedicated control stream also removes the control/data
head-of-line residual that AR-108's intra-process priority lane leaves at the
transport level.

**Delivered (v5.0.0):** two control channels per transport — a directed one per
worker (`scietex:{service}:control:{instance_id}` /
`scietex/{service}/control/{instance_id}`) and a broadcast one per
service (`scietex:{service}:control` / `scietex/{service}/control`).
Control is read with plain `XREAD` + a `$`-seeded in-memory cursor (no consumer
groups, no PEL, no lease), so a command published while a worker is down is
skipped rather than replayed, and control is never retried. Retention mirrors
the heartbeat: every control `XADD` uses `MAXLEN ~ control_stream_maxlen`, and
the directed stream carries an `active_ttl` refreshed on the heartbeat tick, so
a departed worker's directed stream expires on its own. The producer surface is
the `ControlPublisher` protocol (`direct`/`broadcast`/`resolve_owner`),
implemented as `ValkeyControlPublisher`/`MqttControlPublisher`; `resolve_owner`
reads the Valkey tracking record's `TaskStatus.instance_id` or the MQTT retained
owner marker `scietex/{service}/tasks/{task_id}/owner`. The MQTT inbox is
partitioned into data and control lanes so a saturated data lane cannot delay a
control command; the data lane is the durable store, while the control lane is
in-memory and per-process. The single-worker scope boundary (D0) is lifted.

> **Read model superseded (v6.3.0).** The `XREAD` + `$`-seeded in-memory cursor
> described above lost any command published between worker startup and the first
> poll. Both control lanes now read with `XREADGROUP ">"` in a per-worker group —
> see the v6.3.0 entry. The addressing, producer surface and retention model in
> this entry are unchanged.

**Status: implemented** (v5.0.0). Reference: AR-123.

## v5.0.0 — Worker registry and heartbeat TTL

**Motivation:** AR-123 needs a client-side view of the worker fleet before
cross-worker control routing can be built. The pre-v5 liveness signal was
transport-specific and had no expiry contract: Valkey kept a registry Set plus
per-worker status keys, MQTT published a retained heartbeat with no TTL, and
neither carried the lifetime a consumer should apply. A consumer could not tell
a live worker from a stale entry, and the two transports disagreed on how a
worker left the fleet.

**Decision (v5.0.0):** unify the liveness model around a single expiring
heartbeat and a shared client-side registry.

- `Heartbeat` gains a **required `ttl: float`** field (no default), placed above
  `timestamp`. It carries the lifetime the consumer should apply to the record.
  A pre-v5 heartbeat (no `ttl`) is rejected by the decoder — a deliberate hard
  cut, consistent with the `TaskData.task_id` change.
- **Valkey:** the registry Set is dropped. Enumeration is a `SCAN` over the
  status keys (`scietex:{service}:*:status`); each heartbeat is written with
  `ExpirySet(SEC, active_ttl)`, so a dead worker's key expires on its own.
- **MQTT:** the retained heartbeat carries `MessageExpiryInterval`; a Last Will
  (`Will` + `WillDelayInterval`) publishes `status="inactive"` on an ungraceful
  disconnect, and a reconnect before the delay cancels the Will.
- **Shutdown** sets `status="inactive"` and never deletes the record, so a
  consumer sees a clean departure rather than a silent disappearance.
- **TTL model:** `active` = `2 × heartbeat_interval`, `inactive` =
  `10 × heartbeat_interval`, overridable via `active_ttl`/`inactive_ttl` on
  `WorkerConfig` (bounded `[1, 86400]`, `active_ttl > heartbeat_interval`).
- **Client surface:** a new `scietex.service.client` subpackage exposes
  `WorkerWatcher` (snapshot + async change stream), `WorkerRegistry`, and the
  `WatchBackend` Protocol. Backends are swappable: `PollingBackend` (Valkey
  `SCAN`) and `SubscribeBackend` (MQTT wildcard `workers/+`). The core is
  dependency-free; each backend lives in its transport package.

**Breaking:** `Heartbeat` gains a required `ttl` field, so any consumer decoding
the heartbeat payload must handle it, and pre-v5 payloads are rejected. This is
the second wire break in v5.0.0, alongside `TaskData.task_id`.

**Status: implemented** (v5.0.0). Reference: AR-123.

## v4.6.0 — Heartbeat schema unification

**Motivation:** `ValkeyWorker` published its liveness marker as a `Heartbeat`
struct (`valkey/schemas.py`) while `MqttWorker` published a hand-rolled dict
with a different field set and encoding: MQTT omitted `heartbeat_interval` and
serialized `start_time`/`timestamp` as ISO-8601 strings instead of msgpack
timestamp extensions. Consumers reading both transports saw two incompatible
shapes for the same liveness signal.

**Decision (v4.6.0):** promote the `Heartbeat` struct to the core module
`src/scietex/service/heartbeat.py` and make both workers publish it. The MQTT
registry/heartbeat payload is now the msgpack encoding of the struct (same
field set and field order as Valkey), and `valkey/schemas.py` becomes a
back-compat re-export of the struct.

**Breaking:** MQTT heartbeat/registry consumers see a new `heartbeat_interval`
field and msgpack timestamp extensions instead of ISO-8601 strings; the field
set and order now match Valkey. Migration: consumers decoding the MQTT
registry topic must decode `start_time`/`timestamp` as msgpack timestamps and
should expect the new `heartbeat_interval` field.

**Status: released** (v4.6.0).

## v4.5.1 — Retryable-error status parity

**Motivation:** `ValkeyTransport.ack` published a terminal `failed` tracking
record unconditionally, before its retryable early-return. A retryable error is
requeued before ack, so the task is still in flight; any consumer polling the
tracking key in that window saw a misleading terminal state. `MqttTransport.ack`
already published nothing on the retryable path, so the two transports disagreed
on the observable status of a retried task.

**Decision (v4.5.1):** reorder `ValkeyTransport.ack` to XACK/XDEL the old stream
entry first, then take the retryable early-return (skipping both the terminal
record and the AR-077b lease delete), then write the terminal record and clear
the lease. The non-retryable path still writes the terminal record before
releasing the lease, preserving at-least-once.

**Status: released** (v4.5.1).

## v4.5.0 — Remote configuration

**Motivation:** operators change worker behaviour by editing `valkey.yml`/
`mqtt.yml` or redeploying code; task-processing fields (timeouts, concurrency,
cadence) live only in the `TaskProcessorConfig` constructor. A
transport-delivered configuration channel plus three operator commands
(`config:apply`, `config:store`, `config:show`) lets a running worker be
reconfigured without a restart.

**Decision (v4.5.0):** add a transport-agnostic `ConfigReloader` (core) owning
the validate-before-swap apply/reload/store/show pipeline, with one durable
desired-state location per transport — Valkey key `scietex:{service}:config`
(`GET`/`SET`) and MQTT retained topic `scietex/{service}/config`. Only the eight
core fields in `RELOADABLE_FIELDS` are hot-reloadable; everything else is
restart-required. Opt-in via `TaskProcessorConfig.remote_config_enabled`
(default `False`). Precedence at startup: constructor config < `config.yml` <
remote source; an invalid remote config never fails startup
(availability-first). `register_config_settings(name, struct_type, apply=...)`
is the service-side extension point.

**Status: released** (v4.5.0).
See [docs/design/remote_config.md](design/remote_config.md) and
[docs/remote_config.md](remote_config.md).

**Follow-up (v4.5.0):** AR-100 — the eight reloadable fields now resolve through
a single pure `resolve_reloadable_settings` into one `self._effective` snapshot
on `TaskProcessor`; the private reloadable shadows and the duplicated
`None`/`auto_tune` resolution are removed. No public API change.

**Follow-up (v4.5.0):** AR-102 + AR-113 — the shared `TransportWorker` base
(`src/scietex/service/transport_worker.py`) now owns the client-lock/reconnect
pattern, `TransportHealth` construction, the startup config-apply pipeline, and
the watchdog glue; `ValkeyWorker`/`MqttWorker` extend it and keep only
broker-specific methods. The `TaskTransport` Protocol is reconciled to 8
methods: the dead `release` method is removed and `refresh_leases()`/
`recover_pending_tasks(sink)` are promoted to required Protocol members, so
workers stay protocol-typed with no concrete down-cast.

**Follow-up (v4.5.0):** AR-114 — the per-task `TaskStatus` field-population
matrix now lives once in the core module `src/scietex/service/task_status.py`
(`build_running_status`/`build_terminal_status`); `TaskStatusStore` and
`MqttTransport` both delegate to it, so the two transports can no longer drift.
A parametrized cross-transport equivalence test pins the invariant.

**Follow-up (v4.5.0):** AR-105 — a `ConfigManager` collaborator
(`src/scietex/service/config_manager.py`, internal, not exported) now owns the
`ConfigReloader`, the local `config.yml` path/reads/writes, the attached
`ConfigSource`, and the three `config:*` handler callbacks; `TaskProcessor`
delegates the config lifecycle to it. The three `config:*` handlers are
registered only when `remote_config_enabled=True` — on a disabled worker a
`config:*` task is answered with the permanent "No handler found" result.

**Follow-up (v4.5.0):** AR-104 — bounded timeout-driven requeue: a new
restart-required `TaskProcessorConfig.max_timeout_requeues` ceiling (default 1)
caps the watchdog's timeout requeue loop through a distinct
`TaskExecutor._timeout_requeues` budget; on reaching the ceiling the entry is
acked terminal instead of redelivered indefinitely.

**Follow-up (v4.5.0):** AR-111 — reloader state now resets per run: the new
`ConfigReloader.reset()` clears the run-scoped apply bookkeeping,
`apply_envelope(trusted=True)` skips signature verification for the trusted
local artifact, and `ConfigManager.reset()` (delegating to the reloader) is
called from `TaskProcessor.initialize()` at the run boundary, with
`MqttConfigSource.reset()` clearing the MQTT snapshot — so a reused worker
instance no longer drops the persisted `config.yml` on a second `start()`.

**Follow-up (v4.5.0):** AR-106 — the worker lifecycle state machine is now
guarded: `WorkerLifecycle.state` is no longer settable, and state moves only
through `transition(new_state)` (validated against an allowed-edge table;
illegal edges raise `InvalidStateTransition`) or the unguarded `force_stopped()`
terminal escape. `_wait_until_stopped()` awaits the `_stopped` event (set iff
STOPPED) instead of the 100 ms poll. `ManagerRuntime.stop_managers(reverse=True)` and
`BasicWorker._stop_managers_best_effort()` (called from both cancellation
handlers) unwind managers in reverse start order before forcing STOPPED, so a
cancelled orchestrator no longer strands running managers under STOPPED.

**Follow-up (v4.5.0):** AR-107 — manager registration now converges on one
path. The descriptor-free `ManagerDefinition` value (`__slots__ = ("name",
"method", "cleanup", "owner", "attribute_name")`) is the only type stored in
`MANAGER_REGISTRY_ATTR`, produced by the single private `_record_definition`
primitive that both `Manager.__set_name__` and `register_manager` funnel
through; `Manager` keeps its decorator + descriptor roles and
`ManagerRuntime.iter_manager_definitions()` yields `(name, ManagerDefinition)`.
`BasicWorker`'s built-in Heartbeat/Watchdog managers are now `@Manager`-decorated
methods (`_heartbeat_manager`/`_watchdog_manager`) on the class, and
`register_manager` is a compatibility shim with no in-tree production caller.

**Follow-up (v4.5.0):** AR-116 — the config error taxonomy is now symmetric: a
new permanent `CONFIG_SOURCE_NOT_CONFIGURED` code represents "no source
attached", so the transient "transport down / no config yet" condition is
carried solely by `CONFIG_SOURCE_UNAVAILABLE`; the retryable set is centralized
as `RETRYABLE_ERROR_CODES = frozenset({CONFIG_SOURCE_UNAVAILABLE})`, and
`ConfigReloader.store` now maps a remote store failure to
`CONFIG_SOURCE_UNAVAILABLE` (retryable during a network blip) while
`CONFIG_STORE_FAILED` is local-disk-only.

**Follow-up (v4.5.0):** AR-118 — the `register_config_settings` docstring now
documents the true ordering: section hooks run **before** the core swap
(validate-before-swap), matching the reloader's actual behavior. The code was
already correct; this is a documentation-accuracy fix.

**Follow-up (v4.5.0):** AR-119 — `LoggingLifecycle.statuses` is now keyed by
handler identity (the `AsyncLoggingHandler` instance) instead of `handler.name`
or `__class__.__name__`, and non-async handlers are skipped in both
`start_handlers` and `shut_down_handlers` (never inserted into `statuses`);
three new tests pin the identity keying and the non-async skip.

**Follow-up (v4.5.0):** AR-120 — recovery orchestration is now uniform across the
two transports: a shared `RecoverableTransport` mixin
(`src/scietex/service/transport.py`) owns the `recovered` class attribute and the
`ensure_recovered(sink) -> bool` recovery-once guard, `ValkeyTransport` and
`MqttTransport` inherit it (their duplicated `recovered` flags and inline guards
are deleted), and `MqttWorker.initialize()` no longer recovers eagerly — recovery
runs on the first `fetch` for both transports.

**Follow-up (v4.5.0):** AR-121 — `TaskLeaseManager.acquire` now returns `False`
(defer) on a glide connection error instead of `True`, so
`ValkeyTransport.recover_pending_tasks` leaves the entry pending and reports
recovery incomplete rather than enqueuing an entry this worker never claimed;
the AR-120 `RecoverableTransport.ensure_recovered` guard then retries on the
next `fetch`.

**Follow-up (v4.5.0):** AR-122 — `TaskExecutor.cancel`'s queued branch now pops
`_retry_attempts[target_id]` (symmetrically with the existing AR-104
`_timeout_requeues` pop) before acking, so a task requeued for retry and then
cancelled while still queued no longer leaks its error-path retry budget; a
regression test pins that only the target's budget is cleared.

**Follow-up (v4.5.0):** AR-108 — control-plane commands now run on a dedicated
priority lane: the `task:cancel` and `config:*` types route through
`enqueue_control_task` into `TaskProcessor.__control_queue`; `TaskExecutor`
admits control first through
its keyword-only `control_queue`/`control_concurrency` lane
(`DEFAULT_CONTROL_CONCURRENCY = 4`), and `max_concurrent_tasks` now bounds the
data plane only. The transport drains are control-aware — `InMemoryTransport.fetch`,
`MqttTransport.fetch`/`recover_pending_tasks`, and `ValkeyTransport.fetch` (via a
bounded `_deferred` buffer + `_flush_deferred`) deliver control commands past a
full data lane while preserving data FIFO/backpressure.

**Follow-up (v4.5.0):** AR-109 — `TaskTracker` is now a
`@dataclass(frozen=True, slots=True)` instead of a `msgspec.Struct`, so the
process-local runtime handle (which holds a live `asyncio.Task` and is never
serialized) can no longer be mistaken for a serializable value type. The
constructor, fields, equality, and the `task_handler` re-export are unchanged.

**Follow-up (v4.5.0):** AR-110 — the `ConfigSource.load` contract is now
documented as best-effort current desired state **without waiting for delivery**,
with freshness provenance explicitly transport-inherent (Valkey live `GET` vs
MQTT last recorded snapshot). The MQTT `wait_for_snapshot` is documented as an
intentional transport-specific startup primitive outside the protocol, and the
protocol surface stays exactly `{load, store}` (pinned by a test) so external
structural implementers are unaffected.

**Follow-up (v4.5.0):** AR-112 — the transport is now declared the sole delivery
extension seam. The `TaskProcessor` class docstring points subclassers at
`TaskTransport` (injected via `transport=`) and lists the six legacy hooks
(`fetch_tasks`, `return_task_to_queue`, `on_task_started`, `on_task_completed`,
`_write_task_progress`, `_on_queue_drain_task_processing`) under a
"Compatibility shims" section; each hook docstring carries a "prefer overriding
`TaskTransport.<method>`" note, and `fetch_tasks` documents the override
precedence. A new `tests/task_processor/test_extension_seam.py` pins the seam,
the precedence, and the docstring guidance. `docs/valkey_worker.md` no longer
falsely claims `ValkeyWorker` overrides the hooks (it injects `ValkeyTransport`).

**Follow-up (v4.5.0):** AR-117 — `config:store`/`config:show`/local-file
persistence no longer destroy `None`-means-default and `auto_tune` intent. A
separate declarative view (`DeclarativeSettings`/`DeclarativeSections` +
`to_declarative` in `config_reload.py`) is written to the local `config.yml`
and exposed as `config:show.declarative_settings`, so a store→restart cycle
preserves the operator's declarative config; `config:show.settings` stays the
effective snapshot (AR-100 preserved) and the remote desired-state envelope
stays concrete by design (no `CONFIG_ENVELOPE_VERSION` bump).

> **Superseded by v6.0.0.** The AR-117 declarative view and its
> `DeclarativeSettings`/`to_declarative` helpers were removed in v6.0.0; the
> config model is now the four-layer patch merge (see the v6.0.0 entry above).

## v4.4.0 — MQTT transport

**Motivation:** the framework ships a Valkey transport but no broker-agnostic
alternative. MQTT 5 is a natural second backend: it is widely deployed, has
native user properties (so the task id can travel without touching the
`TaskEnvelope` wire format), and needs no server-side key space.

**Decision (v4.4.0):** add `MqttWorker`/`MqttTransport` mirroring the
`ValkeyWorker`/`ValkeyTransport` split. The transport reuses the core
`TaskTransport`/`TaskSink` protocols, the versioned `TaskEnvelope` wire format,
and the core `TransportHealth` supervisor (hoisted from `valkey/health.py` to
`src/scietex/service/health.py` and re-exported for back-compat). MQTT 5 only;
the task id travels as the `scietex-task-id` user property. Because aiomqtt
v2.5.1 auto-acks at the broker when `on_message` returns, wire QoS 2 is
at-most-once at the application layer; a durable SQLite inbox
(`SqliteMqttInbox`, behind the `MqttInbox` Protocol) restores at-least-once by
persisting every received message before handing it to the processor and
deduping on replay via tombstones, with a cross-process claim/lease so a shared
store is safe across replicas. `inbox_backend="memory"` (or its alias
`"none"`) is the explicit at-most-once opt-out, backed by `MemoryInbox`. There
is no status store: `MqttTransport` publishes retained `TaskStatus` messages and
throttled `TaskProgress` messages to per-task topics (a publisher, not a store —
no read-back API), gated by `status_publish_enabled`; progress also remains
in-process via `TaskCapabilities`. Registry/heartbeat use
retained-message topics (`scietex/{service}/workers/{instance_id}`), and the
log handler owns its own connection, matching `AsyncValkeyHandler`.

**Status: implemented** (v4.4.0, merged to `main`).
See [docs/design/mqtt_worker.md](design/mqtt_worker.md) and
[docs/mqtt_worker.md](mqtt_worker.md).

## v4 — Multi-replica / shared-queue topology

**Motivation:** AR-023 (docs/reviews/architecture/2026-09-06.md). In v3 a
service runs a **single worker**; the Valkey stream/group/consumer key space
embeds `worker_id`, so horizontal scale-out would require replicas to share a
`worker_id`, defeating identity. This is a deliberate v3 constraint, not a bug.

**Planned change:** separate the key space into two namespaces so multiple
replicas can consume one shared queue:

- stream: `scietex:{service}:tasks` (service-scoped, shared across replicas)
- group: `scietex:{service}:task_group` (service-scoped)
- consumer: `scietex:{service}:{instance_id}` (worker-scoped)
- status/heartbeat key: `scietex:{service}:{instance_id}:status` (worker-scoped)
- worker registry: `scietex:{service}:workers` (service-scoped set; SADD on
  startup, SREM on shutdown; liveness is the status-key TTL, not set membership)
- `XAUTOCLAIM` recovery floor raised to `claim_min_idle_ms` (default 1000 ms) so a
  replica's startup recovery does not claim entries a slow-but-alive handler on
  another replica is still processing.

**Breaking:** existing deployed streams/groups under the old per-`worker_id`
names will be orphaned. Consumers must drain/ack old streams before deploying,
or accept redelivery from the old group. Requires a major-version bump.

**Open questions to resolve before design:**
- Delivery semantics across replicas (at-least-once already holds; confirm
  ordering guarantees are not required across consumers).
- Whether `worker_id` remains a meaningful identity when replicas share a queue,
  or whether a separate replica/instance id is needed for status keys.

**Status: implemented** in v4.0.0 (commits `2ebc58e`, `b7b58fc`).

## v4 — Task registration reconciled with task types

**Motivation:** AR-022 (docs/reviews/architecture/2026-09-06.md). Registration
keys passed to `add_task_handler` are unrelated to the task types a handler
declares via `supported_tasks`; dispatch is first-match over `supports()`. The
key is a lifecycle handle, not a dispatch key.

**Decision (v4):** handlers are stateless by design — a handler class is
registered once per worker and holds no per-instance configuration. The
user-supplied `handler_name` key and the `supported_tasks` override argument
are removed: `add_task_handler` takes only the handler class. The lifecycle key
is derived from `handler_class.__name__` (single instance per class); a
duplicate class name raises. The class-level `supported_tasks` declaration is
kept — it is the dispatch contract (`_find_task_handler` routes by
`supports()` membership), not an argument. This drops the multi-key /
multi-instance-per-class capability, which was never exercised (all handlers
are stateless) and which the stateless model does not need.

**Breaking:** the `add_task_handler(handler_name, handler_class, supported_tasks=None)`
signature becomes `add_task_handler(handler_class)`; code that registered the
same class under multiple keys, relied on a custom lifecycle name, or passed a
`supported_tasks` override must adapt. Requires a major-version bump.

**Status: implemented** in v4.0.0 (commits `3400420`, `9c7689f`).

> **Follow-up (AR-053):** the optional keyword-only `name` was later
> re-introduced. The current signature is
> `add_task_handler(handler_class, *, name: str | None = None)` — the
> lifecycle key is the resolved name (`name` if given, otherwise
> `handler_class.__name__`), re-enabling multiple named instances of one
> class. The class-level `supported_tasks` declaration remains the dispatch
> contract (selection is by `supports()` membership, not the key).

## v4 — Error-policy enforcement on task results

**Motivation:** AR-022 (docs/reviews/architecture/2026-09-06.md). The v3 error
taxonomy on `TaskResult` (`retryable`, `requeue`, `retry_count`, `partial`,
`error_code`) is inert: `process_task` produces it, but `handle_task` and the
watchdog ignore it, so the framework cannot act on a handler's retry intent.
The watchdog docstring flags error-path requeue as future work gated on result
availability.

**Decision (v4):** the framework executes a retry **once** per task. When a
task fails (`status="error"`) with `retryable=True`, `handle_task` requeues it
via `return_task_to_queue` before acking the transport entry (XADD then XACK,
preserving at-least-once without duplication). Permanent failures
(`retryable=False`) are acked and dropped. The worker owns only the *execution*
of the requeue; the handler owns the *intent* (only it knows transient vs
permanent). No retry count, cap, or backoff in v4 — retry policy beyond the
single retry is left to the transport/handler.

> **Correction (retry cap now enforced).** The original decision above left the
> "single retry" as an intent with no enforcement: a handler that kept returning
> `retryable=True` was requeued forever. The cap is now enforced in
> `TaskExecutor._apply_retry_policy` as an in-memory per-task-id budget
> (`DEFAULT_MAX_TASK_RETRIES = 1`, `self._retry_attempts`). A second consecutive
> retryable failure is acked as terminal with `retryable=False` (so a durable
> transport does not leave the entry pending for a retry that never comes). The
> budget adds no schema field and is per-execution: a durable transport
> redelivering a previously-requeued task after a restart starts a fresh budget.
> The watchdog's timeout-driven requeue is a separate axis, not gated by this
> budget.

**Taxonomy simplification (breaking):** under retry-once, `retryable` is the
single retry signal. The `requeue` and `retry_count` fields are redundant
(second ways to express the same intent, nothing reads/writes them) and are
dropped from `TaskResult`. `partial` and `error_code` are kept — they are
orthogonal progress/error-reporting fields, not retry fields.

**Raise-path change (breaking):** the default that marks a handler which
*raises* as `retryable=True` is removed. A handler that raises is treated as
permanent (`retryable=False`) unless it explicitly returns a `retryable=True`
result. This removes the infinite-requeue hazard an unhandled exception would
otherwise create under retry-once.

**Breaking:** `TaskResult` schema change (drop `requeue`, `retry_count`) and the
raise-path retryability flip. Requires a major-version bump.

**Status: implemented** in v4.0.0 (commits `3a49b9c`, `fa6a8cc`, `45923d8`).

## v4 — logging and manager modules grouped into subpackages

**Motivation:** the logging and manager subsystems each lived as two loose
top-level modules (`logging.py` + `logging_lifecycle.py`, `manager.py` +
`manager_runtime.py`), splitting one component's code across unrelated files
and obscuring ownership.

**Decision (v4):** group each component into its own subpackage —
`LoggingLifecycle` moves to `log_handlers/lifecycle.py` and `ManagerRuntime` to
`manager/runtime.py` — with each `__init__.py` re-exporting its sibling
module's public API. Pure move, no logic changes.

**Status: implemented** in v4.0.0 (commit `91b0afe`).

> **Follow-up (AR-065):** the `__init__.py` re-exports this grouping introduced
> (`ManagerRuntime` from `manager/__init__.py`, `LoggingLifecycle` from
> `log_handlers/__init__.py`) caused circular imports and were removed. These
> symbols are now importable only from their real homes
> (`scietex.service.manager.runtime.ManagerRuntime`,
> `scietex.service.log_handlers.lifecycle.LoggingLifecycle`).

## v4 — migrate to scietex.logging 2.0.0 API

**Motivation:** upstream `scietex.logging` released a 2.0.0 API that removed
the `AsyncBaseHandler` class the worker's async logging was built on.

**Decision (v4):** replace the removed `AsyncBaseHandler` with
`ConsoleHandler`/`AsyncLoggingHandler`, drop `service_name`/`worker_id`/
`stdout_enable` from `AsyncValkeyHandler`, and bump the `scietex.logging`
floor to `>=2.0.0` across pyproject, source, tests, and docs.

**Status: implemented** in v4.0.0 (commit `03f1f9a`).
