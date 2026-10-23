"""Transport-agnostic heartbeat schema for worker liveness.

The :class:`Heartbeat` struct is the single wire shape every broker-backed
worker publishes to signal liveness, so ``ValkeyWorker`` and ``MqttWorker``
cannot drift on the payload. It is msgpack-encoded as a map, so fields are
keyed by name: reordering them does not change the wire bytes. Adding a
required field does — a payload written before that field existed fails to
decode, which is how the v5 ``ttl`` addition rejects pre-v5 heartbeats. Adding
an optional field is wire-compatible in both directions: old readers ignore the
key, and old payloads decode to the field's default. The version fields below
are optional for exactly that reason.

Serialized as msgpack, the struct is stored per transport as:

- ``ValkeyWorker``: at ``scietex:{service}:{instance_id}:status`` with a TTL of
  ``Heartbeat.ttl`` seconds.
- ``MqttWorker``: retained on ``scietex/{service}/workers/{instance_id}`` with
  a ``MessageExpiryInterval`` of ``Heartbeat.ttl`` seconds.

``ttl`` is carried in the payload rather than derived by the reader: the
producer owns the TTL policy (its own interval and grace multiplier), so
encoding it keeps the two transports from drifting and spares every client
from re-deriving it.
"""

from datetime import datetime, timezone
from typing import Literal

import msgspec

__all__ = ["Heartbeat"]


class Heartbeat(msgspec.Struct, frozen=True):
    """Worker liveness marker published by both broker-backed workers.

    Args:
        service: Name of the publishing service.
        instance_id: Unique identifier of the worker instance.
        status: Current worker status — ``"active"`` or ``"inactive"``.
        heartbeat_interval: Interval in seconds between heartbeats.
        start_time: UTC timestamp when the worker started.
        ttl: Lifetime in seconds of this entry, resolved by the producer from
            its configured TTL (or the ``2 ×``/``10 ×`` interval multipliers).
            Readers evict the entry once ``ttl`` has elapsed since
            ``timestamp``; the broker enforces the same bound independently.
        queue_depth: Tasks waiting in the producer's data-plane queue.
        running_tasks: Tasks the producer is currently processing.
        tasks_per_second: Sliding-window completion rate (completions in the
            last ``window`` seconds divided by ``window``).
        service_version: Version of the publishing service package, or
            ``None`` for a producer that does not report one.
        framework_version: Version of the ``scietex.service`` framework the
            worker runs on, or ``None`` for a producer that does not report
            one.
        core_settings: Effective values of the eight hot-reloadable core
            fields (``msgspec.to_builtins`` of the resolved snapshot), or
            ``None`` for a producer that does not report them.
        restart_required_fields: Names of the concrete config fields that are
            not hot-reloadable (they require a restart to change), or ``None``
            for a producer that does not report them.
        config_source: Label of the layer that last applied the effective
            config (``"default"``, ``"file"``, ``"remote"``, or ``"inline"``),
            or ``None`` for a producer that does not report it. ``"file"``
            means the worker is running on its local ``config.yml`` snapshot
            (L2) rather than a remote delivery (L3).
        config_revision: Revision of the last successfully applied config, or
            ``None`` for a producer that does not report it.
        config_hash: Hash of the last successfully applied config, or ``None``
            for a producer that does not report it.
        timestamp: UTC timestamp of this heartbeat entry (defaults to
            ``datetime.now(timezone.utc)`` at construction time).
    """

    service: str
    instance_id: str
    status: Literal["active", "inactive"]
    heartbeat_interval: float
    start_time: datetime
    # Required, no default: a pre-v5 heartbeat (no ttl) must fail decode rather
    # than silently adopt a default that may not match the producer's interval.
    # Must stay above ``timestamp`` — a required field cannot follow the
    # ``default_factory`` field.
    ttl: float
    # Required for the same reason as ``ttl``: a producer that omits a metrics
    # field must be rejected rather than silently reporting zeros, so a
    # pre-metrics heartbeat cannot drift into the registry unnoticed. They sit
    # above ``timestamp`` for the same default_factory ordering constraint.
    queue_depth: int
    running_tasks: int
    tasks_per_second: float
    # Optional, unlike ttl/metrics: the framework's own client decodes
    # heartbeats from workers that may predate these fields, so they must not
    # be required. A producer that omits them reports None rather than a
    # misleading default.
    service_version: str | None = None
    framework_version: str | None = None
    # Optional for the same reason as the version fields: the framework's own
    # client decodes heartbeats from workers that may predate these fields, so
    # a payload without them reports None rather than failing to decode. They
    # sit above ``timestamp`` for the same default_factory ordering constraint.
    core_settings: dict[str, int | float] | None = None
    restart_required_fields: list[str] | None = None
    # Optional for the same reason as the fields above: a worker that predates
    # config provenance omits them and decodes to None rather than failing.
    config_source: str | None = None
    config_revision: int | None = None
    config_hash: str | None = None
    timestamp: datetime = msgspec.field(default_factory=lambda: datetime.now(timezone.utc))
