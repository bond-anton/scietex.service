"""Valkey configuration schemas and YAML loader for ``scietex.service``.

Defines typed configuration structures (``ValkeyConfig``, ``ValkeyBaseConfig``,
``ValkeyAdvancedConfig``, etc.) that map to ``glide`` client configuration
objects. Includes ``read_valkey_config()`` for YAML file loading and
``generate_glide_config()`` for converting schemas to ``GlideClientConfiguration``.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec
from msgspec import field

from .._validation import validate_range
from ..config import TaskProcessorConfig
from ._glide import (
    AdvancedGlideClientConfiguration,
    BackoffStrategy,
    ConfigurationError,
    GlideClientConfiguration,
    NodeAddress,
    ProtocolVersion,
    PubSubMsg,
    ReadFrom,
    ServerCredentials,
    TlsAdvancedConfiguration,
)


class ValkeyNode(msgspec.Struct, frozen=True):
    """Represents a single Valkey server node.

    Args:
        host: Hostname or IP address of the node.
        port: Port number the node listens on.
    """

    host: str = "localhost"
    port: int = 6379


class ValkeyUserCredentials(msgspec.Struct, frozen=True):
    """Authentication credentials for a Valkey server.

    Args:
        username: User name for authentication.
        password: Password for authentication.
    """

    username: str
    password: str


class ValkeyBackoffStrategy(msgspec.Struct, frozen=True):
    """Exponential backoff strategy for Valkey reconnection attempts.

    Args:
        num_of_retries: Maximum number of reconnection attempts.
        factor: Multiplicative factor for backoff calculation.
        exponent_base: Base for the exponential backoff function.
        jitter_percent: Optional jitter percentage to avoid thundering herd.
    """

    num_of_retries: int
    factor: int
    exponent_base: int
    jitter_percent: int | None = None

    @property
    def reconnect_strategy(self) -> BackoffStrategy:
        """Create a :class:`~glide.BackoffStrategy` from these settings."""
        return BackoffStrategy(
            num_of_retries=self.num_of_retries,
            factor=self.factor,
            exponent_base=self.exponent_base,
            jitter_percent=self.jitter_percent,
        )


class ValkeyTlsAdvancedConfiguration(msgspec.Struct, frozen=True):
    """TLS configuration for Valkey connections.

    Args:
        use_insecure_tls: Skip certificate verification (not recommended
            for production).
        root_pem_cacerts: PEM-encoded CA certificates for custom trust
            store.
    """

    use_insecure_tls: bool = False
    root_pem_cacerts: str | None = None

    def to_tls_advanced_config(self) -> TlsAdvancedConfiguration:
        """Convert to a :class:`~glide.TlsAdvancedConfiguration` instance.

        Encodes ``root_pem_cacerts`` to bytes if provided.
        """
        return TlsAdvancedConfiguration(
            use_insecure_tls=self.use_insecure_tls,
            root_pem_cacerts=self.root_pem_cacerts.encode() if self.root_pem_cacerts else None,
        )


class ValkeyAdvancedConfig(msgspec.Struct, frozen=True):
    """Advanced connection settings for the Valkey client.

    Args:
        connection_timeout: Connection timeout in milliseconds.
        tcp_nodelay: Disable Nagle's algorithm for lower latency.
        tls_config: TLS configuration for encrypted connections.
    """

    connection_timeout: int | None = 10_000
    tcp_nodelay: bool | None = None
    tls_config: ValkeyTlsAdvancedConfiguration = ValkeyTlsAdvancedConfiguration()

    def to_advanced_config(self) -> AdvancedGlideClientConfiguration:
        """Convert to an :class:`~glide.AdvancedGlideClientConfiguration` instance.

        Recursively converts ``tls_config`` if present.
        """
        return AdvancedGlideClientConfiguration(
            connection_timeout=self.connection_timeout,
            tcp_nodelay=self.tcp_nodelay,
            tls_config=self.tls_config.to_tls_advanced_config() if self.tls_config else None,
        )


class ValkeyPubSubConfig(msgspec.Struct, frozen=True):
    """PubSub control-message subscription settings.

    Args:
        listening: If ``True``, subscribe to the service-specific
            (``scietex:{service_name}``) and broadcast
            (``scietex:broadcast``) channels.
        parse_control_message: Optional callback invoked for each message
            received on a subscribed channel. Runtime-only: it cannot be
            expressed in ``valkey.yml`` and serializes as ``null``. A
            ``listening: true`` loaded from YAML subscribes with
            ``callback=None`` and drops messages.
    """

    listening: bool = False
    parse_control_message: Callable[[PubSubMsg, Any], None] | None = None


class ValkeyBaseConfig(msgspec.Struct, frozen=True):
    """Basic Valkey connection configuration.

    Maps to ``glide`` client settings including addresses, credentials,
    TLS, read preferences, and reconnection behavior.

    Args:
        nodes: List of server node addresses.
        user_credentials: Authentication credentials.
        use_tls: Enable TLS encryption.
        request_timeout: Request timeout in milliseconds.
        database_id: Logical database index.
        client_name: Client identifier sent to the server.
        inflight_requests_limit: Maximum concurrent unacknowledged requests.
        client_az: Availability zone for cloud deployments.
        lazy_connect: Defer connection until first command.
        read_from: Read preference (``"PRIMARY"``, ``"PRIMARY_PREFERRED"``, etc.).
        backoff_strategy: Reconnection backoff configuration.
        protocol: Protocol version (``"RESP2"`` or ``"RESP3"``).
    """

    nodes: list[ValkeyNode] = field(default_factory=lambda: [ValkeyNode(host="localhost", port=6379)])
    user_credentials: ValkeyUserCredentials | None = None
    use_tls: bool = False
    request_timeout: int | None = 5_000
    database_id: int | None = None
    client_name: str | None = None
    inflight_requests_limit: int | None = None
    client_az: str | None = None
    lazy_connect: bool | None = None
    read_from: str = "PRIMARY"
    backoff_strategy: ValkeyBackoffStrategy | None = None
    protocol: str = "RESP3"

    @property
    def addresses(self) -> list[NodeAddress]:
        """Create :class:`~glide.NodeAddress` instances for all configured nodes."""
        return [NodeAddress(node.host, node.port) for node in self.nodes]

    @property
    def credentials(self) -> ServerCredentials | None:
        """Create :class:`~glide.ServerCredentials` from stored user credentials.

        Returns ``None`` if ``user_credentials`` is not set or if credential
        construction raises a :class:`~glide.ConfigurationError`.
        """
        if self.user_credentials:
            try:
                return ServerCredentials(
                    password=self.user_credentials.password,
                    username=self.user_credentials.username,
                )
            except ConfigurationError:
                return None
        return None

    @property
    def reconnect_strategy(self) -> BackoffStrategy | None:
        """Create a :class:`~glide.BackoffStrategy` from the configured backoff settings.

        Returns ``None`` if ``backoff_strategy`` is not set.
        """
        if self.backoff_strategy:
            return self.backoff_strategy.reconnect_strategy
        return None


class ValkeyConfig(msgspec.Struct, frozen=True):
    """Top-level Valkey configuration combining base, advanced, and PubSub settings.

    Args:
        base_config: Basic connection parameters.
        advanced_config: Advanced connection settings.
        pubsub_config: PubSub control-message subscription settings.
    """

    base_config: ValkeyBaseConfig = ValkeyBaseConfig()
    advanced_config: ValkeyAdvancedConfig = ValkeyAdvancedConfig()
    pubsub_config: ValkeyPubSubConfig = ValkeyPubSubConfig()


#: Lower bound (ms) for ``claim_min_idle_ms``.
MIN_CLAIM_MIN_IDLE_MS: int = 1
#: Upper bound (ms) for ``claim_min_idle_ms``.
MAX_CLAIM_MIN_IDLE_MS: int = 3_600_000
#: Default idle floor (ms) before ``XAUTOCLAIM`` reclaims a pending entry.
DEFAULT_CLAIM_MIN_IDLE_MS: int = 1000
#: Lower bound (s) for ``task_tracking_ttl``.
MIN_TASK_TRACKING_TTL: int = 1
#: Upper bound (s) for ``task_tracking_ttl`` (30 days).
MAX_TASK_TRACKING_TTL: int = 30 * 24 * 3600
#: Default tracking-record TTL in seconds (24 hours).
DEFAULT_TASK_TRACKING_TTL: int = 24 * 3600
#: Lower bound (s) for ``task_lease_ttl``.
MIN_TASK_LEASE_TTL: int = 1
#: Upper bound (s) for ``task_lease_ttl`` (24 hours).
MAX_TASK_LEASE_TTL: int = 24 * 3600
#: Lower bound for ``control_stream_maxlen``.
MIN_CONTROL_STREAM_MAXLEN: int = 1
#: Upper bound for ``control_stream_maxlen``.
MAX_CONTROL_STREAM_MAXLEN: int = 100_000
#: Default approximate max length per control stream (``MAXLEN ~``).
DEFAULT_CONTROL_STREAM_MAXLEN: int = 1000
#: Suffix appended to the resolved ``consumer_name`` to derive the consumer
#: group each worker reads its control streams in. It is a suffix on the
#: consumer rather than on the stream so that every worker gets its own group
#: on the service-scoped broadcast stream: a consumer group delivers each entry
#: to exactly one consumer, so a shared group would collapse the broadcast
#: fan-out. ``consumer_name`` must therefore keep ``{instance_id}``.
CONTROL_GROUP_SUFFIX: str = ":control"
#: Lower bound for ``log_stream_maxlen``.
MIN_LOG_STREAM_MAXLEN: int = 1
#: Upper bound for ``log_stream_maxlen``.
MAX_LOG_STREAM_MAXLEN: int = 100_000
#: Default approximate max length per log stream (``MAXLEN ~``).
DEFAULT_LOG_STREAM_MAXLEN: int = 10_000


class ValkeyWorkerConfig(TaskProcessorConfig, frozen=True):
    """Immutable configuration for a :class:`~scietex.service.valkey.worker.ValkeyWorker`.

    Extends :class:`~scietex.service.config.TaskProcessorConfig` with the
    Valkey-specific fields. Its ``valkey_config`` field references the optional
    :class:`ValkeyConfig` type, which is why this struct lives here rather than
    in the always-imported core :mod:`scietex.service.config` module.

    Args:
        valkey_config: A :class:`ValkeyConfig` schema. ``None`` means the
            worker reads ``valkey.yml`` from its config directory.
        log_stream_name: Name of the Valkey stream used for log entries.
            Both ``{service}`` and ``{instance_id}`` are replaced, so each
            worker logs to its own stream by default.
        log_stream_maxlen: Approximate maximum number of entries retained per
            log stream via ``XADD ... MAXLEN ~ N`` (``[1, 100000]``). ``None``
            leaves the stream unbounded.
        config_key: Name of the durable Valkey key holding the desired-state
            remote config. ``{service}`` is replaced with the service name.
        task_fetch_batch_size: Maximum number of stream entries read per
            ``XREADGROUP`` call (``>= 1``).
        claim_min_idle_ms: Idle floor in milliseconds before ``XAUTOCLAIM``
            reclaims a pending entry during startup recovery (``[1, 3600000]``).
        task_tracking_ttl: TTL in seconds for per-task tracking records
            (``[1, 2592000]``). ``None`` uses ``DEFAULT_TASK_TRACKING_TTL``.
        task_lease_ttl: TTL in seconds for per-entry leases (``[1, 86400]``).
            ``None`` derives it from the heartbeat/watchdog cadence as
            ``max(1, int(max(2 * heartbeat_interval, 3 * watchdog_interval)))``.
        control_stream_name: Name of the per-worker directed control stream.
            Both ``{service}`` and ``{instance_id}`` are replaced. The stream is
            read in the worker's control group, whose name is the resolved
            ``consumer_name`` plus ``CONTROL_GROUP_SUFFIX``.
        control_broadcast_stream_name: Name of the service-scoped broadcast
            control stream. ``{service}`` is replaced. Each worker reads it in
            its own control group (see ``CONTROL_GROUP_SUFFIX``) so every worker
            still receives every entry.
        control_stream_maxlen: Maximum number of entries retained per control
            stream via ``XADD ... MAXLEN ~ N`` (``[1, 100000]``).
        heartbeat_key: Name of the Valkey key holding this worker's heartbeat.
            Both ``{service}`` and ``{instance_id}`` are replaced. The
            worker-registry discovery path SCANs ``scietex:{service}:*:status``,
            so a custom template must keep the ``:status`` suffix and the
            ``scietex:{service}:`` prefix, or the worker becomes invisible to
            watchers.
        task_stream_name: Name of the Valkey stream used for task entries.
            ``{service}`` is replaced with the service name.
        task_group_name: Name of the consumer group used for task fetching.
            ``{service}`` is replaced with the service name.
        consumer_name: Consumer identifier within the task group. Both
            ``{service}`` and ``{instance_id}`` are replaced. It is also the
            base of the control-lane consumer group name (with
            ``CONTROL_GROUP_SUFFIX`` appended), so ``{instance_id}`` must be
            kept: a constant consumer name would make workers compete for the
            broadcast stream instead of each receiving every command.
    """

    valkey_config: "ValkeyConfig | None" = None
    log_stream_name: str = "scietex:{service}:{instance_id}:log"
    log_stream_maxlen: int | None = DEFAULT_LOG_STREAM_MAXLEN
    config_key: str = "scietex:{service}:config"
    task_fetch_batch_size: int = 10
    claim_min_idle_ms: int | None = None
    task_tracking_ttl: int | None = None
    task_lease_ttl: int | None = None
    control_stream_name: str = "scietex:{service}:control:{instance_id}"
    control_broadcast_stream_name: str = "scietex:{service}:control"
    control_stream_maxlen: int = DEFAULT_CONTROL_STREAM_MAXLEN
    heartbeat_key: str = "scietex:{service}:{instance_id}:status"
    task_stream_name: str = "scietex:{service}:tasks"
    task_group_name: str = "scietex:{service}:task_group"
    consumer_name: str = "scietex:{service}:{instance_id}"

    def __post_init__(self) -> None:
        super().__post_init__()
        validate_range(self.task_fetch_batch_size, "task_fetch_batch_size", minimum=1)
        validate_range(
            self.claim_min_idle_ms,
            "claim_min_idle_ms",
            minimum=MIN_CLAIM_MIN_IDLE_MS,
            maximum=MAX_CLAIM_MIN_IDLE_MS,
        )
        validate_range(
            self.task_tracking_ttl,
            "task_tracking_ttl",
            minimum=MIN_TASK_TRACKING_TTL,
            maximum=MAX_TASK_TRACKING_TTL,
        )
        validate_range(
            self.task_lease_ttl,
            "task_lease_ttl",
            minimum=MIN_TASK_LEASE_TTL,
            maximum=MAX_TASK_LEASE_TTL,
        )
        validate_range(
            self.control_stream_maxlen,
            "control_stream_maxlen",
            minimum=MIN_CONTROL_STREAM_MAXLEN,
            maximum=MAX_CONTROL_STREAM_MAXLEN,
        )
        validate_range(
            self.log_stream_maxlen,
            "log_stream_maxlen",
            minimum=MIN_LOG_STREAM_MAXLEN,
            maximum=MAX_LOG_STREAM_MAXLEN,
        )


def _encode_valkey_config_value(obj: object) -> object:
    """``msgspec.yaml.encode`` hook: map runtime-only callbacks to ``null``.

    ``ValkeyPubSubConfig.parse_control_message`` is a Python callable that has
    no ``valkey.yml`` representation, so encoding it would raise ``TypeError``.
    This hook drops any callable so a config with a populated callback still
    round-trips through YAML (the callback is expected to be lost on decode).
    """
    if callable(obj):
        return None
    raise TypeError(f"Cannot encode {type(obj).__name__} to YAML")


def read_valkey_config(conf_dir: Path | None, *, create_default: bool = True) -> ValkeyConfig:
    """Read Valkey configuration from a YAML file in the given config directory.

    The ``valkey.yml`` file (and, when missing, its config directory) is only
    created when ``create_default=True`` (the default), which is the deliberate
    write-capable bootstrap path used on worker first-run. When
    ``create_default=False`` the read is write-free: a missing file or directory
    raises a ``RuntimeError`` instead of writing defaults. If the file exists but
    cannot be parsed, a ``RuntimeError`` is raised and the file is left untouched
    regardless of ``create_default``.

    Args:
        conf_dir: Path to the configuration directory.
        create_default: Whether to create the config directory and write a
            default ``valkey.yml`` when missing. Default ``True``.

    Returns:
        A ``ValkeyConfig`` instance loaded from ``valkey.yml`` or with
        default values if the file was missing (only when ``create_default=True``).

    Raises:
        RuntimeError: If ``conf_dir`` is ``None``, not a directory, if the
            ``valkey.yml`` file is present but invalid, or if a missing file or
            directory is encountered while ``create_default=False``.
    """
    if not isinstance(conf_dir, Path):
        raise RuntimeError("Configuration dir was not set!")
    if not conf_dir.exists():
        if create_default:
            try:
                conf_dir.mkdir(parents=True, exist_ok=True)
            except Exception as exc:
                raise RuntimeError(f"Failed to create configuration directory {conf_dir}!") from exc
        else:
            raise RuntimeError(
                f"Configuration directory {conf_dir} does not exist and create_default=False (no default generated)."
            )
    elif not conf_dir.is_dir():
        raise RuntimeError(f"Provided configuration directory path {conf_dir} is not a directory!")
    valkey_yml = conf_dir.joinpath("valkey.yml")
    if not valkey_yml.exists():
        if create_default:
            valkey_config = ValkeyConfig()
            with open(valkey_yml, "wb") as f:
                f.write(msgspec.yaml.encode(valkey_config, enc_hook=_encode_valkey_config_value))
            return valkey_config
        raise RuntimeError(
            f"Valkey configuration file {valkey_yml} does not exist and create_default=False "
            "(pass create_default=True to generate defaults)."
        )
    try:
        with open(valkey_yml, "rb") as f:
            return msgspec.yaml.decode(f.read(), type=ValkeyConfig, strict=True)
    except Exception as exc:
        raise RuntimeError(
            f"Failed to parse Valkey configuration file {valkey_yml}. Fix the file or remove it to regenerate defaults."
        ) from exc


def generate_glide_config(
    valkey_config: ValkeyConfig,
    service_name: str,
) -> GlideClientConfiguration:
    """Convert a ``ValkeyConfig`` schema into a ``GlideClientConfiguration``.

    Maps the typed configuration to ``glide`` client settings including
    addresses, credentials, TLS, read preferences, and optional PubSub
    subscriptions for broadcast messages. PubSub listening is driven by
    ``valkey_config.pubsub_config``: when ``listening`` is ``True`` the client
    subscribes to the service-specific and broadcast channels and invokes
    ``parse_control_message`` for each received message.

    Args:
        valkey_config: The typed configuration schema.
        service_name: Service name used for the directed PubSub channel
            (``scietex:{service_name}``).

    Raises:
        ValueError: If ``read_from`` or ``protocol`` contain invalid values.
    """
    pubsub_subscriptions = None
    if valkey_config.pubsub_config.listening:
        pubsub_subscriptions = GlideClientConfiguration.PubSubSubscriptions(
            channels_and_patterns={
                GlideClientConfiguration.PubSubChannelModes.Exact: {
                    f"scietex:{service_name}",
                    "scietex:broadcast",
                },
            },
            callback=valkey_config.pubsub_config.parse_control_message,
            context=None,
        )
    try:
        read_from = ReadFrom[valkey_config.base_config.read_from]
    except KeyError as exc:
        raise ValueError(f"""
            Invalid read_from value in Valkey Config: {valkey_config.base_config.read_from}.
            Supported values are: {[e.name for e in ReadFrom]}.

            """) from exc
    try:
        protocol = ProtocolVersion[valkey_config.base_config.protocol]
    except KeyError as exc:
        raise ValueError(f"""
            Invalid protocol value in Valkey Config: {valkey_config.base_config.protocol}.
            Supported values are: {[e.name for e in ProtocolVersion]}.
            """) from exc
    client_config = GlideClientConfiguration(
        addresses=valkey_config.base_config.addresses,
        credentials=valkey_config.base_config.credentials,
        use_tls=valkey_config.base_config.use_tls,
        read_from=read_from,
        request_timeout=valkey_config.base_config.request_timeout,
        reconnect_strategy=valkey_config.base_config.reconnect_strategy,
        database_id=valkey_config.base_config.database_id,
        client_name=valkey_config.base_config.client_name,
        protocol=protocol,
        inflight_requests_limit=valkey_config.base_config.inflight_requests_limit,
        client_az=valkey_config.base_config.client_az,
        lazy_connect=valkey_config.base_config.lazy_connect,
        advanced_config=valkey_config.advanced_config.to_advanced_config() if valkey_config.advanced_config else None,
        pubsub_subscriptions=pubsub_subscriptions,
    )
    return client_config


def logging_handler_config(valkey_config: ValkeyConfig) -> dict:
    """Translate a typed ``ValkeyConfig`` into the logging handler's config dict.

    The external :class:`~scietex.logging.AsyncValkeyHandler` builds its own
    connection from a plain ``dict`` of scalar ``GlideClientConfiguration``
    options passed via ``valkey_config=``. That dict schema does not model
    ``read_from``, ``protocol``, or ``backoff_strategy`` (the handler applies
    its own autonomous reconnect/backoff), so only the scalar address,
    credential, TLS, and timeout fields are translated.

    This and :func:`generate_glide_config` are the two translations of the same
    single input form: both derive from one ``ValkeyConfig`` — this produces a
    reduced scalar view for the logging handler, the other the full
    ``GlideClientConfiguration`` for the operational client.
    """
    base = valkey_config.base_config
    credentials = base.user_credentials
    return {
        "addresses": [(node.host, node.port) for node in base.nodes],
        "username": credentials.username if credentials is not None else None,
        "password": credentials.password if credentials is not None else None,
        "use_tls": base.use_tls,
        "request_timeout": base.request_timeout,
        "database_id": base.database_id,
        "client_name": base.client_name,
        "inflight_requests_limit": base.inflight_requests_limit,
        "client_az": base.client_az,
        "lazy_connect": base.lazy_connect,
    }
