"""Shared range validation for the configuration structs.

Kept in its own module so both the core :mod:`scietex.service.config` and the
optional :mod:`scietex.service.valkey.config` can import it without the valkey
package reaching into a private name of the core config module (AR-079).
"""

import re

import msgspec

# Service names double as Valkey key discriminators (``scietex:{name}:...``), so
# they must not be empty, padded, or contain the ``:`` separator. Mirrors the
# API's ``ServiceNameStr`` constraint; a name with a colon would produce a
# five-segment heartbeat key that discovery silently skips.
_SERVICE_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]*$")
_SERVICE_NAME_MAX_LENGTH = 255


def validate_service_name(value: str, name: str = "service_name") -> None:
    """Raise ``msgspec.ValidationError`` if ``value`` is not a valid service name.

    Args:
        value: The service name to validate.
        name: Field name used in the error message.

    Raises:
        msgspec.ValidationError: If ``value`` is empty, longer than 255
            characters, or contains characters outside ``[a-zA-Z0-9._-]``
            (notably the ``:`` key separator).
    """
    if not value or len(value) > _SERVICE_NAME_MAX_LENGTH or not _SERVICE_NAME_PATTERN.match(value):
        raise msgspec.ValidationError(
            f"{name} must match {_SERVICE_NAME_PATTERN.pattern!r} and be at most "
            f"{_SERVICE_NAME_MAX_LENGTH} characters, got {value!r}"
        )


def validate_range(
    value: float | int | None,
    name: str,
    *,
    minimum: float | int,
    maximum: float | int | None = None,
) -> None:
    """Raise ``msgspec.ValidationError`` if ``value`` is outside the bounds.

    ``None`` is always allowed (it means "use the default"). ``maximum`` may be
    ``None`` to enforce only a lower bound.

    Args:
        value: The value to validate.
        name: Field name used in the error message.
        minimum: Inclusive lower bound.
        maximum: Inclusive upper bound, or ``None`` for no upper bound.

    Raises:
        msgspec.ValidationError: If ``value`` is below ``minimum`` or above
            ``maximum``.
    """
    if value is None:
        return
    if value < minimum:
        raise msgspec.ValidationError(f"{name} must be >= {minimum}, got {value!r}")
    if maximum is not None and value > maximum:
        raise msgspec.ValidationError(f"{name} must be <= {maximum}, got {value!r}")
