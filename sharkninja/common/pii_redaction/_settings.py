"""Leaf settings helpers (env-only), shared by config / cache / watermark.

Imports nothing from the package, so config/cache/watermark can all use it
without the ``cache -> config -> strategies -> cache`` import cycle that reading
these values through ``config`` would risk.
"""

from __future__ import annotations

import logging
import os

_logger = logging.getLogger(__name__)


_UNSET_DATABASE_PLACEHOLDER = "__SNOWFLAKE_DATABASE_NOT_SET__"


def target_database() -> str:
    """Database the redacted target/cache/watermark tables live in.

    Sourced from the same ``SNOWFLAKE_DATABASE`` env var the ``snowflake``
    resource uses (prod ``DATA_LAKE``; a dev run its own sandbox database).
    Sources always stay on their real prod databases.

    This is called at IMPORT time (``config._TARGET_DATABASE``, before any
    Dagster run exists and before test collection has a chance to mock
    anything), so it must never raise — that would take down the whole merged
    code location (every OTHER domain too) on a missing var, and would break
    every test/CI invocation, none of which set this var either. Silently
    falling back to the literal prod name ``"DATA_LAKE"`` is exactly as unsafe
    though: a misconfigured dev/test run would then bake real prod table paths
    into its config while its actual Snowflake connection points elsewhere,
    and if that connection's role happens to also have prod access, a run
    could write real output to production without anyone intending it. The
    placeholder below is not a valid existing database, so any REAL attempt
    to run DDL/DML against it fails immediately with an unambiguous
    "does not exist" error naming this exact value — loud at the only point
    it's actually safe to be loud (execution), not at import.
    """
    value = os.environ.get("SNOWFLAKE_DATABASE")
    if not value:
        _logger.warning(
            "SNOWFLAKE_DATABASE is not set; pii_redaction table paths will "
            "use the placeholder %r so a misconfigured run fails loudly "
            "against Snowflake instead of silently targeting production.",
            _UNSET_DATABASE_PLACEHOLDER,
        )
        return _UNSET_DATABASE_PLACEHOLDER
    return value


def control_table(target_table: str, name: str) -> str:
    """A control table ``{DB}.{schema}.{name}`` in a redacted target's schema.

    Single source of the "strip DB.SCHEMA off DB.SCHEMA.TABLE and append a
    control-table name" rule shared by the per-schema watermark and cache
    tables, so the derivation can never drift between them.
    """
    schema = target_table.rsplit(".", 1)[0]  # DB.SCHEMA off DB.SCHEMA.TABLE
    return f"{schema}.{name}"


def env_int(
    name: str,
    default: int,
    *,
    minimum: "int | None" = None,
    maximum: "int | None" = None,
) -> int:
    """Parses an int env var; on a malformed OR out-of-range value fall back.

    Import-time parsing must never take down the whole Dagster code location on
    a config typo, so an unparseable or out-of-bounds value degrades to the
    default with a logged warning rather than raising. Range-checking is
    essential for values fed to constructors that DO raise (a schedule hour
    outside 0-23) or interpolated into SQL (a negative TTL becomes a ``--``
    comment that truncates a DELETE).
    """
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        _logger.warning(
            "%s=%r is not an integer; using default %s", name, raw, default
        )
        return default
    if (minimum is not None and value < minimum) or (
        maximum is not None and value > maximum
    ):
        _logger.warning(
            "%s=%s is out of range [%s, %s]; using default %s",
            name,
            value,
            minimum,
            maximum,
            default,
        )
        return default
    return value


def warn_if_obsolete(name: str, reason: str) -> None:
    """A warning when an env var that no longer steers anything is still set.

    Deleting the code that read a variable leaves the variable itself behind in
    every deployed environment, where it keeps looking like a working knob: an
    operator changes it, nothing happens, and there is no error to explain why.
    Warning at import puts the explanation in the code location's logs the
    first time it loads, instead of leaving the setting silently inert.
    """
    if os.environ.get(name):
        _logger.warning(
            "%s is set but no longer has any effect. %s", name, reason
        )
