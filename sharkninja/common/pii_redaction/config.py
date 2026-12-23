"""Versioned redaction config + inline run config."""

from __future__ import annotations

import dataclasses
import datetime as dt
import re

import dagster
from sharkninja.common.pii_redaction import _settings, strategies

# Database the redacted target tables live in (shared env-only resolver).
_TARGET_DATABASE = _settings.target_database()

ColumnPath = tuple[str, "str | None"]

_VARIANT_PATH_RE = re.compile(r"^([A-Za-z0-9_]+)\[\]\.([A-Za-z0-9_]+)$")
_OBJECT_PATH_RE = re.compile(
    r"^([A-Za-z0-9_]+):([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*)$"
)
_SCALAR_PATH_RE = re.compile(r"^[A-Za-z0-9_]+$")
# SQL cannot read a key through a JSON-encoded string. The key is unquoted,
# so it must start with a letter or an underscore.
_KEY_PATH_RE = re.compile(r"^[A-Za-z0-9_]+:[A-Za-z_][A-Za-z0-9_]*$")

# A fully-qualified DATABASE.SCHEMA.TABLE built only from identifier chars.
# ``target_override`` is operator-supplied and interpolated UNQUOTED into DDL /
# MERGE and into a single-quoted INFORMATION_SCHEMA literal, so it is validated
# to this exact shape (SQL-injection / malformed-name guard), matching what
# ``snowflake_io`` splits on. Each segment must START with a letter or
# underscore (Snowflake unquoted-identifier rule) -- a leading digit or ``$``
# is invalid syntax there, not just an unusual name.
_IDENT = r"[A-Za-z_][A-Za-z0-9_$]*"
_TABLE_IDENT_RE = re.compile(rf"^{_IDENT}\.{_IDENT}\.{_IDENT}$")

# Accepted date / timestamp literals for the delta window. Deliberately
# strict so a value can never break out of the single-quoted SQL literal
# (SQL-injection / malformed-WHERE guard).
_DATE_LITERAL_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}"
    r"(?:[ T]\d{2}:\d{2}(?::\d{2})?(?:\.\d{1,9})?"
    r"(?:\s?[+-]\d{2}:?\d{2}|Z)?)?"  # optional explicit tz offset (UTC-safe)
)


def _validate_date_literal(name: str, value: str) -> None:
    """Raises unless ``value`` is a safe ISO date / timestamp literal.

    Uses ``fullmatch`` so a trailing newline (which ``$`` would tolerate)
    is rejected — the value is embedded into a single-quoted SQL literal.
    The regex only checks SHAPE, so the leading ``YYYY-MM-DD`` is then parsed
    as a real calendar date — otherwise ``2026-99-99`` would pass here and
    surface only as an opaque Snowflake conversion error deep in ``count_rows``
    rather than as an actionable config error at planning time.
    """
    if not _DATE_LITERAL_RE.fullmatch(value):
        raise ValueError(
            f"{name} must be an ISO date or timestamp "
            f"(YYYY-MM-DD[ HH:MM[:SS]]); got {value!r}"
        )
    try:
        dt.date(int(value[0:4]), int(value[5:7]), int(value[8:10]))
    except ValueError as exc:
        raise ValueError(
            f"{name} is not a valid calendar date: {value!r}"
        ) from exc
    # The regex only bounds the time to two digits each, so validate the
    # time-of-day too — otherwise '25:00:00' / '24:61:00' pass here and fail
    # opaquely inside Snowflake instead of as an actionable config error.
    time_match = re.search(r"[ T](\d{2}):(\d{2})(?::(\d{2}))?", value)
    if time_match:
        hour, minute, second = (
            int(time_match.group(1)),
            int(time_match.group(2)),
            int(time_match.group(3) or 0),
        )
        if hour > 23 or minute > 59 or second > 59:
            raise ValueError(f"{name} has an invalid time-of-day: {value!r}")
    # The regex also permits a trailing tz offset with two-digit hour/minute
    # (00-99 each), so validate the offset too — otherwise '+30:00' / '+00:99'
    # pass here and either abort count_rows/read_batch with an opaque Snowflake
    # conversion error or resolve the window at the wrong absolute instant.
    offset_match = re.search(r"[+-](\d{2}):?(\d{2})$", value)
    if offset_match:
        off_hour, off_minute = (
            int(offset_match.group(1)),
            int(offset_match.group(2)),
        )
        if off_hour > 14 or off_minute > 59:
            raise ValueError(
                f"{name} has an invalid timezone offset: {value!r}"
            )


def parse_column_path(path: str) -> ColumnPath:
    """Parses ``COL``, ``COL[].field`` or ``COL:a.b`` into ``(column, leaf)``.

    An object path also reads through a JSON-encoded object.
    """
    if _SCALAR_PATH_RE.match(path):
        return (path, None)
    variant = _VARIANT_PATH_RE.match(path) or _OBJECT_PATH_RE.match(path)
    if variant:
        return (variant.group(1), variant.group(2))
    raise ValueError(f"Unsupported column path grammar: {path!r}")


def is_array_path(path: str) -> bool:
    """Whether ``path`` addresses a field of each item in a VARIANT array."""
    return bool(_VARIANT_PATH_RE.match(path))


def key_alias(key: str) -> str:
    """The name a primary key is read and staged under.

    A key inside a VARIANT gets a derived name for the MERGE join.
    """
    column, leaf = parse_column_path(key)
    if leaf is None:
        return key
    return f"_KEY_{column}_{leaf}".upper()


# A redaction config legitimately describes many independent facets of one
# table (identity, primary key, columns, delta window, cache, schedule); the
# attribute count is inherent to a config record, not a splittable code smell,
# so the threshold is a false positive here (grouping would only nest the same
# fields and complicate every access site).
@dataclasses.dataclass(frozen=True)
class TableRedactionConfig:  # pylint: disable=too-many-instance-attributes
    """Redaction spec for one source table."""

    table_key: str
    source_table: str
    target_table: str
    # Column names, or ``COLUMN:field`` paths for a key held inside a VARIANT.
    primary_key: tuple[str, ...]
    columns: dict[str, strategies.Strategy]
    # Business-date column used for delta / date-range slicing (ad-hoc).
    delta_column: "str | None" = None
    # Monotonic modified/loaded timestamp used by the recurring watermark.
    # Advances on any change, so it captures inserts + edits + soft-deletes.
    watermark_column: "str | None" = None
    default_where: "str | None" = None
    enabled: bool = True
    # Route free-text redaction through the persistent cache. Worth it only
    # when fragments RECUR across rows/runs (e.g. Zoom transcript boilerplate).
    # For high-cardinality unique text (Salesforce email bodies) the hit rate
    # is ~0, so the cache just adds a stage/lookup/MERGE round-trip per batch
    # and grows storage for nothing — disable it there.
    cache_enabled: bool = True
    # Set one trigger: a UTC cron for a predictable load, or the asset whose
    # load starts the run. test_sources checks that each source has one.
    schedule_cron: "str | None" = None
    source_asset_key: "str | None" = None
    # Per-source recurring lookback override (days). None => the global
    # RECURRING_LOOKBACK_DAYS default. Raise for a source whose replication/dbt
    # propagation lag exceeds the global window.
    lookback_days: "int | None" = None


# Recurring (daily) redaction defaults. Env-overridable per environment.
# Default 2 days (the required processing window): the recurring window is
# [watermark - lookback, high]. NOTE: a source whose watermark can land LATER
# than its value (SF business modstamp on a replicated dbt source) MUST have a
# lookback >= its worst-case replication+dbt lag, or late rows are skipped
# forever — override per-source via TableRedactionConfig.lookback_days and
# reconcile periodically with a full-refresh ad-hoc run.
RECURRING_LOOKBACK_DAYS = _settings.env_int(
    "PII_RECURRING_LOOKBACK_DAYS", 2, minimum=0
)
# ``PII_RECURRING_HOUR_UTC`` set the hour of Zoom's daily redaction cron. Zoom
# is sensor-driven now, so no source has a daily cron and the variable steers
# nothing. It is still set in deployed environments, so warn rather than let an
# operator change it and wait for an effect that can never arrive.
_settings.warn_if_obsolete(
    "PII_RECURRING_HOUR_UTC",
    "Zoom's redaction follows the source load via an asset sensor and no "
    "longer runs on a cron, so there is no hour to set.",
)


def redacted_table(schema: str, table: str) -> str:
    """The redacted copy of ``schema.table``, in its ``_REDACTED`` schema."""
    return f"{_TARGET_DATABASE}.{schema}_REDACTED.{table}"


def assert_config_valid(cfg: TableRedactionConfig) -> None:
    """Fails at import on an unsafe ``default_where`` or a redacted primary key.

    The MERGE joins on the primary key, so a redacted key matches no rows.
    """
    if cfg.default_where:
        _validate_where(cfg.default_where)
    aliases = [key_alias(key) for key in cfg.primary_key]
    if len(set(aliases)) != len(aliases):
        raise ValueError(
            f"{cfg.table_key}: primary keys {cfg.primary_key!r} share a "
            "staged column name"
        )
    redacted_columns = {parse_column_path(path)[0] for path in cfg.columns}
    for key, alias in zip(cfg.primary_key, aliases):
        if alias != key and alias in redacted_columns:
            raise ValueError(
                f"{cfg.table_key}: primary key {key!r} is staged as "
                f"{alias!r}, which is also a redacted column"
            )
    for key in cfg.primary_key:
        if not _SCALAR_PATH_RE.match(key) and not _KEY_PATH_RE.match(key):
            raise ValueError(
                f"{cfg.table_key}: primary key {key!r} must be a column or a "
                "COLUMN:field path"
            )
        key_column, key_leaf = parse_column_path(key)
        for path in cfg.columns:
            column, leaf = parse_column_path(path)
            if column != key_column:
                continue
            if (
                key_leaf is None
                or leaf is None
                or leaf == key_leaf
                or leaf.startswith(f"{key_leaf}.")
            ):
                raise ValueError(
                    f"{cfg.table_key}: primary key {key!r} cannot be a "
                    f"redaction target via {path!r} (it is the MERGE join key)"
                )


# Per-bucket row cap. With the MAX_WORKERS worker-floor in num_batches_for, a
# run always fans to 6 buckets; this cap only adds MORE (10k-row) buckets once
# 6 * 10k is not enough, and those run in later executor waves. Public: the
# recurring driver's RecurringRunConfig reuses it as its own default.
DEFAULT_BATCH_SIZE = 10_000


class RedactionRunConfig(dagster.Config):
    """Inline run configuration for one ad-hoc redaction run.

    The source table is the run's PARTITION (one source per run), not a config
    field — identical to the recurring driver; only the window differs.
    """

    where: "str | None" = None
    target_override: "str | None" = None
    dry_run: bool = False
    # Business-date window (half-open [start, end)) on the table's
    # delta_column. Omit both to process the whole table.
    start_date: "str | None" = None
    end_date: "str | None" = None
    # Reprocess rows already present in the target (overwrite) instead of
    # skipping them.
    full_refresh: bool = False
    # Ignore existing redaction-cache entries and OVERWRITE them with a fresh
    # redaction. Use after the redaction logic/recognizers change, so already
    # cached (possibly under-redacted) fragments are re-redacted rather than
    # served stale from the insert-only cache.
    refresh_cache: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE


def validate_run_config(run: RedactionRunConfig) -> None:
    """Raises ``ValueError`` on an internally inconsistent run config.

    ``target_override`` applies to the run's single source (the partition), so
    it only needs identifier validation — no table-count check.
    """
    if run.target_override and not _TABLE_IDENT_RE.fullmatch(
        run.target_override
    ):
        raise ValueError(
            "target_override must be a fully-qualified "
            "DATABASE.SCHEMA.TABLE of identifier characters; got "
            f"{run.target_override!r}"
        )
    if run.batch_size <= 0:
        raise ValueError(f"batch_size must be positive; got {run.batch_size}")


def _validate_where(value: str) -> None:
    """Rejects a free-text predicate that could break out of the statement.

    ``where`` is operator-supplied raw SQL (a single boolean predicate), so
    it cannot be parameterized — but it must not terminate the statement,
    start a comment, or leave an unbalanced string literal.

    The terminator/comment check runs on the value with single-quoted string
    literals REMOVED, so a legitimate predicate whose literal contains ``--``
    / ``/*`` / ``;`` (e.g. ``COL ILIKE '%net--30%'``) is allowed, while the
    same sequences in the CODE portion are still rejected.
    """
    if value.count("'") % 2 != 0:
        raise ValueError(f"where has an unbalanced quote: {value!r}")
    outside_literals = re.sub(r"'(?:[^']|'')*'", "", value)
    if (
        ";" in outside_literals
        or "--" in outside_literals
        or "/*" in outside_literals
    ):
        raise ValueError(
            "where must be a single boolean predicate "
            "(no ';', '--', or '/*' outside a string literal)"
        )


def resolve_window(
    cfg: TableRedactionConfig, run: RedactionRunConfig
) -> "str | None":
    """ONLY the half-open date-window predicate (no explicit where).

    The window is on an immutable business-date column, so it is safe to
    push onto the MERGE's source subquery for micro-partition pruning
    without risking read-vs-merge drift. Returns ``None`` when no dates.
    """
    if not (run.start_date or run.end_date):
        return None
    if not cfg.delta_column:
        raise ValueError(
            f"{cfg.table_key} has no delta_column; cannot use "
            "start_date/end_date"
        )
    col = f'"{cfg.delta_column}"'
    parts: list[str] = []
    if run.start_date:
        _validate_date_literal("start_date", run.start_date)
        parts.append(f"{col} >= '{run.start_date}'")
    if run.end_date:
        _validate_date_literal("end_date", run.end_date)
        parts.append(f"{col} < '{run.end_date}'")
    return " AND ".join(parts)


def resolve_where(
    cfg: TableRedactionConfig, run: RedactionRunConfig
) -> "str | None":
    """The business row filter for a run (date window AND explicit where).

    Half-open ``[start_date, end_date)`` on the table's ``delta_column``
    AND-ed with ``run.where`` / ``cfg.default_where``. Returns ``None`` when
    nothing constrains the run (whole table).

    Note: date literals compare against ``delta_column`` in the Snowflake
    session timezone unless an explicit offset is supplied in the literal.
    """
    parts: list[str] = []
    window = resolve_window(cfg, run)
    if window:
        parts.append(window)
    explicit = run.where or cfg.default_where
    if explicit:
        _validate_where(explicit)
        parts.append(f"({explicit})")
    if not parts:
        return None
    return " AND ".join(parts)


def resolve_watermark_range(
    cfg: TableRedactionConfig, low: str, high: str
) -> str:
    """INCLUSIVE ``[low, high]`` predicate on the watermark column (+default_where).

    ``low`` = last-success watermark minus lookback; ``high`` = the data
    high-water ``MAX(CONVERT_TIMEZONE('UTC', col))`` the run advances to. Both
    are tz-aware UTC ISO literals (explicit ``+00:00``), so the comparison
    against a ``TIMESTAMP_LTZ`` / ``TIMESTAMP_TZ`` column is by absolute instant
    and unaffected by the session timezone.

    INCLUSIVE of ``high`` (``<=``, not ``<``): ``high`` is a real value present
    in the source that we intend to process and advance to, so it must be in
    the window. Re-including it next run (``>= high - lookback``) is a harmless
    idempotent overwrite (recurring runs ``full_refresh=True``).

    The watermark is MUTABLE per row, so this is the READ filter only — the
    recurring driver never pushes it onto the MERGE source (``merge_where=None``).
    """
    if not cfg.watermark_column:
        raise ValueError(
            f"{cfg.table_key} has no watermark_column; cannot run the "
            "recurring (incremental) redaction"
        )
    _validate_date_literal("low", low)
    _validate_date_literal("high", high)
    col = f'"{cfg.watermark_column}"'
    predicate = f"{col} >= '{low}' AND {col} <= '{high}'"
    if cfg.default_where:
        _validate_where(cfg.default_where)
        predicate += f" AND ({cfg.default_where})"
    return predicate
