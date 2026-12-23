"""Post-redaction residual-PII audit (defense in depth).

Recognizers always have a tail, and "0 leaks" must be *enforced*, not assumed.
After a table is redacted, scan its free-text columns for residual PII
patterns (email, letter-spelled). ``assert_no_residual_pii`` raises when any
survive, so a pipeline can fail loudly instead of shipping a leak.

The patterns mirror the broad recognizers in ``engine`` — anything they should
have masked but didn't shows up here.

Matching uses ``REGEXP_COUNT(col, pat) > 0`` (substring, unanchored), NOT
``REGEXP_LIKE(col, '.*pat.*')``: Snowflake's ``REGEXP_LIKE`` implicitly anchors
the whole value and ``.`` does not cross a newline, so a wrapped ``.*pat.*``
can NEVER match a multi-line value — and the primary targets (Salesforce email
bodies, Zoom transcripts) are almost all multi-line, which would make the audit
silently inert (always 0) exactly where it matters most. ``REGEXP_COUNT`` finds
the pattern anywhere in the value regardless of newlines.
"""

from __future__ import annotations

from typing import Any

from sharkninja.common import utils
from sharkninja.common.pii_redaction import config, engine, strategies

_q = utils.quote_snowflake_identifier


# SQL forms of the SINGLE-SOURCE residual signatures in ``engine``. Snowflake
# collapses '\\' -> '\' in a string literal before the regex engine sees it, so
# double every backslash to deliver the canonical Python-level pattern (e.g. a
# \b word boundary) to REGEXP_COUNT. Deriving from engine's sources means the
# preventive in-memory gate and this SQL audit can never drift apart.
_RESIDUAL_PATTERNS: dict[str, str] = {
    name: source.replace("\\", "\\\\")
    for name, source in engine.RESIDUAL_PATTERN_SOURCES.items()
}


def _text_paths(
    cfg: config.TableRedactionConfig, present_columns: "set[str] | None" = None
) -> list[str]:
    """Free-text column paths (TEXT / TEXT_ASSIGNEE) — the ones NER redacts.

    When ``present_columns`` is given (the source-target intersection the MERGE
    actually wrote), a path whose base column is absent from the target is
    skipped: scanning a non-existent identifier would crash the batch with an
    opaque 'invalid identifier' instead of the actionable schema-drift warning
    the planner already logged. ``None`` scans every configured text path.
    """
    paths = [
        path
        for path, strategy in cfg.columns.items()
        if strategy
        in (strategies.Strategy.TEXT, strategies.Strategy.TEXT_ASSIGNEE)
    ]
    if present_columns is None:
        return paths
    return [
        p for p in paths if config.parse_column_path(p)[0] in present_columns
    ]


def _match_expr(col_expr: str) -> str:
    """SQL boolean: ``col_expr`` matches ANY residual pattern (substring).

    ``REGEXP_COUNT`` finds the pattern anywhere in the value (no anchoring,
    newline-safe), so a hit in a multi-line email body / transcript is caught.
    """
    return " OR ".join(
        f"REGEXP_COUNT({col_expr}, '{pat}') > 0"
        for pat in _RESIDUAL_PATTERNS.values()
    )


def _where(match_expr: str, row_filter: "str | None") -> str:
    """WHERE body: the residual-pattern match, optionally scoped by rows."""
    if row_filter:
        return f"({row_filter}) AND ({match_expr})"
    return match_expr


def build_residual_scan_sql(
    cfg: config.TableRedactionConfig,
    path: str,
    row_filter: "str | None" = None,
) -> str:
    """COUNT of target rows or items with residual PII in one text column.

    ``TO_ARRAY`` makes FLATTEN read an object as a one-item array.

    Args:
        cfg: The table config.
        path: The column path to scan.
        row_filter: A predicate that limits the scan to one batch.
    """
    column, leaf = config.parse_column_path(path)
    if leaf is None or not config.is_array_path(path):
        text = (
            _q(column) if leaf is None else _object_path_text(_q(column), leaf)
        )
        return (
            f"SELECT COUNT(*) FROM {cfg.target_table} "
            f"WHERE {_where(_match_expr(text), row_filter)}"
        )
    expr = _match_expr(f"f.value:{leaf}::string")
    return (
        f"SELECT COUNT(*) FROM {cfg.target_table}, "
        f"LATERAL FLATTEN(input => TO_ARRAY({_q(column)})) f "
        f"WHERE {_where(expr, row_filter)}"
    )


def _object_path_text(value: str, leaf: str) -> str:
    """SQL text at a dotted ``leaf`` under ``value``, as the redactor walks it.

    Each step parses the step before it once, so the SQL size is linear.
    """
    for key in leaf.split("."):
        value = f"GET(TRY_PARSE_JSON(TO_VARCHAR({value})), '{key}')"
    return f"TO_VARCHAR({value})"


def residual_pii_counts(
    connection: Any,
    cfg: config.TableRedactionConfig,
    row_filter: "str | None" = None,
    present_columns: "set[str] | None" = None,
) -> dict[str, int]:
    """Residual-PII hit count per free-text column of the redacted target."""
    counts: dict[str, int] = {}
    cursor = connection.cursor()
    for path in _text_paths(cfg, present_columns):
        cursor.execute(build_residual_scan_sql(cfg, path, row_filter))
        counts[path] = int(cursor.fetchone()[0])
    return counts


def assert_no_residual_pii(
    connection: Any,
    cfg: config.TableRedactionConfig,
    row_filter: "str | None" = None,
    present_columns: "set[str] | None" = None,
) -> None:
    """Raises if any free-text column of the redacted target still holds PII.

    ``row_filter`` scopes the check to a subset of the target (e.g. the rows a
    single batch just merged); omit it to assert over the whole target.
    ``present_columns`` restricts the scan to text columns that exist in the
    target (schema-drift safe); omit to scan every configured text column.
    """
    counts = residual_pii_counts(connection, cfg, row_filter, present_columns)
    leaks = {path: n for path, n in counts.items() if n}
    if leaks:
        raise ValueError(
            f"Residual PII detected in {cfg.target_table} after redaction: "
            f"{leaks}. A recognizer missed these — do not ship this run. "
            "These rows are already committed (Snowflake autocommit): a bare "
            "re-run of an incremental (full_refresh=False) spec will "
            "anti-join them away and report success without re-auditing "
            "them. Fix the recognizer, then re-run with full_refresh=True "
            "(or otherwise widen the window to include these rows) to "
            "actually re-redact and re-audit them."
        )
