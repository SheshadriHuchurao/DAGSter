# pylint: disable=protected-access
"""Tests for the post-redaction residual-PII audit."""

from __future__ import annotations

from typing import Any
from unittest import mock

from sharkninja.common.pii_redaction import audit, config, strategies


def _cfg(columns: Any) -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.PII_REDACTED.TGT",
        primary_key=("ID",),
        columns=columns,
    )


def test_scan_sql_scalar_column() -> None:
    """Scan sql scalar column."""
    sql = audit.build_residual_scan_sql(
        _cfg({"SUMMARY": strategies.Strategy.TEXT}), "SUMMARY"
    )
    assert "FROM D.PII_REDACTED.TGT" in sql
    assert '"SUMMARY"' in sql
    # REGEXP_COUNT (substring, newline-safe), NOT the anchored REGEXP_LIKE
    # that can never match a multi-line value.
    assert "REGEXP_COUNT" in sql
    assert "REGEXP_LIKE" not in sql
    assert "@" in sql  # email pattern present
    assert "FLATTEN" not in sql  # scalar path, no flatten


def test_scan_sql_variant_leaf_flattens() -> None:
    """Scan sql variant leaf flattens."""
    sql = audit.build_residual_scan_sql(
        _cfg({"ITEMS[].text": strategies.Strategy.TEXT}), "ITEMS[].text"
    )
    # TO_ARRAY so an OBJECT-shaped VARIANT (a shape redactor._leaf_targets
    # redacts) is lifted to a one-element array instead of being FLATTENed into
    # KEY/VALUE pairs, where `f.value:text` would always be NULL and a residual
    # leak would escape the audit. An ARRAY passes through unchanged.
    assert 'LATERAL FLATTEN(input => TO_ARRAY("ITEMS"))' in sql
    assert "f.value:text::string" in sql
    assert "REGEXP_COUNT" in sql


def test_scan_sql_object_path_reads_through_json_encoded_fields() -> None:
    """Scan sql object path reads through JSON-encoded fields."""
    path = "DATA:content.content"
    sql = audit.build_residual_scan_sql(
        _cfg({path: strategies.Strategy.TEXT}), path
    )
    assert "FLATTEN" not in sql
    outer = "GET(TRY_PARSE_JSON(TO_VARCHAR(\"DATA\")), 'content')"
    inner = f"GET(TRY_PARSE_JSON(TO_VARCHAR({outer})), 'content')"
    assert f"REGEXP_COUNT(TO_VARCHAR({inner}), " in sql


def test_scan_sql_one_field_object_path_reads_a_json_encoded_column() -> None:
    """A one-field object path is read through a JSON-encoded column."""
    path = "DATA:note"
    sql = audit.build_residual_scan_sql(
        _cfg({path: strategies.Strategy.TEXT}), path
    )
    assert "FLATTEN" not in sql
    assert (
        "TO_VARCHAR(GET(TRY_PARSE_JSON(TO_VARCHAR(\"DATA\")), 'note'))"
    ) in sql


def test_scan_sql_grows_linearly_with_the_object_path() -> None:
    """Each extra field adds a fixed amount of SQL."""
    sizes = [
        len(
            audit.build_residual_scan_sql(
                _cfg({path: strategies.Strategy.TEXT}), path
            )
        )
        for path in (
            "DATA:a",
            "DATA:a.a",
            "DATA:a.a.a",
            "DATA:" + ".".join("a" * 10),
        )
    ]
    step = sizes[1] - sizes[0]
    assert sizes[2] - sizes[1] == step
    assert sizes[3] == sizes[0] + 9 * step


def test_scan_sql_row_filter_scopes_the_scan() -> None:
    """Scan sql row filter scopes the scan."""
    row_filter = 'MOD(ABS(HASH("ID")), 6) = 2'
    sql = audit.build_residual_scan_sql(
        _cfg({"SUMMARY": strategies.Strategy.TEXT}), "SUMMARY", row_filter
    )
    # The bucket predicate is AND-ed ahead of the residual match.
    assert f"({row_filter}) AND (" in sql


def test_spelled_pattern_locksteps_with_recognizer() -> None:
    # Must be at least as permissive as recognizers.spelled_out_recognizer: same
    # >=3-letter, hyphen/dot, \b-anchored shape (>=2 repetitions of the group).
    """Spelled pattern locksteps with recognizer."""
    spelled = audit._RESIDUAL_PATTERNS["spelled"]
    assert "{2,}" in spelled  # not {4,}: no stricter than the recognizer
    assert "[-.]" in spelled and " " not in spelled  # hyphen/dot, no space
    assert spelled.startswith("\\\\b") and spelled.endswith("\\\\b")


def test_residual_counts_only_free_text_columns() -> None:
    # HASH columns are not scanned; TEXT / TEXT_ASSIGNEE are.
    """Residual counts only free text columns."""
    cfg = _cfg(
        {
            "AGENT_NAME": strategies.Strategy.HASH,
            "SUMMARY": strategies.Strategy.TEXT,
            "NEXT_STEPS[].next_step": strategies.Strategy.TEXT_ASSIGNEE,
        }
    )
    cursor = mock.MagicMock()
    cursor.fetchone.side_effect = [(0,), (3,)]  # SUMMARY clean, next_step 3
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    counts = audit.residual_pii_counts(conn, cfg)
    assert counts == {"SUMMARY": 0, "NEXT_STEPS[].next_step": 3}


def test_residual_counts_skips_columns_absent_from_target() -> None:
    # Schema drift: a configured TEXT column NOT present in the target must be
    # skipped (scanning a non-existent identifier would crash the batch).
    """Residual counts skips columns absent from target."""
    cfg = _cfg(
        {"SUMMARY": strategies.Strategy.TEXT, "BODY": strategies.Strategy.TEXT}
    )
    cursor = mock.MagicMock()
    cursor.fetchone.side_effect = [(0,)]  # only the present column is scanned
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    counts = audit.residual_pii_counts(conn, cfg, present_columns={"SUMMARY"})
    assert counts == {"SUMMARY": 0}  # BODY skipped (absent from target)


def test_assert_no_residual_pii_raises_on_leak() -> None:
    """Assert no residual pii raises on leak."""
    cfg = _cfg({"SUMMARY": strategies.Strategy.TEXT})
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (2,)
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    try:
        audit.assert_no_residual_pii(conn, cfg)
        assert False, "expected ValueError"
    except ValueError as exc:
        assert "Residual PII" in str(exc)
        assert "SUMMARY" in str(exc)


def test_assert_no_residual_pii_passes_when_clean() -> None:
    """Assert no residual pii passes when clean."""
    cfg = _cfg({"SUMMARY": strategies.Strategy.TEXT})
    cursor = mock.MagicMock()
    cursor.fetchone.return_value = (0,)
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    audit.assert_no_residual_pii(conn, cfg)  # no raise
