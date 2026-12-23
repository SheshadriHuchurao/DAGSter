# pylint: disable=protected-access
"""Tests for redaction config + path grammar."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from sharkninja.common.pii_redaction import _settings, config, strategies


def test_parse_scalar_path() -> None:
    """Parse scalar path."""
    assert config.parse_column_path("AGENT_NAME") == ("AGENT_NAME", None)


def test_parse_variant_path() -> None:
    """Parse variant path."""
    assert config.parse_column_path("ITEMS[].text") == ("ITEMS", "text")


def test_parse_object_path() -> None:
    """An object path splits into its column and its dotted field path."""
    assert config.parse_column_path("DATA:sender.nickname") == (
        "DATA",
        "sender.nickname",
    )
    assert config.parse_column_path("DATA:id") == ("DATA", "id")


def test_parse_invalid_path_raises() -> None:
    """Parse invalid path raises."""
    with pytest.raises(ValueError):
        config.parse_column_path("ITEMS[].a.b")
    with pytest.raises(ValueError):
        config.parse_column_path("ITEMS[]")
    with pytest.raises(ValueError):
        config.parse_column_path("DATA:sender..nickname")


def test_resolve_where_builds_half_open_window() -> None:
    """Resolve where builds half open window."""
    run = config.RedactionRunConfig(
        start_date="2025-06-01", end_date="2025-07-01"
    )
    assert config.resolve_where(_email_cfg(), run) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01' AND "
        "\"MESSAGEDATE__C\" < '2025-07-01'"
    )


def test_resolve_where_start_only_and_none() -> None:
    """Resolve where start only and none."""
    start_only = config.RedactionRunConfig(start_date="2025-06-01")
    assert config.resolve_where(_email_cfg(), start_only) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01'"
    )
    whole = config.RedactionRunConfig()
    assert config.resolve_where(_email_cfg(), whole) is None


def test_resolve_where_ands_explicit_where() -> None:
    """Resolve where ands explicit where."""
    run = config.RedactionRunConfig(
        start_date="2025-06-01", where="STATUS__C = 'Sent'"
    )
    assert config.resolve_where(_email_cfg(), run) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01' AND (STATUS__C = 'Sent')"
    )


def test_resolve_where_date_without_delta_column_raises() -> None:
    """Resolve where date without delta column raises."""
    cfg = config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=("ID",),
        columns={"NAME": strategies.Strategy.HASH},
    )
    run = config.RedactionRunConfig(start_date="2025-06-01")
    with pytest.raises(ValueError):
        config.resolve_where(cfg, run)


def test_resolve_where_rejects_injection_in_date() -> None:
    """Resolve where rejects injection in date."""
    run = config.RedactionRunConfig(start_date="2025-06-01' OR '1'='1")
    with pytest.raises(ValueError):
        config.resolve_where(_email_cfg(), run)


def test_resolve_where_accepts_timestamp_literal() -> None:
    """Resolve where accepts timestamp literal."""
    run = config.RedactionRunConfig(start_date="2025-06-01 12:30:00")
    assert config.resolve_where(_email_cfg(), run) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01 12:30:00'"
    )


def test_resolve_where_accepts_tz_offset_literal() -> None:
    """Resolve where accepts tz offset literal."""
    run = config.RedactionRunConfig(
        start_date="2025-06-01 12:30:00+05:30", end_date="2025-07-01T00:00:00Z"
    )
    assert config.resolve_where(_email_cfg(), run) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01 12:30:00+05:30' AND "
        "\"MESSAGEDATE__C\" < '2025-07-01T00:00:00Z'"
    )


def test_resolve_window_excludes_explicit_where() -> None:
    # resolve_window pushes ONLY the immutable date window (safe to prune the
    # MERGE source); the volatile explicit `where` must NOT leak in.
    """Resolve window excludes explicit where."""
    run = config.RedactionRunConfig(
        start_date="2025-06-01", where="STATUS__C = 'Sent'"
    )
    assert config.resolve_window(_email_cfg(), run) == (
        "\"MESSAGEDATE__C\" >= '2025-06-01'"
    )
    assert (
        config.resolve_window(_email_cfg(), config.RedactionRunConfig())
        is None
    )


@pytest.mark.parametrize(
    "bad_where",
    [
        "STATUS__C = 'Sent'; DROP TABLE X",  # statement terminator
        "STATUS__C = 'Sent' -- comment",  # line comment
        "STATUS__C = 'Sent' /* block */",  # block comment
        "NAME = 'unbalanced",  # unbalanced quote
    ],
)
def test_resolve_where_rejects_unsafe_explicit_where(bad_where: Any) -> None:
    """Resolve where rejects unsafe explicit where."""
    run = config.RedactionRunConfig(where=bad_where)
    with pytest.raises(ValueError):
        config.resolve_where(_email_cfg(), run)


def test_target_override_valid_identifier_accepted() -> None:
    """Target override valid identifier accepted."""
    run = config.RedactionRunConfig(
        target_override="SANDBOX_DB.PII_REDACTED.STG_SALESFORCE__EMAIL",
    )
    config.validate_run_config(run)  # no raise


@pytest.mark.parametrize(
    "bad",
    [
        "TABLE_ONLY",  # not fully qualified
        "DB.SCHEMA",  # only two parts
        "DB.SCHEMA.TAB'",  # would break out of the INFORMATION_SCHEMA literal
        "DB.SCHEMA.TAB; DROP TABLE X",  # statement injection
        "DB.SCHEMA.TAB WHERE 1=1",  # embedded space / predicate
        "DB.PII_REDACTED.STG_SALESFORCE__EMAIL_MESSAGE\n",  # trailing newline
        "1DB.SCHEMA.TABLE",  # leading digit: invalid unquoted identifier
        "DB.$SCHEMA.TABLE",  # leading $: invalid unquoted identifier
    ],
)
def test_target_override_malformed_identifier_rejected(bad: Any) -> None:
    """Target override malformed identifier rejected."""
    run = config.RedactionRunConfig(target_override=bad)
    with pytest.raises(ValueError):
        config.validate_run_config(run)


# --------------------------------------------------------------------------
# Recurring (watermark) config
# --------------------------------------------------------------------------
def test_env_int_defaults_and_parses(monkeypatch: Any) -> None:
    """Env int defaults and parses."""
    monkeypatch.delenv("PII_TEST_INT", raising=False)
    assert _settings.env_int("PII_TEST_INT", 7) == 7
    monkeypatch.setenv("PII_TEST_INT", "12")
    assert _settings.env_int("PII_TEST_INT", 7) == 12


def test_env_int_malformed_falls_back(monkeypatch: Any) -> None:
    """Env int malformed falls back."""
    monkeypatch.setenv("PII_TEST_INT", "not-a-number")
    # degrades to default rather than raising at import time
    assert _settings.env_int("PII_TEST_INT", 3) == 3


def test_resolve_watermark_range_is_inclusive_of_high() -> None:
    """Resolve watermark range is inclusive of high."""
    cfg = _email_cfg()
    pred = config.resolve_watermark_range(
        cfg, "2026-07-01T00:00:00+00:00", "2026-07-02T06:00:00+00:00"
    )
    assert "\"SYSTEMMODSTAMP__C\" >= '2026-07-01T00:00:00+00:00'" in pred
    # INCLUSIVE high (<=) — high is a real MAX value we intend to process
    assert "\"SYSTEMMODSTAMP__C\" <= '2026-07-02T06:00:00+00:00'" in pred


def test_resolve_watermark_range_requires_watermark_column() -> None:
    """Resolve watermark range requires watermark column."""

    cfg = dataclasses.replace(_email_cfg(), watermark_column=None)
    with pytest.raises(ValueError, match="watermark_column"):
        config.resolve_watermark_range(cfg, "2026-07-01", "2026-07-02")


def test_resolve_watermark_range_rejects_injection_literal() -> None:
    """Resolve watermark range rejects injection literal."""
    cfg = _email_cfg()
    with pytest.raises(ValueError):
        config.resolve_watermark_range(cfg, "2026-07-01'; DROP", "2026-07-02")


def test_resolve_watermark_range_ands_default_where() -> None:
    """Resolve watermark range ands default where."""

    cfg = dataclasses.replace(
        _email_cfg(),
        default_where="TEXTBODY__C IS NOT NULL",
    )
    where = config.resolve_watermark_range(
        cfg, "2026-07-01T00:00:00+00:00", "2026-07-02T00:00:00+00:00"
    )
    assert "SYSTEMMODSTAMP__C" in where
    assert "(TEXTBODY__C IS NOT NULL)" in where


# --------------------------------------------------------------------------
# Hardening: range-checked env ints, calendar dates, literal-aware where
# --------------------------------------------------------------------------
def test_env_int_out_of_range_falls_back(monkeypatch: Any) -> None:
    """Env int out of range falls back."""
    monkeypatch.setenv("PII_TEST_INT", "24")
    assert _settings.env_int("PII_TEST_INT", 15, minimum=0, maximum=23) == 15
    monkeypatch.setenv("PII_TEST_INT", "-1")
    assert _settings.env_int("PII_TEST_INT", 1, minimum=0) == 1
    monkeypatch.setenv("PII_TEST_INT", "20")
    assert _settings.env_int("PII_TEST_INT", 15, minimum=0, maximum=23) == 20


def test_validate_date_literal_rejects_impossible_calendar_date() -> None:
    """Validate date literal rejects impossible calendar date."""
    with pytest.raises(ValueError):
        config._validate_date_literal("start_date", "2026-99-99")
    with pytest.raises(ValueError):
        config._validate_date_literal("start_date", "2026-13-40")
    config._validate_date_literal("start_date", "2026-02-28")  # valid


def test_validate_date_literal_rejects_invalid_time_of_day() -> None:
    """Validate date literal rejects invalid time of day."""
    for bad in (
        "2026-07-23 25:00:00",
        "2026-07-23 24:61:00",
        "2026-07-23T12:99",
    ):
        with pytest.raises(ValueError, match="time-of-day"):
            config._validate_date_literal("start_date", bad)
    # valid time passes
    config._validate_date_literal("start_date", "2026-07-23 23:59:59")


def test_validate_date_literal_rejects_out_of_range_tz_offset() -> None:
    """Validate date literal rejects out of range tz offset."""
    for bad in (
        "2026-07-23T00:00+30:00",  # offset hour > 14
        "2026-07-23T00:00+00:99",  # offset minute > 59
    ):
        with pytest.raises(ValueError, match="timezone offset"):
            config._validate_date_literal("start_date", bad)
    # a real offset passes, and a plain date (whose '-' is not an offset) does too
    config._validate_date_literal("start_date", "2026-07-23T00:00+05:30")
    config._validate_date_literal("start_date", "2026-07-23")


def test_validate_where_allows_comment_sequence_inside_literal() -> None:
    # '--' inside a quoted string literal is legitimate content, not a comment.
    """Validate where allows comment sequence inside literal."""
    run = config.RedactionRunConfig(where="\"TEXTBODY__C\" ILIKE '%net--30%'")
    config.resolve_where(_email_cfg(), run)  # must NOT raise


def test_validate_where_still_rejects_terminator_outside_literal() -> None:
    """Validate where still rejects terminator outside literal."""
    run = config.RedactionRunConfig(where="1=1; DROP TABLE X")
    with pytest.raises(ValueError):
        config.resolve_where(_email_cfg(), run)


def test_recurring_lookback_is_not_negative() -> None:
    """Recurring lookback is not negative."""
    assert config.RECURRING_LOOKBACK_DAYS >= 0


def test_an_unsafe_default_where_is_rejected() -> None:
    """An unsafe default_where is rejected."""
    with pytest.raises(ValueError):
        config.assert_config_valid(
            dataclasses.replace(_email_cfg(), default_where="1=1; DROP X")
        )


def test_a_key_inside_a_variant_may_share_its_column() -> None:
    """A key inside a VARIANT may share its column with redacted fields."""
    config.assert_config_valid(
        _keyed_cfg(
            "DATA:id",
            {
                "DATA:content.content": strategies.Strategy.TEXT,
                "DATA:sender.nickname": strategies.Strategy.HASH,
            },
        )
    )


@pytest.mark.parametrize(
    "key, path",
    [
        ("ID", "ID"),
        ("DATA:id", "DATA:id"),
        ("DATA:sender", "DATA:sender.nickname"),
        ("DATA:id", "DATA"),
        ("DATA:id", "DATA[].id"),
    ],
)
def test_a_redacted_key_is_rejected(key: str, path: str) -> None:
    """A key that its own config redacts is rejected."""
    with pytest.raises(ValueError, match="MERGE join key"):
        config.assert_config_valid(
            _keyed_cfg(key, {path: strategies.Strategy.HASH})
        )


@pytest.mark.parametrize("key", ["ITEMS[].id", "DATA:envelope.id", "DATA:123"])
def test_a_key_must_be_a_column_or_top_level_field(key: str) -> None:
    """A key must be a column or a top-level field of a VARIANT."""
    with pytest.raises(ValueError, match="COLUMN:field"):
        config.assert_config_valid(_keyed_cfg(key, {}))


def test_a_key_staged_under_a_redacted_column_name_is_rejected() -> None:
    """A derived key name that is also a redacted column is rejected."""
    with pytest.raises(ValueError, match="also a redacted column"):
        config.assert_config_valid(
            _keyed_cfg("DATA:id", {"_KEY_DATA_ID": strategies.Strategy.HASH})
        )


def test_keys_sharing_a_staged_column_name_are_rejected() -> None:
    """Two keys whose derived staged column names collide are rejected."""
    cfg = config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=("DATA_A:b", "DATA:a_b"),
        columns={},
    )
    with pytest.raises(ValueError, match="staged column name"):
        config.assert_config_valid(cfg)


def _keyed_cfg(key: str, columns: Any) -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.SRC",
        target_table="D.S.TGT",
        primary_key=(key,),
        columns=columns,
    )


def _email_cfg() -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="SF.EMAIL_MESSAGE",
        source_table="D.SRC.EMAIL_MESSAGE",
        target_table="D.SRC_REDACTED.EMAIL_MESSAGE",
        primary_key=("ID__C",),
        delta_column="MESSAGEDATE__C",
        watermark_column="SYSTEMMODSTAMP__C",
        columns={"TEXTBODY__C": strategies.Strategy.TEXT},
    )
