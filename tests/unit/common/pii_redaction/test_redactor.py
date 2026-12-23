"""Tests for config-driven row redaction."""

from __future__ import annotations

import hashlib
import json
from typing import Any
from unittest import mock

import pytest

from sharkninja.common.pii_redaction import (
    cache,
    config,
    engine,
    redactor,
    strategies,
)


def _cfg(columns: Any) -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.T",
        target_table="D.S.T_R",
        primary_key=("ID",),
        columns=columns,
    )


def test_scalar_hash_and_text() -> None:
    """Scalar hash and text."""
    rows = [{"ID": 1, "AGENT_NAME": "a@b.com", "SUMMARY": "Call John Smith"}]
    out = redactor.redact_rows(
        rows,
        _cfg(
            {
                "AGENT_NAME": strategies.Strategy.HASH,
                "SUMMARY": strategies.Strategy.TEXT,
            }
        ),
    )
    assert out[0]["AGENT_NAME"] == hashlib.sha256(b"a@b.com").hexdigest()
    assert "John Smith" not in out[0]["SUMMARY"]
    # redaction is in place; the returned list is the same object
    assert out is rows


def test_variant_array_hash_and_text() -> None:
    """Variant array hash and text."""
    rows = [
        {
            "ID": 1,
            "ITEMS": [
                {"email": "x@y.com", "text": "hi John Smith"},
                {"email": "z@y.com", "text": "no pii"},
            ],
        }
    ]
    out = redactor.redact_rows(
        rows,
        _cfg(
            {
                "ITEMS[].email": strategies.Strategy.HASH,
                "ITEMS[].text": strategies.Strategy.TEXT,
            }
        ),
    )
    items = out[0]["ITEMS"]
    assert items[0]["email"] == hashlib.sha256(b"x@y.com").hexdigest()
    assert "John Smith" not in items[0]["text"]
    assert items[1]["text"] == "no pii"


def test_missing_column_and_empty_array_are_safe() -> None:
    """Missing column and empty array are safe."""
    rows = [{"ID": 1, "ITEMS": []}]
    out = redactor.redact_rows(
        rows,
        _cfg(
            {
                "MISSING": strategies.Strategy.HASH,
                "ITEMS[].text": strategies.Strategy.TEXT,
            }
        ),
    )
    assert out[0] == {"ID": 1, "ITEMS": []}


def test_cross_field_assignee_forced_into_other_text_columns() -> None:
    # Assignee name extracted from NEXT_STEPS is force-redacted in SUMMARY
    # even if Presidio's NER would miss it in that sentence.
    """Cross field assignee forced into other text columns."""
    rows = [
        {
            "ID": 1,
            "SUMMARY": "Zylthorn will follow up tomorrow",
            "NEXT_STEPS": [{"next_step": "Zylthorn: call the customer"}],
        }
    ]
    out = redactor.redact_rows(
        rows,
        _cfg(
            {
                "SUMMARY": strategies.Strategy.TEXT,
                "NEXT_STEPS[].next_step": strategies.Strategy.TEXT_ASSIGNEE,
            }
        ),
    )
    assert "Zylthorn" not in out[0]["SUMMARY"]
    assert "Zylthorn" not in out[0]["NEXT_STEPS"][0]["next_step"]


def test_text_assignee_uses_own_name_text_column_uses_row_union() -> None:
    # #2: a TEXT_ASSIGNEE value is force-redacted with ONLY its own assignee
    # (per-item), while a plain TEXT column gets the row-level union of every
    # assignee name. Capture the extras handed to the engine per call to
    # verify the routing without depending on Presidio NER behavior.
    """Text assignee uses own name text column uses row union."""
    captured: dict[str, list[frozenset[str]]] = {}

    def fake_batch(texts: Any, extras: Any) -> list:
        # First call is whichever column dict order yields; key by content.
        """Fake batch."""
        captured[texts[0]] = list(extras)
        return list(texts)

    rows = [
        {
            "ID": 1,
            "SUMMARY": "recap of the call",
            "NEXT_STEPS": [
                {"next_step": "Zylthorn: call the customer"},
                {"next_step": "Qwentyn: send the quote"},
            ],
        }
    ]
    with mock.patch.object(
        engine, "redact_pii_text_batch", side_effect=fake_batch
    ):
        redactor.redact_rows(
            rows,
            _cfg(
                {
                    "SUMMARY": strategies.Strategy.TEXT,
                    "NEXT_STEPS[].next_step": strategies.Strategy.TEXT_ASSIGNEE,
                }
            ),
        )
    # TEXT column: single value, extras = row union of BOTH assignees.
    assert captured["recap of the call"] == [
        frozenset({"Zylthorn", "Qwentyn"})
    ]
    # TEXT_ASSIGNEE column: two values, each extras = its OWN assignee only.
    assert captured["Zylthorn: call the customer"] == [
        frozenset({"Zylthorn"}),
        frozenset({"Qwentyn"}),
    ]


def test_variant_object_shaped_value_is_redacted() -> None:
    # A VARIANT that is a single object (not an array) is still redacted.
    """Variant object shaped value is redacted."""
    rows = [{"ID": 1, "ITEMS": {"email": "x@y.com", "text": "no pii"}}]
    out = redactor.redact_rows(
        rows, _cfg({"ITEMS[].email": strategies.Strategy.HASH})
    )
    assert out[0]["ITEMS"]["email"] == hashlib.sha256(b"x@y.com").hexdigest()


def test_object_path_redacts_inside_a_json_encoded_field() -> None:
    """Object path redacts inside a JSON-encoded field."""
    rows: list[dict[str, Any]] = [
        {
            "DATA": {
                "id": "m1",
                "content": json.dumps({"content": "Mail me at a@b.com"}),
                "sender": {"nickname": "priya", "role": "BUYER"},
            }
        }
    ]
    redactor.redact_rows(rows, _message_cfg())
    data = rows[0]["DATA"]
    # Still a JSON-encoded string, so the stored shape is unchanged.
    assert isinstance(data["content"], str)
    assert "a@b.com" not in json.loads(data["content"])["content"]
    assert data["sender"]["nickname"] == hashlib.sha256(b"priya").hexdigest()
    assert data["sender"]["role"] == "BUYER"
    assert data["id"] == "m1"


def test_object_path_keeps_an_untouched_json_field_byte_for_byte() -> None:
    """Object path keeps an untouched JSON field byte for byte."""
    card = '{"order_id": "576"}'
    plain = '{"content": "Thanks, all sorted"}'
    rows = [{"DATA": {"content": card}}, {"DATA": {"content": plain}}]
    redactor.redact_rows(rows, _message_cfg())
    assert rows[0]["DATA"]["content"] == card
    assert rows[1]["DATA"]["content"] == plain


def test_object_path_keeps_high_precision_numbers_beside_a_redaction() -> None:
    """Object path keeps high precision numbers beside a redaction."""
    rows: list[dict[str, Any]] = [
        {
            "DATA": {
                "content": (
                    '{"content":"Mail me at a@b.com",'
                    '"score":0.12345678901234567890123456789}'
                )
            }
        }
    ]
    redactor.redact_rows(rows, _message_cfg())
    content = rows[0]["DATA"]["content"]
    assert "a@b.com" not in content
    assert '"score":0.12345678901234567890123456789' in content


@pytest.mark.parametrize(
    "content",
    [
        "Email me at a@b.com",
        '"a@b.com"',
        "[1]",
        5,
        ["a@b.com"],
        '{"content":"a@b.com","content":null}',
        '{"content":"a@b.com","score":NaN}',
    ],
)
def test_object_path_fails_on_a_field_it_cannot_see_inside(
    content: Any,
) -> None:
    """Object path fails on a field it cannot see inside, without its value."""
    rows: list[dict[str, Any]] = [{"DATA": {"content": content}}]
    with pytest.raises(ValueError, match="DATA:content.content") as exc:
        redactor.redact_rows(rows, _message_cfg())
    assert "a@b.com" not in str(exc.value)


def test_object_path_fails_on_a_row_that_is_not_an_object() -> None:
    """Object path fails on a row whose VARIANT is not an object."""
    with pytest.raises(ValueError, match="DATA:content.content"):
        redactor.redact_rows([{"DATA": "a@b.com"}], _message_cfg())


@pytest.mark.parametrize(
    "data", ["a@b.com", 5, [{"ssn": "123-45-6789"}], ["a@b.com"]]
)
def test_single_field_path_fails_on_a_column_that_is_not_an_object(
    data: Any,
) -> None:
    """A one-field object path fails when the column is not an object."""
    cfg = _cfg({"DATA:ssn": strategies.Strategy.HASH})
    with pytest.raises(ValueError, match="DATA:ssn") as exc:
        redactor.redact_rows([{"DATA": data}], cfg)
    assert "a@b.com" not in str(exc.value)


@pytest.mark.parametrize("nickname", [{"email": "a@b.com"}, ["a@b.com"]])
def test_object_path_fails_on_an_object_or_array_in_its_last_field(
    nickname: Any,
) -> None:
    """Object path fails when its last field holds an object or array."""
    rows: list[dict[str, Any]] = [
        {"DATA": {"sender": json.dumps({"nickname": nickname})}}
    ]
    with pytest.raises(ValueError, match="DATA:sender.nickname") as exc:
        redactor.redact_rows(rows, _message_cfg())
    assert "a@b.com" not in str(exc.value)


def test_object_path_redacts_inside_a_json_encoded_column() -> None:
    """Object path redacts inside a column holding a JSON-encoded object."""
    rows: list[dict[str, Any]] = [
        {"DATA": json.dumps({"ssn": "123-45-6789", "id": "m1"})}
    ]
    redactor.redact_rows(rows, _cfg({"DATA:ssn": strategies.Strategy.HASH}))
    data = json.loads(rows[0]["DATA"])
    assert data["ssn"] == hashlib.sha256(b"123-45-6789").hexdigest()
    assert data["id"] == "m1"


def test_object_path_copies_a_missing_or_null_field() -> None:
    """Object path copies a missing or null field as-is."""
    rows: list[dict[str, Any]] = [
        {"DATA": {"id": "m1"}},
        {"DATA": {"content": None}},
        {"DATA": None},
    ]
    redactor.redact_rows(rows, _message_cfg())
    assert rows == [
        {"DATA": {"id": "m1"}},
        {"DATA": {"content": None}},
        {"DATA": None},
    ]


def test_redact_rows_default_cache_conn_none_uses_engine_directly() -> None:
    # Parity: without a cache_conn, the free-text path calls the engine batch
    # directly (no cache traffic) — byte-for-byte the pre-cache behavior.
    """Redacts rows default cache conn none uses engine directly."""

    rows = [{"ID": 1, "SUMMARY": "Call John Smith"}]
    with mock.patch.object(
        engine, "redact_pii_text_batch", side_effect=lambda t, e: ["<R>"]
    ) as batch, mock.patch.object(cache, "redact_cached") as cached:
        out = redactor.redact_rows(
            rows, _cfg({"SUMMARY": strategies.Strategy.TEXT})
        )
    batch.assert_called_once()
    cached.assert_not_called()
    assert out[0]["SUMMARY"] == "<R>"


def test_redact_rows_threads_cache_conn_into_free_text_path() -> None:
    # When a cache_conn is supplied, the free-text batch is served through the
    # cache instead of the engine directly.
    """Redacts rows threads cache conn into free text path."""

    conn = mock.MagicMock()
    rows = [{"ID": 1, "SUMMARY": "Call John Smith"}]
    with mock.patch.object(
        cache, "redact_cached", return_value=["<R>"]
    ) as cached, mock.patch.object(engine, "redact_pii_text_batch") as batch:
        out = redactor.redact_rows(
            rows, _cfg({"SUMMARY": strategies.Strategy.TEXT}), cache_conn=conn
        )
    cached.assert_called_once()
    # threaded as a CacheTarget carrying the connection + per-schema cache table
    target = cached.call_args.args[0]
    assert target.connection is conn
    assert target.table.endswith(".REDACTION_CACHE")
    batch.assert_not_called()
    assert out[0]["SUMMARY"] == "<R>"


def test_redact_rows_hash_column_not_cached_even_with_conn() -> None:
    # HASH is cheap/deterministic and must never touch the cache.
    """Redacts rows hash column not cached even with conn."""

    conn = mock.MagicMock()
    rows = [{"ID": 1, "AGENT_NAME": "a@b.com"}]
    with mock.patch.object(cache, "redact_cached") as cached:
        out = redactor.redact_rows(
            rows,
            _cfg({"AGENT_NAME": strategies.Strategy.HASH}),
            cache_conn=conn,
        )
    cached.assert_not_called()
    assert out[0]["AGENT_NAME"] == hashlib.sha256(b"a@b.com").hexdigest()


def _message_cfg() -> config.TableRedactionConfig:
    return config.TableRedactionConfig(
        table_key="T",
        source_table="D.S.T",
        target_table="D.S.T_R",
        primary_key=("DATA:id",),
        columns={
            "DATA:content.content": strategies.Strategy.TEXT,
            "DATA:sender.nickname": strategies.Strategy.HASH,
        },
    )
