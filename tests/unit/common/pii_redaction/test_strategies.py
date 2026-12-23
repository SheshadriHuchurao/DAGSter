"""Tests for strategy dispatch."""

from __future__ import annotations

import hashlib
from unittest import mock

import pytest

from sharkninja.common.pii_redaction import cache, engine, strategies


def test_strategy_values() -> None:
    """strategies.Strategy values."""
    assert strategies.Strategy("HASH") is strategies.Strategy.HASH
    assert strategies.Strategy("TEXT") is strategies.Strategy.TEXT
    assert (
        strategies.Strategy("TEXT_ASSIGNEE")
        is strategies.Strategy.TEXT_ASSIGNEE
    )


def test_apply_hash_column() -> None:
    """Apply hash column."""
    out = strategies.apply_hash(["a@b.com", None, ""])
    assert out[0] == hashlib.sha256(b"a@b.com").hexdigest()
    assert out[1] is None
    assert out[2] == ""


def test_apply_text_column_masks_pii() -> None:
    """Apply text column masks pii."""
    out = strategies.apply_text(
        ["Call John Smith now", "no pii"], [frozenset(), frozenset()]
    )
    assert "John Smith" not in out[0]
    assert out[1] == "no pii"


def test_apply_text_extras_force_redacts_names() -> None:
    """Apply text extras force redacts names."""
    out = strategies.apply_text(
        ["Jane Doe will follow up"], [frozenset({"Jane Doe"})]
    )
    assert "Jane Doe" not in out[0]


def test_apply_text_extras_must_align() -> None:
    """Apply text extras must align."""

    with pytest.raises(ValueError):
        strategies.apply_text(["a", "b"], [frozenset()])


def test_apply_text_no_cache_target_calls_engine_directly() -> None:
    """Apply text no cache target calls engine directly.

    Default (cache_target=None) path bypasses the cache entirely -> exact
    parity with the pre-cache behavior.
    """
    with mock.patch.object(
        engine, "redact_pii_text_batch", return_value=["<R>"]
    ) as batch, mock.patch.object(cache, "redact_cached") as cached:
        out = strategies.apply_text(["real"], [frozenset()])
    batch.assert_called_once_with(["real"], [frozenset()])
    cached.assert_not_called()
    assert out == ["<R>"]


def test_apply_text_with_cache_target_routes_through_cache() -> None:
    """Apply text with cache target routes through cache."""
    conn = mock.MagicMock()
    with mock.patch.object(
        cache, "redact_cached", return_value=["<R>"]
    ) as cached, mock.patch.object(
        engine, "redact_pii_text_batch", return_value=["<R>"]
    ) as batch, mock.patch.object(
        engine, "ensure_ready"
    ) as ready:
        out = strategies.apply_text(
            ["real", ""],
            [frozenset({"John"}), frozenset()],
            cache_target=cache.CacheTarget(conn, "D.S.REDACTION_CACHE"),
        )
        # analyzer verified ONCE up front (guards both paths): an unavailable
        # model raises and aborts before any redaction, so it can neither pass
        # PII through nor poison the insert-only cache with an unredacted value.
        ready.assert_called_once()
        # only the non-empty value is routed through the cache
        cached.assert_called_once()
        args = cached.call_args.args
        target = args[0]  # CacheTarget(connection, per-schema table)
        assert target.connection is conn
        assert target.table == "D.S.REDACTION_CACHE"
        assert args[1] == ["real"]
        assert args[2] == [frozenset({"John"})]
        # the miss fn is a wrapper that runs the engine batch AND the
        # PREVENTIVE residual audit before returning (so cache.write never
        # persists a leak). Invoking it here validates the clean output.
        strict = args[3]
        assert strict is not batch
        assert strict(["real"], [frozenset({"John"})]) == ["<R>"]
        batch.assert_called_once_with(["real"], [frozenset({"John"})])
    assert out == ["<R>", ""]


def test_apply_text_cached_miss_fn_scrubs_leak_before_cache_write() -> None:
    """Apply text cached miss fn scrubs leak before cache write.

    If the engine under-redacts a miss, the wrapper masks it inside the miss
    function, so the value cache.redact_cached persists is already clean —
    the insert-only cache can never hold an under-redacted fragment.
    """
    conn = mock.MagicMock()
    with mock.patch.object(
        cache, "redact_cached"
    ) as cached, mock.patch.object(
        engine, "redact_pii_text_batch", return_value=["reach me at a@b.com"]
    ), mock.patch.object(
        engine, "ensure_ready"
    ):
        strategies.apply_text(
            ["x"],
            [frozenset()],
            cache_target=cache.CacheTarget(conn, "D.S.REDACTION_CACHE"),
        )
        miss_fn = cached.call_args.args[3]
        out = miss_fn(["x"], [frozenset()])
        assert "a@b.com" not in out[0]
        assert "<EMAIL_ADDRESS>" in out[0]
        engine.assert_texts_clean(out)


def test_apply_text_no_cache_target_still_verifies_analyzer() -> None:
    """Apply text no cache target still verifies analyzer.

    The cache_target=None path (dry runs / direct callers) is strict too:
    ensure_ready runs before the engine batch, so a missing model raises
    rather than silently returning text UNREDACTED as if masked.
    """
    with mock.patch.object(
        engine, "redact_pii_text_batch", return_value=["<R>"]
    ), mock.patch.object(engine, "ensure_ready") as ready:
        strategies.apply_text(["real"], [frozenset()], cache_target=None)
    ready.assert_called_once()
