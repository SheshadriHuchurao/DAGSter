"""Tests for the persistent text-redaction cache (no live Snowflake)."""

from __future__ import annotations

from typing import Any
from unittest import mock

from sharkninja.common.pii_redaction import _bulkload, cache, engine
from tests.unit.common.pii_redaction import _audit_helpers

_T = "D.PII_REDACTED.REDACTION_CACHE"


# --------------------------------------------------------------------------
# cache_key: exact text + determinism
# --------------------------------------------------------------------------
def test_cache_key_is_deterministic() -> None:
    """Cache key is deterministic."""
    assert cache.cache_key("hello world") == cache.cache_key("hello world")


def test_cache_key_is_exact_case_and_whitespace_sensitive() -> None:
    # Redaction is case-sensitive (spaCy NER), so keys must NOT fold case or
    # whitespace — folding would let a differently-cased row inherit another
    # row's (possibly under-redacted) output = PII leak / content corruption.
    """Cache key is exact case and whitespace sensitive."""
    assert cache.cache_key("Thank  You ") != cache.cache_key("thank you")
    assert cache.cache_key("John called") != cache.cache_key("john called")
    assert cache.cache_key("a b c") != cache.cache_key("a  b  c")


def test_cache_key_distinguishes_different_text() -> None:
    """Cache key distinguishes different text."""
    assert cache.cache_key("hello world") != cache.cache_key("goodbye world")


def _expected_cache_key(version: str, text: str, extras: frozenset) -> str:
    """Mirrors cache_key's fixed-length sub-digest formula (not a delimiter join —
    see cache_key's own docstring for why a raw delimiter join is unsafe)."""
    version_digest = cache.hashlib.sha256(version.encode()).hexdigest()
    text_digest = cache.hashlib.sha256(text.encode()).hexdigest()
    extra_digests = sorted(
        cache.hashlib.sha256(name.encode()).hexdigest() for name in extras
    )
    extras_digest = cache.hashlib.sha256(
        "".join(extra_digests).encode()
    ).hexdigest()
    return cache.hashlib.sha256(
        (version_digest + text_digest + extras_digest).encode()
    ).hexdigest()


def test_cache_key_is_scoped_to_redaction_logic_version() -> None:
    # The redaction-logic version is part of the key, so a value cached under
    # old recognizers cannot be served after the logic changes (bumping the
    # version turns every prior entry into a miss -> re-redacted, never a stale
    # under-redaction served on a default refresh_cache=False run).
    """Cache key is scoped to redaction logic version."""

    expected = _expected_cache_key(
        engine.REDACTION_LOGIC_VERSION, "text", frozenset()
    )
    assert cache.cache_key("text") == expected
    # A different version would produce a different key for the same text.
    other = _expected_cache_key("v-other", "text", frozenset())
    assert cache.cache_key("text") != other


def test_cache_key_is_immune_to_nul_delimiter_field_collision() -> None:
    # cache_key hashes VERSION/text/extras to fixed-length sub-digests before
    # combining them, so a literal NUL byte inside text can never make one
    # (text, extras) pair collide with a different pair that happens to
    # straddle where a raw "\x00"-joined payload would have placed the field
    # boundary. A wrong collision here would serve one row's cached redaction
    # for a different row's text -- a correctness/PII-disclosure defect.
    """Cache key is immune to nul delimiter field collision."""
    assert cache.cache_key("A\x00B", frozenset()) != cache.cache_key(
        "A", frozenset({"B"})
    )


def test_cache_key_is_immune_to_nul_delimiter_extras_collision() -> None:
    # Each extra name is hashed individually before the extras set is
    # combined, so a literal NUL byte INSIDE one extra name can never make
    # that single-item set collide with a different two-item set that
    # happens to straddle where a raw "\x00"-joined payload would have
    # placed the boundary between names.
    """Cache key is immune to nul delimiter extras collision."""
    assert cache.cache_key("text", frozenset({"A\x00B"})) != cache.cache_key(
        "text", frozenset({"A", "B"})
    )


def test_cache_key_is_sha256_hex() -> None:
    """Cache key is sha256 hex."""
    key = cache.cache_key("anything")
    assert len(key) == 64
    assert all(c in "0123456789abcdef" for c in key)


# --------------------------------------------------------------------------
# cache_key: EXTRAS-aware (no under-redaction reuse)
# --------------------------------------------------------------------------
def test_cache_key_extras_change_the_key() -> None:
    # Same text redacts differently with/without a force-redact extra name,
    # so the keys MUST differ — reusing the empty-extras entry would leak PII.
    """Cache key extras change the key."""
    assert cache.cache_key(
        "call john", frozenset({"John"})
    ) != cache.cache_key("call john", frozenset())


def test_cache_key_same_text_same_extras_is_deterministic() -> None:
    """Cache key same text same extras is deterministic."""
    assert cache.cache_key(
        "call john", frozenset({"John"})
    ) == cache.cache_key("call john", frozenset({"John"}))


def test_cache_key_extras_are_order_independent() -> None:
    """Cache key extras are order independent."""
    assert cache.cache_key("x", frozenset({"A", "B"})) == cache.cache_key(
        "x", frozenset({"B", "A"})
    )


def test_cache_key_exact_text_with_extras() -> None:
    # text stays exact (case/whitespace preserved) even when extras present
    """Cache key exact text with extras."""
    assert cache.cache_key(
        "Call  John ", frozenset({"John"})
    ) != cache.cache_key("call john", frozenset({"John"}))


def test_cache_key_empty_extras_matches_default() -> None:
    """Cache key empty extras matches default."""
    assert cache.cache_key("x") == cache.cache_key("x", frozenset())


def test_cache_key_distinct_extras_are_distinct() -> None:
    """Cache key distinct extras are distinct."""
    assert cache.cache_key("x", frozenset({"John"})) != cache.cache_key(
        "x", frozenset({"Jane"})
    )


# --------------------------------------------------------------------------
# build_cache_ddl
# --------------------------------------------------------------------------
def test_build_cache_ddl_shape() -> None:
    """Build cache ddl shape."""
    ddl = cache.build_cache_ddl(_T)
    assert "CREATE TABLE IF NOT EXISTS" in ddl
    # env-driven database from config._TARGET_DATABASE
    assert "REDACTION_CACHE" in ddl
    assert "TEXT_HASH VARCHAR PRIMARY KEY" in ddl
    assert "REDACTED_TEXT VARCHAR" in ddl
    assert "REDACTION_VERSION VARCHAR" in ddl
    assert "CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()" in ddl
    # Mandatory audit column: fresh tables carry the NOT NULL constraint (with
    # a write-time default) directly in the CREATE DDL.
    assert (
        '"_LOADED_AT" TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP() NOT NULL' in ddl
    )


def test_build_cache_prune_sql_targets_stale_version_and_expired() -> None:
    """Build cache prune sql targets stale version and expired."""

    sql = cache.build_cache_prune_sql(_T)
    assert sql.startswith(f"DELETE FROM {_T}")
    assert (
        f"REDACTION_VERSION IS DISTINCT FROM '{engine.REDACTION_LOGIC_VERSION}'"
        in sql
    )
    # Keyed on "_LOADED_AT" (write-time, refreshed on overwrite), not
    # CREATED_AT (true first-insert time, never refreshed) -- see
    # build_cache_prune_sql's docstring for why CREATED_AT would wrongly
    # re-expire a just-refreshed row.
    assert '"_LOADED_AT" <' in sql and "DATEADD('day'" in sql
    assert "CREATED_AT <" not in sql
    assert str(cache.CACHE_RETENTION_DAYS) in sql


def test_ensure_cache_table_creates_schema_then_table() -> None:
    """Ensure cache table creates schema then table."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    cache.ensure_cache_table(conn, _T)
    calls = [c.args[0] for c in cursor.execute.call_args_list]
    # schema is ensured (CREATE TABLE does not create it) before the table
    schema_idx = next(
        i
        for i, c in enumerate(calls)
        if "CREATE SCHEMA IF NOT EXISTS" in c and "PII_REDACTED" in c
    )
    table_idx = calls.index(cache.build_cache_ddl(_T))
    # ORDER matters: CREATE TABLE on a database whose schema does not yet exist
    # (fresh branch target) fails, so the schema DDL must run strictly first.
    assert schema_idx < table_idx
    # version column is backfilled and unreachable rows pruned, after creation
    alter_idx = next(
        i
        for i, c in enumerate(calls)
        if "ADD COLUMN IF NOT EXISTS REDACTION_VERSION" in c
    )
    prune_idx = next(
        i for i, c in enumerate(calls) if c.startswith("DELETE FROM")
    )
    assert table_idx < alter_idx and table_idx < prune_idx


def test_ensure_cache_table_enforces_not_null_on_audit_column() -> None:
    # On a pre-existing table the audit column is ADD-ed nullable (Snowflake
    # forbids a non-constant DEFAULT / NOT NULL against existing rows), so the
    # constraint is enforced by: add nullable -> stamp any NULLs -> SET NOT NULL.
    """Ensure cache table enforces not null on audit column."""
    cursor = mock.MagicMock()
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    cache.ensure_cache_table(conn, _T)
    _audit_helpers.assert_audit_not_null_sequence(cursor)


def test_write_stamps_current_redaction_version_on_insert() -> None:
    """Write stamps current redaction version on insert."""

    cursor = mock.MagicMock()
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame"):
        cache.write(conn, _T, {"h1": "R1"})
    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    assert '"REDACTION_VERSION"' in executed
    assert f"'{engine.REDACTION_LOGIC_VERSION}'" in executed
    # _LOADED_AT is stamped write-time in the MERGE (not left to a DDL default),
    # so it is populated even on pre-existing tables where it was ALTER-added
    # without a default.
    assert '"_LOADED_AT"' in executed and "CURRENT_TIMESTAMP()" in executed


def test_write_overwrite_sets_loaded_at_on_update() -> None:
    """Write overwrite sets loaded at on update."""
    cursor = mock.MagicMock()
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame"):
        cache.write(conn, _T, {"h1": "R1"}, overwrite=True)
    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    # the MATCHED (refresh) branch also refreshes the write-time audit column
    assert 't."_LOADED_AT" = CURRENT_TIMESTAMP()' in executed


# --------------------------------------------------------------------------
# lookup: temp-table load + JOIN, not a giant IN-list
# --------------------------------------------------------------------------
def test_lookup_empty_is_noop() -> None:
    """Lookup empty is noop."""
    conn = mock.MagicMock()
    assert cache.lookup(conn, _T, []) == {}
    conn.cursor.assert_not_called()


def test_lookup_loads_temp_table_and_joins() -> None:
    """Lookup loads temp table and joins."""
    cursor = mock.MagicMock()
    cursor.fetchall.return_value = [("h1", "R1"), ("h2", "R2")]
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame") as wp:
        result = cache.lookup(conn, _T, ["h1", "h2", "h1"])
    assert result == {"h1": "R1", "h2": "R2"}
    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    # bulk-loaded into a temp table then JOINed (no IN-list)
    assert "CREATE OR REPLACE TEMPORARY TABLE" in executed
    assert "JOIN" in executed
    assert "IN (" not in executed
    assert "DROP TABLE IF EXISTS" in executed
    # duplicate hash de-duplicated before load
    wp.assert_called_once()
    frame = wp.call_args.args[1]
    assert list(frame["TEXT_HASH"]) == ["h1", "h2"]


def test_lookup_treats_null_redacted_value_as_miss() -> None:
    # A corrupt/manually-seeded NULL REDACTED_TEXT must NOT be returned as a hit
    # (it would null out content and slip past the non-string-skipping gate);
    # dropping it here forces a fresh redaction instead.
    """Lookup treats null redacted value as miss."""
    cursor = mock.MagicMock()
    cursor.fetchall.return_value = [("h1", "R1"), ("h2", None)]
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame"):
        result = cache.lookup(conn, _T, ["h1", "h2"])
    assert result == {
        "h1": "R1"
    }  # h2 (NULL value) excluded -> treated as miss


# --------------------------------------------------------------------------
# write: idempotent MERGE WHEN NOT MATCHED
# --------------------------------------------------------------------------
def test_write_empty_is_noop() -> None:
    """Write empty is noop."""
    conn = mock.MagicMock()
    assert cache.write(conn, _T, {}) == 0
    conn.cursor.assert_not_called()


def test_write_uses_merge_skipping_existing() -> None:
    """Write uses merge skipping existing."""
    cursor = mock.MagicMock()
    cursor.rowcount = 2
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame") as wp:
        written = cache.write(conn, _T, {"h1": "R1", "h2": "R2"})
    assert written == 2
    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    # idempotency: MERGE inserts only unmatched rows, never updates existing
    assert "MERGE INTO" in executed
    assert "WHEN NOT MATCHED THEN INSERT" in executed
    assert "WHEN MATCHED" not in executed
    assert "DROP TABLE IF EXISTS" in executed
    # staged hash + redacted columns bulk-loaded
    frame = wp.call_args.args[1]
    assert list(frame["TEXT_HASH"]) == ["h1", "h2"]
    assert list(frame["REDACTED_TEXT"]) == ["R1", "R2"]


def test_write_falls_back_to_mapping_size_without_rowcount() -> None:
    """Write falls back to mapping size without rowcount."""
    cursor = mock.MagicMock()  # rowcount is a MagicMock, not an int
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame"):
        written = cache.write(conn, _T, {"h1": "R1"})
    assert written == 1


# --------------------------------------------------------------------------
# redact_cached: redact_fn runs once, only on missing distinct (text, extras)
# --------------------------------------------------------------------------
_EMPTY: frozenset[str] = frozenset()


def _extras(n: Any) -> Any:
    """n empty-extras entries aligned with n texts."""
    return [_EMPTY] * n


def test_redact_cached_calls_redact_fn_once_on_missing_distinct_only() -> None:
    """Redact cached calls redact fn once on missing distinct only."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<R:a>", "<R:b>"])
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write") as writer:
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T), ["a", "b", "a"], _extras(3), redact_fn
        )
    # called exactly once, with the DISTINCT missing (text, extras) only
    redact_fn.assert_called_once_with(["a", "b"], [_EMPTY, _EMPTY])
    # output aligned 1:1 with input; the duplicate reuses the same redaction
    assert out == ["<R:a>", "<R:b>", "<R:a>"]
    # only the newly-redacted distinct pairs written back (insert-only)
    writer.assert_called_once_with(
        conn,
        _T,
        {cache.cache_key("a"): "<R:a>", cache.cache_key("b"): "<R:b>"},
        overwrite=False,
    )


def test_redact_cached_refresh_bypasses_lookup_and_overwrites() -> None:
    """Redact cached refresh bypasses lookup and overwrites."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<R:a>", "<R:b>"])
    with mock.patch.object(cache, "lookup") as looker, mock.patch.object(
        cache, "write"
    ) as writer:
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["a", "b"],
            _extras(2),
            redact_fn,
            refresh=True,
        )
    # refresh: cache read is skipped entirely, everything re-redacted...
    looker.assert_not_called()
    redact_fn.assert_called_once_with(["a", "b"], [_EMPTY, _EMPTY])
    assert out == ["<R:a>", "<R:b>"]
    # ...and written back with overwrite so stale entries are replaced
    writer.assert_called_once_with(
        conn,
        _T,
        {cache.cache_key("a"): "<R:a>", cache.cache_key("b"): "<R:b>"},
        overwrite=True,
    )


def test_write_overwrite_updates_existing() -> None:
    """Write overwrite updates existing."""
    cursor = mock.MagicMock()
    cursor.rowcount = 1
    conn = mock.MagicMock()
    conn.cursor.return_value = cursor
    with mock.patch.object(_bulkload, "write_frame"):
        cache.write(conn, _T, {"h1": "R1"}, overwrite=True)
    executed = " || ".join(
        str(c.args[0]) for c in cursor.execute.call_args_list
    )
    # overwrite mode adds the WHEN MATCHED update alongside the insert
    assert "WHEN MATCHED THEN UPDATE SET" in executed
    assert "WHEN NOT MATCHED THEN INSERT" in executed


def test_redact_cached_same_text_distinct_extras_are_distinct_work() -> None:
    # Two rows, SAME text, DIFFERENT extras -> must be treated as two distinct
    # redactions (never collapsed onto one under-redacted entry).
    """Redact cached same text distinct extras are distinct work."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<no-extra>", "<john>"])
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["call john", "call john"],
            [frozenset(), frozenset({"John"})],
            redact_fn,
        )
    # both distinct pairs sent to the engine, in order
    redact_fn.assert_called_once_with(
        ["call john", "call john"], [frozenset(), frozenset({"John"})]
    )
    assert out == ["<no-extra>", "<john>"]


def test_redact_cached_same_text_same_extras_collapses_to_one_call() -> None:
    """Redact cached same text same extras collapses to one call."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<john>"])
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["call john", "call john"],
            [frozenset({"John"}), frozenset({"John"})],
            redact_fn,
        )
    # identical (text, extras) collapse to a single engine call
    redact_fn.assert_called_once_with(["call john"], [frozenset({"John"})])
    assert out == ["<john>", "<john>"]


def test_redact_cached_no_under_redaction_reuse_across_extras() -> None:
    # An empty-extras entry is cached for the text; a row whose extras include
    # a name NOT in that entry must MISS (distinct key), not reuse the entry.
    """Redact cached no under redaction reuse across extras."""
    conn = mock.MagicMock()
    empty_key = cache.cache_key("call john", frozenset())
    john_key = cache.cache_key("call john", frozenset({"John"}))
    assert empty_key != john_key
    redact_fn = mock.MagicMock(return_value=["<john>"])
    with mock.patch.object(
        cache, "lookup", return_value={empty_key: "<no-extra>"}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["call john"],
            [frozenset({"John"})],
            redact_fn,
        )
    # the empty-extras hit is NOT reused; the John-extras miss is redacted
    redact_fn.assert_called_once_with(["call john"], [frozenset({"John"})])
    assert out == ["<john>"]


def test_redact_cached_uses_hits_and_only_redacts_misses() -> None:
    """Redact cached uses hits and only redacts misses."""
    conn = mock.MagicMock()
    hit_key = cache.cache_key("cached")
    redact_fn = mock.MagicMock(return_value=["<R:new>"])
    with mock.patch.object(
        cache, "lookup", return_value={hit_key: "<CACHED>"}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["cached", "new"],
            _extras(2),
            redact_fn,
        )
    # only the miss goes through the model
    redact_fn.assert_called_once_with(["new"], [_EMPTY])
    assert out == ["<CACHED>", "<R:new>"]


def test_redact_cached_fully_cached_does_not_call_redact_fn() -> None:
    """Redact cached fully cached does not call redact fn."""
    conn = mock.MagicMock()
    preset = {
        cache.cache_key("a"): "<A>",
        cache.cache_key("b"): "<B>",
    }
    redact_fn = mock.MagicMock()
    with mock.patch.object(
        cache, "lookup", return_value=preset
    ), mock.patch.object(cache, "write") as writer:
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T), ["a", "b"], _extras(2), redact_fn
        )
    redact_fn.assert_not_called()
    writer.assert_not_called()
    assert out == ["<A>", "<B>"]


def test_redact_cached_case_whitespace_variants_are_distinct_work() -> None:
    """Redact cached case whitespace variants are distinct work."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<R1>", "<R2>"])
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T),
            ["Thank You", "thank  you"],
            _extras(2),
            redact_fn,
        )
    # exact keying: case/whitespace variants are DISTINCT (no collapse), so
    # each is redacted on its own — a lowercase variant can never hand its
    # (possibly under-redacted) output to a differently-cased row.
    assert len(redact_fn.call_args.args[0]) == 2
    assert out == ["<R1>", "<R2>"]


def test_redact_cached_passes_through_non_string_and_empty() -> None:
    """Redact cached passes through non string and empty."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["<R:real>"])
    inputs: list[Any] = ["real", "", "   ", None, 42]
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        out = cache.redact_cached(
            cache.CacheTarget(conn, _T), inputs, _extras(5), redact_fn
        )
    # only the one real string is redacted
    redact_fn.assert_called_once_with(["real"], [_EMPTY])
    assert out == ["<R:real>", "", "   ", None, 42]


def test_redact_cached_empty_input_returns_empty() -> None:
    """Redact cached empty input returns empty."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock()
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        assert (
            cache.redact_cached(cache.CacheTarget(conn, _T), [], [], redact_fn)
            == []
        )
    redact_fn.assert_not_called()


def test_redact_cached_raises_on_extras_length_mismatch() -> None:
    """Redact cached raises on extras length mismatch."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock()
    try:
        cache.redact_cached(
            cache.CacheTarget(conn, _T), ["a", "b"], [_EMPTY], redact_fn
        )
    except ValueError as exc:
        assert "align 1:1" in str(exc)
    else:
        raise AssertionError("expected ValueError on extras length mismatch")


def test_redact_cached_raises_on_redact_fn_length_mismatch() -> None:
    """Redact cached raises on redact fn length mismatch."""
    conn = mock.MagicMock()
    redact_fn = mock.MagicMock(return_value=["only one"])
    with mock.patch.object(
        cache, "lookup", return_value={}
    ), mock.patch.object(cache, "write"):
        try:
            cache.redact_cached(
                cache.CacheTarget(conn, _T), ["a", "b"], _extras(2), redact_fn
            )
        except ValueError as exc:
            assert "wrong length" in str(exc)
        else:
            raise AssertionError("expected ValueError on length mismatch")
