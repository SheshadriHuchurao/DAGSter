"""Persistent text-redaction cache.

A given text fragment is expensive to run through the redaction model, so its
redacted form is memoized in a Snowflake table keyed by a hash of the EXACT
text (plus its extras). Distinct text -> redacted text, shared across every
run, so a fragment is only ever redacted once regardless of how many rows (or
runs) contain it.

The key is on the RAW text, deliberately NOT normalized. Redaction (spaCy NER)
is case-sensitive, so folding case/whitespace would let a differently-cased
row (e.g. lowercase "john", which the NER misses) collapse onto another row's
entry and hand back an under-redacted result — a PII leak — as well as corrupt
non-PII content. Exact-text keying keeps the cached value the redaction of
THIS exact text, preserving byte-for-byte parity with the non-cached path.

The key is EXTRAS-AWARE: a fragment's redaction depends on both the text AND
the row's force-redact "extra names" (e.g. an assignee "John" that must be
masked even where the NER misses it). ``"call john back"`` redacts differently
when the extras include ``"John"``, so the two are DISTINCT cache entries.
Keying on text alone would reuse an under-redacted result across rows with
different extras — a PII leak. Empty extras (the common case) share globally.

All Snowflake access goes through injected DB-API ``connection`` objects so
the orchestration is unit-testable without a live warehouse.
"""

from __future__ import annotations

import dataclasses
import hashlib
import uuid
from typing import Any, Callable

import pandas as pd

from sharkninja.common.pii_redaction import _bulkload, _settings, engine


@dataclasses.dataclass(frozen=True)
class CacheTarget:
    """A resolved cache location: the connection + its per-schema cache table."""

    connection: Any
    table: str


# The cache lives IN EACH SOURCE'S REDACTED SCHEMA (self-contained schemas):
# `{DB}.{schema-of-target}.REDACTION_CACHE`. Cache functions take the resolved
# table string (not a config) so this module needs no config import. Content is
# hash-keyed and source-agnostic, so a per-schema cache only narrows dedup to
# within a source — no real loss, since fragments differ across sources anyway.
_CACHE_TABLE_NAME = "REDACTION_CACHE"


def cache_table(target_table: str) -> str:
    """Fully-qualified cache table in the target's redacted schema."""
    return _settings.control_table(target_table, _CACHE_TABLE_NAME)


# Retention for cache rows. The cache would otherwise grow without bound (it is
# insert-only and free text is high-cardinality, so most entries are never
# re-read). ``ensure_cache_table`` prunes once per run: rows from a superseded
# engine.REDACTION_LOGIC_VERSION (dead weight — a version bump changes every key, so
# old-version rows can never be hit again) and rows older than this many days.
# minimum=1: a non-positive override would otherwise interpolate as
# ``DATEADD('day', --N, ...)`` (a ``--`` SQL comment that truncates the DELETE).
CACHE_RETENTION_DAYS = _settings.env_int("PII_CACHE_TTL_DAYS", 90, minimum=1)

# The real engine batch: (miss_texts, miss_extras) -> redacted, run only on
# the cache misses. Mirrors ``engine.redact_pii_text_batch``.
RedactFn = Callable[[list[str], list[frozenset[str]]], list[str]]


def cache_key(text: str, extras: frozenset[str] = frozenset()) -> str:
    """Deterministic sha256 hex of the redaction VERSION, EXACT text, and extras.

    The digest covers the redaction-logic version, the raw text, and the sorted
    force-redact extra names. Consequences:

    - VERSION-SCOPED: ``engine.REDACTION_LOGIC_VERSION`` is part of the key, so a value
      cached under old recognizers cannot be served after the logic changes. A
      recognizer improvement bumps the version, every prior entry becomes a
      cache MISS, and the fragment is re-redacted with the new logic — the
      alternative (serving the stale, under-redacted value on a default
      ``refresh_cache=False`` run) would ship a leak the new logic would catch.
    - EXACT text: no case/whitespace folding. ``"John"`` and ``"john"`` are
      DISTINCT keys, so a case-sensitive redaction is never reused for a
      differently-cased row (which would leak PII / corrupt content). The
      cached value is always the redaction of THIS exact text.
    - EXTRAS-AWARE: the same text with different extras yields DISTINCT keys,
      so a result forced to mask "John" is never reused where "John" is not an
      extra. Empty extras (the common case) share a single global entry.

    Each field — and each individual extra name — is hashed to a FIXED-length
    digest BEFORE being combined, rather than concatenated with a delimiter:
    ``text`` and every extra name are raw, untrusted free-text content, and a
    delimiter-joined payload (e.g. ``VERSION + "\\x00" + text + "\\x00" +
    extras``, or joining the extra names themselves on a delimiter) is only
    collision-free if none of the fields can themselves contain that
    delimiter — a claim that cannot be guaranteed for arbitrary text. Without
    this, ``frozenset({"A\\x00B"})`` and ``frozenset({"A", "B"})`` would
    serialize identically and collide. A wrong collision here means one row's
    cached redaction gets served for a DIFFERENT (text, extras) pair: a
    correctness and potential PII-disclosure defect, not just a hash-quality
    nicety. Fixed-length sub-digests make every field boundary unambiguous
    regardless of what bytes any field — or extra name — contains.
    """
    version_digest = hashlib.sha256(
        engine.REDACTION_LOGIC_VERSION.encode("utf-8")
    ).hexdigest()
    text_digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    extra_digests = sorted(
        hashlib.sha256(name.encode("utf-8")).hexdigest() for name in extras
    )
    extras_digest = hashlib.sha256(
        "".join(extra_digests).encode("utf-8")
    ).hexdigest()
    return hashlib.sha256(
        (version_digest + text_digest + extras_digest).encode("utf-8")
    ).hexdigest()


def _key_for(text: Any, extras: frozenset[str] = frozenset()) -> "str | None":
    """Cache key for a redactable input, or ``None`` to pass it through.

    Non-string and empty / whitespace-only inputs have nothing to redact, so
    they are excluded from cache traffic and returned unchanged by the caller.
    """
    if not isinstance(text, str) or not text.strip():
        return None
    return cache_key(text, extras)


def build_cache_ddl(table: str) -> str:
    """CREATE TABLE IF NOT EXISTS DDL for the redaction cache table.

    ``REDACTION_VERSION`` records the logic version that produced each row so
    stale-version rows (unreachable once the version bumps — the key hash
    changes) can be pruned in SQL; ``"_LOADED_AT"`` (not ``CREATED_AT`` — see
    ``build_cache_prune_sql``) drives the TTL prune. ``CREATED_AT`` remains a
    true, never-updated first-insert timestamp for auditing/debugging.
    """
    return (
        f"CREATE TABLE IF NOT EXISTS {table} ("
        "TEXT_HASH VARCHAR PRIMARY KEY, "
        "REDACTED_TEXT VARCHAR, "
        "REDACTION_VERSION VARCHAR, "
        "CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(), "
        '"_LOADED_AT" TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP() NOT NULL)'
    )


def build_cache_prune_sql(table: str) -> str:
    """DELETE rows that can never be hit again: superseded version OR expired.

    ``engine.REDACTION_LOGIC_VERSION`` is a controlled constant and the retention is
    an int, so both interpolate safely.

    Keyed on ``"_LOADED_AT"`` (write-time), NOT ``CREATED_AT`` (true first-
    insert time): ``write(..., overwrite=True)`` — used by the
    ``refresh_cache`` run flag — refreshes ``"_LOADED_AT"`` on an existing row
    but deliberately leaves ``CREATED_AT`` alone (it is a creation timestamp,
    not a churn one). A TTL keyed on ``CREATED_AT`` would then immediately
    re-mark a just-refreshed, current-version row as expired on the very next
    prune if it happened to be created outside the TTL window originally —
    silently discarding the refresh's work and forcing needless re-redaction.
    ``"_LOADED_AT"`` is kept current by BOTH the insert and the overwrite
    path, so this has no effect on the common (never-refreshed) case: an
    untouched row's ``"_LOADED_AT"`` still equals its original write time,
    exactly like ``CREATED_AT`` did.
    """
    return (
        f"DELETE FROM {table} "
        f"WHERE REDACTION_VERSION IS DISTINCT FROM '{engine.REDACTION_LOGIC_VERSION}' "
        f"OR \"_LOADED_AT\" < DATEADD('day', -{CACHE_RETENTION_DAYS}, "
        "CURRENT_TIMESTAMP())"
    )


def ensure_cache_table(connection: Any, table: str) -> None:
    """Creates the redacted schema (if needed) and cache table if they don't exist.

    The schema is not guaranteed to exist in every database, and
    ``CREATE TABLE`` does not create its schema — so ensure the schema first,
    mirroring ``snowflake_io.ensure_target_table``.
    """
    schema = table.rsplit(".", 1)[0]
    cursor = connection.cursor()
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    cursor.execute(build_cache_ddl(table))
    # Backfill the version column onto a pre-existing table (created before the
    # column was introduced), then prune unreachable rows. Both are cheap,
    # idempotent, and run once per run in the plan op — never per batch.
    cursor.execute(
        f"ALTER TABLE {table} "
        "ADD COLUMN IF NOT EXISTS REDACTION_VERSION VARCHAR"
    )
    # Mandatory load-audit column (AGENTS.md); backfill on pre-existing tables.
    # Snowflake forbids a non-constant DEFAULT on ALTER ... ADD COLUMN (42601)
    # and rejects ADD COLUMN ... NOT NULL against existing rows, so land the
    # column nullable, stamp any pre-existing rows, THEN enforce NOT NULL. On a
    # freshly-created table the CREATE DDL already made it NOT NULL, so the
    # backfill hits nothing and SET NOT NULL is a no-op.
    cursor.execute(
        f'ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "_LOADED_AT" '
        "TIMESTAMP_TZ"
    )
    cursor.execute(
        f'UPDATE {table} SET "_LOADED_AT" = CURRENT_TIMESTAMP() '
        'WHERE "_LOADED_AT" IS NULL'
    )
    cursor.execute(
        f'ALTER TABLE {table} ALTER COLUMN "_LOADED_AT" SET NOT NULL'
    )
    cursor.execute(build_cache_prune_sql(table))


def _staging_name(table: str, suffix: str) -> str:
    """A unique transient staging-table name beside the cache ``table``.

    Upper-case hex suffix so the unquoted-DDL name matches ``write_pandas``'
    quoted identifier (parity with ``snowflake_io.write_batch``).
    """
    return f"{table}__{suffix}_{uuid.uuid4().hex[:8].upper()}"


def lookup(connection: Any, table: str, hashes: list[str]) -> dict[str, str]:
    """Returns ``{text_hash: redacted_text}`` for the hashes already in ``table``.

    Scales to large batches: the hashes are bulk-loaded into a temporary
    table and INNER JOINed to the cache, rather than embedded in a giant
    ``IN (...)`` list that Snowflake would have to parse.
    """
    if not hashes:
        return {}
    distinct = list(dict.fromkeys(hashes))
    staging = _staging_name(table, "LOOKUP")
    frame = pd.DataFrame({"TEXT_HASH": distinct})
    cursor = connection.cursor()
    try:
        cursor.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {staging} "
            "(TEXT_HASH VARCHAR)"
        )
        _bulkload.write_frame(connection, frame, staging)
        cursor.execute(
            f'SELECT c."TEXT_HASH", c."REDACTED_TEXT" FROM {table} c '
            f'JOIN {staging} k ON c."TEXT_HASH" = k."TEXT_HASH"'
        )
        # Treat a NULL/non-string REDACTED_TEXT as a MISS (isinstance filter),
        # not a hit: a corrupt/manually-seeded NULL cached value would otherwise
        # be forwarded verbatim, nulling out the row's content and slipping past
        # the leak gate (which skips non-strings). Dropping it here forces a
        # fresh redaction instead.
        return {
            row[0]: row[1]
            for row in cursor.fetchall()
            if isinstance(row[1], str)
        }
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {staging}")


def write(
    connection: Any,
    table: str,
    mapping: dict[str, str],
    overwrite: bool = False,
) -> int:
    """Stages and MERGE ``(hash, redacted)`` rows into the cache.

    Default (``overwrite=False``): idempotent insert-only — ``WHEN NOT
    MATCHED THEN INSERT``, so an existing key is never changed and re-running
    the same mapping is a no-op.

    ``overwrite=True``: also ``WHEN MATCHED THEN UPDATE`` the redacted value,
    so a fresh redaction replaces a stale cached one (used by the
    ``refresh_cache`` run flag after redaction logic changes). Returns the
    rows affected (falling back to the mapping size when the driver does not
    report a count).
    """
    if not mapping:
        return 0
    staging = _staging_name(table, "WRITE")
    frame = pd.DataFrame(
        {
            "TEXT_HASH": list(mapping.keys()),
            "REDACTED_TEXT": list(mapping.values()),
        }
    )
    cursor = connection.cursor()
    try:
        cursor.execute(
            f"CREATE OR REPLACE TEMPORARY TABLE {staging} "
            "(TEXT_HASH VARCHAR, REDACTED_TEXT VARCHAR)"
        )
        _bulkload.write_frame(connection, frame, staging)
        # Stamp the current logic version on every written row (via a literal,
        # so the staging frame stays hash+text only). On refresh, bump the
        # version too so a re-redacted row is no longer pruned as stale.
        # _LOADED_AT is set to write-time HERE (not left to a column DEFAULT):
        # ensure_cache_table adds it via ALTER on pre-existing tables, where
        # Snowflake forbids a non-constant DEFAULT (42601), so relying on the
        # DDL default would leave it NULL on those tables. Stamping it in the
        # MERGE guarantees population on both freshly-created and altered tables.
        matched = (
            'WHEN MATCHED THEN UPDATE SET t."REDACTED_TEXT" = '
            's."REDACTED_TEXT", t."REDACTION_VERSION" = '
            f"'{engine.REDACTION_LOGIC_VERSION}', "
            't."_LOADED_AT" = CURRENT_TIMESTAMP() '
            if overwrite
            else ""
        )
        cursor.execute(
            f"MERGE INTO {table} t USING {staging} s "
            'ON t."TEXT_HASH" = s."TEXT_HASH" '
            f"{matched}"
            "WHEN NOT MATCHED THEN INSERT "
            '("TEXT_HASH", "REDACTED_TEXT", "REDACTION_VERSION", '
            '"_LOADED_AT") '
            f'VALUES (s."TEXT_HASH", s."REDACTED_TEXT", '
            f"'{engine.REDACTION_LOGIC_VERSION}', CURRENT_TIMESTAMP())"
        )
        # Capture the MERGE rowcount BEFORE the finally-block DROP overwrites it.
        written = cursor.rowcount
    finally:
        cursor.execute(f"DROP TABLE IF EXISTS {staging}")
    return (
        written if isinstance(written, int) and written >= 0 else len(mapping)
    )


def _representatives(
    texts: list[Any],
    extras: list[frozenset[str]],
    keys: list["str | None"],
) -> dict[str, tuple[str, frozenset[str]]]:
    """First-seen ``(text, extras)`` pair per distinct cache key.

    ``texts`` is ``list[Any]``, not ``list[str]``: callers pass the full,
    unfiltered input, and a non-string / blank entry simply has ``key is
    None`` here and is skipped — it was never going to be looked up or
    redacted, so typing this stricter than the real input would be inaccurate.
    """
    representative: dict[str, tuple[str, frozenset[str]]] = {}
    for text, extra, key in zip(texts, extras, keys):
        if key is not None and key not in representative:
            representative[key] = (text, extra)
    return representative


def _redact_missing(
    target: CacheTarget,
    representative: dict[str, tuple[str, frozenset[str]]],
    missing_keys: list[str],
    redact_fn: RedactFn,
    refresh: bool,
) -> dict[str, str]:
    """Redacts the missing keys' representatives EXACTLY once, then cache them.

    Returns ``{key: redacted}`` for the newly-redacted keys (empty when there
    are no misses). ``refresh`` overwrites any existing entries.
    """
    if not missing_keys:
        return {}
    missing_texts = [representative[key][0] for key in missing_keys]
    missing_extras = [representative[key][1] for key in missing_keys]
    redacted = redact_fn(missing_texts, missing_extras)
    if len(redacted) != len(missing_texts):
        raise ValueError(
            "redact_fn returned wrong length "
            f"({len(redacted)} != {len(missing_texts)})"
        )
    new_map = dict(zip(missing_keys, redacted))
    write(target.connection, target.table, new_map, overwrite=refresh)
    return new_map


def redact_cached(
    target: CacheTarget,
    texts: list[Any],
    extras: list[frozenset[str]],
    redact_fn: RedactFn,
    refresh: bool = False,
) -> list[Any]:
    """Redacts ``texts`` through the cache, running ``redact_fn`` once on misses.

    ``texts`` and the return value are ``list[Any]``, not ``list[str]``: a
    non-string / blank entry passes through unchanged (see step 1 below), so
    the stricter hint would misdescribe the public API's real contract.

    ``extras[i]`` is the force-redact extra-name set for ``texts[i]`` and MUST
    align 1:1 with ``texts``. Each item is keyed on ``(text, extras[i])``, so
    the same text under different extras is treated as DISTINCT work and never
    collapses onto an under-redacted entry (exact parity with the non-cached
    engine, which also keys its in-batch memoization on ``(text, extras)``).

    Steps:
      1. Key every input on ``(text, extras)``; distinct keys form the working
         set (non-string / empty inputs get no key and pass through unchanged).
      2. ``lookup`` the distinct keys -> cache hits (skipped when ``refresh``).
      3. Misses = distinct keys absent from hits; recover one representative
         ``(text, extras)`` pair per missing key.
      4. Call ``redact_fn`` EXACTLY ONCE, only on the missing distinct
         ``(text, extras)`` pairs.
      5. ``write`` the newly-redacted ``{key: redacted}`` back to the cache
         (overwriting existing entries when ``refresh``).
      6. Return a list aligned 1:1 with ``texts``, each mapped via the
         combined hit + new map.

    ``refresh=True`` ignores existing cache entries: every distinct key is
    treated as a miss, re-redacted, and OVERWRITTEN in the cache. Use it after
    the redaction logic changes so stale (under-redacted) entries are replaced.
    """
    if len(extras) != len(texts):
        raise ValueError(
            "extras must align 1:1 with texts "
            f"({len(extras)} != {len(texts)})"
        )
    keys = [_key_for(text, extra) for text, extra in zip(texts, extras)]
    representative = _representatives(texts, extras, keys)
    distinct_keys = list(representative.keys())

    # refresh: bypass the cache read so every key is re-redacted + overwritten.
    hits = (
        {}
        if refresh
        else lookup(target.connection, target.table, distinct_keys)
    )
    missing_keys = [key for key in distinct_keys if key not in hits]
    new_map = _redact_missing(
        target, representative, missing_keys, redact_fn, refresh
    )

    combined = {**hits, **new_map}
    return [
        text if key is None else combined[key]
        for text, key in zip(texts, keys)
    ]
