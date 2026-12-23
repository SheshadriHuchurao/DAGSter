"""Redaction strategy dispatch over the masking engine."""

from __future__ import annotations

import enum
from typing import Any

from sharkninja.common.pii_redaction import cache, engine


class Strategy(str, enum.Enum):
    """Redaction strategy for a single column or VARIANT leaf."""

    HASH = "HASH"
    TEXT = "TEXT"
    TEXT_ASSIGNEE = "TEXT_ASSIGNEE"


def apply_hash(values: list[Any]) -> list[Any]:
    """SHA-256 pseudonymizes each value (non-strings pass through)."""
    return [engine.pii_hash(value) for value in values]


def apply_text(
    values: list[Any],
    extras: list[frozenset[str]],
    cache_target: "cache.CacheTarget | None" = None,
    refresh_cache: bool = False,
    column_path: "str | None" = None,
) -> list[Any]:
    """Presidio-redacts each value via one batched analyzer instance.

    ``extras[i]`` is a set of names force-redacted in ``values[i]`` (the
    record-level assignee names that back up Presidio's NER). Non-string /
    empty values pass through unchanged.

    When ``cache_target`` is provided the expensive engine batch is routed
    through the persistent ``(text, extras)``-keyed redaction cache, so a
    fragment is only ever redacted once across rows and runs. When it is
    ``None`` (unit tests, dry runs) the engine is called directly, byte-for-
    byte identical to the pre-cache behavior. Bundling the connection and its
    per-schema table into one ``CacheTarget`` (rather than two separate
    parameters) also makes "conn without table" structurally impossible.

    ``column_path`` is only used to name the column in the warning logged when
    the last-resort scrub has to mask a value the recognizers missed.
    """
    if len(extras) != len(values):
        raise ValueError("extras must align 1:1 with values")
    texts: list[str] = []
    indices: list[int] = []
    text_extras: list[frozenset[str]] = []
    result: list[Any] = list(values)
    for index, value in enumerate(values):
        if not isinstance(value, str) or not value.strip():
            continue
        indices.append(index)
        texts.append(value)
        text_extras.append(extras[index])
    if not texts:
        return result
    # Strict for BOTH paths: the engine silently returns text UNREDACTED when
    # the analyzer is unavailable, so verify it is ready HERE first — a missing
    # model must raise and abort, never let PII pass through as if redacted (and
    # on the cached path, never poison the insert-only cache with an unredacted
    # fallback that would then be served forever). No-op once the analyzer is
    # initialized, so output stays byte-for-byte identical to the pre-cache
    # behavior.
    engine.ensure_ready()
    if cache_target is None:
        redacted = engine.redact_pii_text_batch(texts, text_extras)
        # PREVENTIVE control: a value a recognizer missed is masked by the
        # last-resort scrub (same anonymizer, same placeholder) and logged by
        # shape, so one straggler cannot leak downstream and cannot fail the
        # whole batch either.
        redacted = engine.enforce_texts_clean(redacted, column_path)
    else:

        def _redact_and_check(
            miss_texts: list[str], miss_extras: list[frozenset[str]]
        ) -> list[str]:
            out = engine.redact_pii_text_batch(miss_texts, miss_extras)
            # Scrub BEFORE returning so cache.write persists the CLEAN value
            # (the cache is insert-only; a poisoned entry would be served
            # forever). The scrub happens here, not after redact_cached, so the
            # cached entry and the returned value are the same text.
            return engine.enforce_texts_clean(out, column_path)

        redacted = cache.redact_cached(
            cache_target,
            texts,
            text_extras,
            _redact_and_check,
            refresh=refresh_cache,
        )
        # Final gate over BOTH hits and misses. _redact_and_check only sees
        # MISS values; a cache HIT is returned straight from the cache table, so
        # a row poisoned by an earlier build (patterns changed without a
        # REDACTION_LOGIC_VERSION bump, or a manual seed) would otherwise bypass
        # the 0-leak check the non-cache path applies to every value. A hit
        # scrubbed here is NOT written back to the cache — the stale entry is
        # retired by a version bump, not by a silent in-place fix.
        redacted = engine.enforce_texts_clean(redacted, column_path)
    for index, value in zip(indices, redacted):
        result[index] = value
    return result
