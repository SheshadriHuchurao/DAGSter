# pylint: disable=protected-access
"""Sandbox integration: read a tiny subset, redact, MERGE, verify 0 residual.

Skipped unless ``PII_REDACTION_RUN_SANDBOX=1`` is set, so unit CI never
requires a live Snowflake. When the gate IS set it runs a REAL end-to-end
round-trip against a throwaway ``SN_DEV_*`` target: plan -> run_batch (read +
redact + cache + MERGE) -> residual-PII audit == 0, then drops the target.
This is the only test that exercises the actual Snowflake SQL (staging DDL,
PARSE_JSON MERGE, write_pandas casing, REGEXP_COUNT audit) against a warehouse.

Connection uses the same key-pair env the local tooling uses
(SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER / SNOWFLAKE_ROLE /
SNOWFLAKE_PRIVATE_KEY_PATH[/_PASSPHRASE]).
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import logging
import os
import pathlib
import uuid
from typing import Any

import pytest
import snowflake.connector
from cryptography.hazmat.primitives import serialization

from sharkninja.common.pii_redaction import (
    audit,
    cache,
    config,
    engine,
    snowflake_io,
    watermark,
)
from sharkninja.pii_redaction import sources
from sharkninja.pii_redaction.assets import batch_engine, redaction

# No personal-DB default: an explicit PII_SANDBOX_DATABASE, else the
# caller's configured SNOWFLAKE_DATABASE — never a hard-coded personal DB.
_SANDBOX_DB = os.environ.get("PII_SANDBOX_DATABASE") or os.environ.get(
    "SNOWFLAKE_DATABASE", ""
)

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("PII_REDACTION_RUN_SANDBOX") != "1",
        reason=(
            "set PII_REDACTION_RUN_SANDBOX=1 to run the live sandbox "
            "round-trip"
        ),
    ),
    # Without a database the targets below would be built as ".PII_REDACTED.X",
    # which fails deep inside Snowflake with an opaque parse error. Skip with an
    # actionable reason instead.
    pytest.mark.skipif(
        not _SANDBOX_DB,
        reason=(
            "no sandbox database: set PII_SANDBOX_DATABASE (or "
            "SNOWFLAKE_DATABASE) to a throwaway database"
        ),
    ),
]


def _private_key_der() -> Any:
    path = os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
    passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None
    key = serialization.load_pem_private_key(
        pathlib.Path(path).read_bytes(),
        password=passphrase.encode() if passphrase else None,
    )
    return key.private_bytes(
        serialization.Encoding.DER,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )


def _connect() -> Any:
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        role=os.environ.get("SNOWFLAKE_ROLE"),
        private_key=_private_key_der(),
    )


def test_sandbox_sf_subset_roundtrip_zero_residual() -> None:
    """Sandbox sf subset roundtrip zero residual."""
    logger = logging.getLogger("pii_sandbox_test")
    target = f"{_SANDBOX_DB}.PII_REDACTED.IT_SF_EMAIL_{uuid.uuid4().hex[:8].upper()}"
    run = config.RedactionRunConfig(
        target_override=target,
        start_date="2026-07-19",
        end_date="2026-07-20",
    )
    cfg = dataclasses.replace(
        sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"], target_table=target
    )
    conn = _connect()
    try:
        engine.ensure_ready()
        cache.ensure_cache_table(conn, cache.cache_table(cfg.target_table))
        specs = redaction.plan_table_batches(conn, cfg, run, logger)
        merged = sum(
            batch_engine.run_batch(conn, spec, logger) for spec in specs
        )
        # run_batch already asserts 0 residual per batch; re-scan the whole
        # target as an independent check that nothing leaked.
        counts = audit.residual_pii_counts(conn, cfg)
        assert counts, "expected at least one free-text column scanned"
        assert all(n == 0 for n in counts.values()), counts
        assert merged >= 0
    finally:
        conn.cursor().execute(f"DROP TABLE IF EXISTS {target}")
        conn.close()


def test_sandbox_recurring_watermark_roundtrip_and_advance() -> None:
    """The watermark DAILY-run path, isolated.

    Seed a throwaway watermark key, derive the window from it (low = seed -
    lookback, high = data high-water), redact + MERGE + audit into a
    throwaway target (0 residual), then advance the watermark to ``high``
    and confirm it round-trips. Re-running the same window is idempotent
    (full_refresh overwrite; stable row count).
    """
    logger = logging.getLogger("pii_sandbox_recurring")
    suffix = uuid.uuid4().hex[:8].upper()
    target = f"{_SANDBOX_DB}.PII_REDACTED.IT_RECUR_SF_{suffix}"
    # Keep the REAL table_key: run_batch reconstructs cfg via
    # REDACTION_CONFIGS[spec.table_key], so a throwaway key would KeyError.
    # Isolation is via the sandbox DB + a throwaway target + cleanup.
    cfg = dataclasses.replace(
        sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"], target_table=target
    )
    wm_key = cfg.table_key
    seed = dt.datetime(2026, 7, 18, tzinfo=dt.timezone.utc)
    conn = _connect()
    try:
        snowflake_io.set_session_utc(conn)
        engine.ensure_ready()
        watermark.ensure_watermark_table(conn, cfg)

        # pre-clean: advance is max-guarded (forward-only), so a stale higher
        # watermark row would make the seed round-trip non-deterministic.
        conn.cursor().execute(
            f"DELETE FROM {watermark.watermark_table(cfg)} "
            f"WHERE TABLE_KEY = '{wm_key}'"
        )
        # seed + read-back round-trip
        watermark.advance_watermark(conn, cfg, seed)
        assert watermark.read_watermark(conn, cfg) == seed

        low = (seed - dt.timedelta(days=1)).isoformat()
        high = watermark.high_water(conn, cfg, low)
        assert high is not None, "expected SF rows in the watermark window"
        where = config.resolve_watermark_range(cfg, low, high.isoformat())

        def _run() -> Any:
            specs = batch_engine.plan_specs(
                conn,
                cfg,
                batch_engine.PlanOptions(
                    where=where,
                    merge_where=None,
                    full_refresh=True,
                    refresh_cache=False,
                    batch_size=60_000,
                    dry_run=False,
                ),
                logger,
            )
            return sum(batch_engine.run_batch(conn, s, logger) for s in specs)

        _run()
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {target}")
        rows_first = cur.fetchone()[0]
        _run()  # idempotent re-run of the same window
        cur.execute(f"SELECT COUNT(*) FROM {target}")
        rows_second = cur.fetchone()[0]

        counts = audit.residual_pii_counts(conn, cfg)
        assert all(n == 0 for n in counts.values()), counts
        assert rows_first == rows_second  # full_refresh overwrite, no growth

        # advance-on-success + round-trip
        watermark.advance_watermark(conn, cfg, high)
        assert watermark.read_watermark(conn, cfg) == high
    finally:
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {target}")
        cur.execute(
            f"DELETE FROM {watermark.watermark_table(cfg)} "
            f"WHERE TABLE_KEY = '{wm_key}'"
        )
        conn.close()
