"""Tests for the Quilt.AI Snowflake client."""

import io
import re
from typing import Any
from unittest import mock

import pytest

from sharkninja.quilt import _snowflake

_LOADED_FILE = "s3://sn-prod-quilt-data/quilt/d/trends/T01.json"
_FAILED_FILE = "s3://sn-prod-quilt-data/quilt/d/discourse/D01.json"
_NULL_ERROR = "NULL result in a non-nullable column"


def test_copy_reports_loaded_and_failed_files() -> None:
    """COPY result rows become loaded counts and failed files."""
    client, scripts = _client(
        [
            (_LOADED_FILE, "LOADED", 1, 1, 1, 0, None, None, None, None),
            (
                _FAILED_FILE,
                "LOAD_FAILED",
                1,
                0,
                1,
                1,
                _NULL_ERROR,
                1,
                1,
                "RUN_ID",
            ),
        ]
    )

    result = client.copy_into_table(_snowflake.RUNS, "run-123")

    assert result == _snowflake.CopyResult(
        1, 1, ((_FAILED_FILE, _NULL_ERROR),)
    )
    sql = _without_comments(scripts[0])
    assert "@QUILT.DELIVERY_STAGE" in sql
    assert "'run-123'" in sql
    assert re.search(r"\bforce\b", sql, re.I) is None


def test_copy_with_no_new_files_reports_nothing() -> None:
    """The message row of a COPY with no new files counts as nothing."""
    client, _ = _client([("Copy executed with 0 files processed.",)])

    assert client.copy_into_table(
        _snowflake.RUNS, "run-123"
    ) == _snowflake.CopyResult(0, 0, ())


@pytest.mark.parametrize("table", _snowflake.LANDING_TABLES)
def test_copy_renders_table_and_pattern(
    table: _snowflake.LandingTable,
) -> None:
    """Each landing table renders its own COPY target and file pattern."""
    client, scripts = _client([("Copy executed with 0 files processed.",)])

    client.copy_into_table(table, "run-123")

    sql = _without_comments(scripts[0])
    assert f"copy into {table.name}" in sql
    assert f"pattern = '{table.file_pattern}'" in sql


def test_unrouted_files_returns_only_unmatched_json() -> None:
    """LIST rows outside the expected delivery depth fail routing when JSON."""
    nested = (
        "s3://sn-prod-quilt-data/quilt/2026-12-11/"
        "product-response-pools/nested/extra.json"
    )
    nested_pool = (
        "s3://sn-prod-quilt-data/quilt/2026-12-11/"
        "product-response-pools/nested/product-response-pools/a.json"
    )
    unknown_parent = (
        "s3://sn-prod-quilt-data/quilt/2026-12-11/"
        "unknown/product-response-pools/a.json"
    )
    undated = "s3://sn-prod-quilt-data/quilt/product-response-pools/a.json"
    stray = "s3://sn-prod-quilt-data/quilt/2026-11-23/segments/S01.json"
    client, _ = _client(
        [
            ("s3://sn-prod-quilt-data/quilt/2026-10-26/trends/T01.json",),
            ("s3://sn-prod-quilt-data/quilt/2026-11-23/answers/COF-01.json",),
            (
                "s3://sn-prod-quilt-data/quilt/2026-11-23/components/"
                "COF-SEG-GB.json",
            ),
            (
                "s3://sn-prod-quilt-data/quilt/2026-12-11/"
                "product-response-pools/DualZone_client_response_pool.json",
            ),
            (nested,),
            (nested_pool,),
            (unknown_parent,),
            (undated,),
            ("s3://sn-prod-quilt-data/quilt/2026-11-23/index.csv",),
            ("s3://sn-prod-quilt-data/quilt/2026-12-11/manifest.csv",),
            ("s3://sn-prod-quilt-data/quilt/2026-12-11/README.txt",),
            (stray,),
        ]
    )

    assert client.unrouted_files() == (
        nested,
        nested_pool,
        unknown_parent,
        undated,
        stray,
    )


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        (
            "quilt/2026-12-11/product-response-pools/a.json",
            True,
        ),
        (
            "s3://sn-prod-quilt-data/quilt/2026-12-11/"
            "product-response-pools/a.json",
            True,
        ),
        (
            "quilt/2026-12-11/unknown/product-response-pools/a.json",
            False,
        ),
        (
            "quilt/2026-12-11/product-response-pools/nested/"
            "product-response-pools/a.json",
            False,
        ),
        (
            "quilt/product-response-pools/a.json",
            False,
        ),
    ],
)
def test_product_response_pools_pattern_enforces_delivery_depth(
    path: str, expected: bool
) -> None:
    """The pool pattern accepts COPY keys and LIST URLs at exact depth."""
    pattern = _snowflake.PRODUCT_RESPONSE_POOLS.file_pattern
    assert bool(re.fullmatch(pattern, path)) is expected


def test_create_tables_never_replaces_the_table() -> None:
    """Table setup keeps the loaded rows."""
    client, scripts = _client([])

    client.create_tables()

    sql = _without_comments(scripts[0]).lower()
    for table in ("runs", "answers", "components", "product_response_pools"):
        assert f"create table if not exists quilt.{table}" in sql
    assert sql.count("_loaded_at timestamp_tz not null") == 4
    assert "create or replace table" not in sql


def _client(
    rows: list[tuple[Any, ...]],
) -> tuple[_snowflake.Client, list[str]]:
    """A client whose connector returns the rows and records each script."""
    scripts: list[str] = []

    def execute_stream(stream: io.StringIO) -> list[Any]:
        scripts.append(stream.getvalue())
        return [iter(rows)]

    connection = mock.MagicMock()
    connection.execute_stream.side_effect = execute_stream
    return _snowflake.Client(mock.MagicMock(), connection), scripts


def _without_comments(sql: str) -> str:
    """The SQL without its comment lines."""
    return "\n".join(
        line for line in sql.splitlines() if not line.startswith("--")
    )
