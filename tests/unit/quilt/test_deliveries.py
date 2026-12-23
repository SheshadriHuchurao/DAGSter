"""Tests for the Quilt.AI delivery assets."""

import os
from collections.abc import Iterable
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.quilt import _snowflake
from sharkninja.quilt.assets import deliveries
from tests.unit import conftest


def test_load_stages_the_quilt_prefix_and_reports_counts() -> None:
    """A load stages the Quilt prefix and reports each table's counts."""
    results, client = _materialize(
        {
            _snowflake.RUNS: _snowflake.CopyResult(16, 16, ()),
            _snowflake.ANSWERS: _snowflake.CopyResult(113, 113, ()),
            _snowflake.COMPONENTS: _snowflake.CopyResult(399, 399, ()),
            _snowflake.PRODUCT_RESPONSE_POOLS: _snowflake.CopyResult(
                25, 25, ()
            ),
        }
    )

    client.create_stage_from_resource.assert_called_once_with(
        s3_resource=mock.ANY,
        bucket="sn-prod-quilt-data",
        s3_prefix="quilt",
        stage_name="QUILT.DELIVERY_STAGE",
    )
    assert [
        (
            _metadata(result)["files_loaded"],
            _metadata(result)["snowflake_table"],
        )
        for result in results
    ] == [
        (16, "TEST_DB.QUILT.RUNS"),
        (113, "TEST_DB.QUILT.ANSWERS"),
        (399, "TEST_DB.QUILT.COMPONENTS"),
        (25, "TEST_DB.QUILT.PRODUCT_RESPONSE_POOLS"),
    ]


def test_failed_file_fails_the_run_and_names_it() -> None:
    """A skipped file fails the run and names the file."""
    failed = (("s3://sn-prod-quilt-data/quilt/d/discourse/D01.json", "bad"),)

    with pytest.raises(dagster.Failure, match="D01.json"):
        _materialize(
            {
                _snowflake.RUNS: _snowflake.CopyResult(15, 15, failed),
                _snowflake.ANSWERS: _snowflake.CopyResult(0, 0, ()),
                _snowflake.COMPONENTS: _snowflake.CopyResult(0, 0, ()),
                _snowflake.PRODUCT_RESPONSE_POOLS: _snowflake.CopyResult(
                    0, 0, ()
                ),
            }
        )


def test_unrouted_file_fails_the_run_and_names_it() -> None:
    """A delivery file in an unrouted folder fails the run and names it."""
    unrouted = ("s3://sn-prod-quilt-data/quilt/2026-11-23/segments/S01.json",)

    with pytest.raises(dagster.Failure, match="S01.json"):
        _materialize(
            {
                _snowflake.RUNS: _snowflake.CopyResult(0, 0, ()),
                _snowflake.ANSWERS: _snowflake.CopyResult(0, 0, ()),
                _snowflake.COMPONENTS: _snowflake.CopyResult(0, 0, ()),
                _snowflake.PRODUCT_RESPONSE_POOLS: _snowflake.CopyResult(
                    0, 0, ()
                ),
            },
            unrouted=unrouted,
        )


def _materialize(
    copy_results: dict[_snowflake.LandingTable, _snowflake.CopyResult],
    unrouted: tuple[str, ...] = (),
) -> tuple[list[dagster.MaterializeResult], mock.MagicMock]:
    """The asset's results and its Snowflake client for one load."""
    client = mock.create_autospec(_snowflake.Client, instance=True)
    client.copy_into_table.side_effect = lambda table, _run_id: copy_results[
        table
    ]
    client.unrouted_files.return_value = unrouted
    resource, _, _ = conftest.build_mock_snowflake_resource()
    with (
        mock.patch.dict(os.environ, {"SNOWFLAKE_DATABASE": "TEST_DB"}),
        mock.patch.object(_snowflake, "Client", return_value=client),
    ):
        raw_results = deliveries.quilt_delivery(
            dagster.build_asset_context(),
            snowflake=resource,
            new_s3_resource=mock.MagicMock(),
        )
        assert isinstance(raw_results, Iterable)
        results = list(raw_results)
    assert all(
        isinstance(result, dagster.MaterializeResult) for result in results
    )
    return results, client


def _metadata(result: dagster.MaterializeResult) -> dict[str, Any]:
    """The plain values of the asset metadata."""
    return {
        key: value.value if isinstance(value, dagster.MetadataValue) else value
        for key, value in (result.metadata or {}).items()
    }
