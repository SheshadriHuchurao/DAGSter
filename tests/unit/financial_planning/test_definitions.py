"""In this module are test finalcial planning for the module `definitions`."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import cast
from unittest import mock

import dagster
from sharkninja.common import env_id
from sharkninja.financial_planning import definitions
from sharkninja.financial_planning.assets import (
    _sftp_workbook,
    fx_rate_assumptions,
    landed_cost_assumptions,
)

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_FIXED_NOW = datetime(2025, 10, 1, 12, 0, 0)  # deterministic "today"
_FIXED_PARTITION = _FIXED_NOW.strftime("%Y-%m-%d")


def _patch_now() -> mock._patch:
    """Patch definitions.datetime.now() used by sensors for partition_key."""
    # definitions.py does: from datetime import datetime
    return mock.patch.object(definitions, "datetime", autospec=True)


def _patch_list_dir(files_with_mtime: list[tuple[str, int]]) -> mock._patch:
    """Patch definitions._list_dir_with_mtime to avoid SFTP mock complexity."""
    return mock.patch.object(
        definitions,
        "_list_dir_with_mtime",
        autospec=True,
        return_value=files_with_mtime,
    )


def _run_requests(result: object) -> list[dagster.RunRequest]:
    """
    Helper to make mypy happy: sensors may return SkipReason/SensorResult/None/etc,
    but in these tests we expect an iterable of RunRequest when files match.
    """
    return list(cast(Iterable[dagster.RunRequest], result))


# -----------------------------
# FPO Supplier
# -----------------------------
def test_fpo_supplier_sensor_returns_latest_run_request() -> None:
    """Sensor yields a run request for the latest matching supplier file (by mtime)."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("FPO_Supplier_File_old.xlsx", 100),
        ("FPO_Supplier_File_new.xlsx", 200),  # latest
        ("not_a_match.csv", 999),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW

        results = _run_requests(
            definitions.fpo_supplier_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith("fpo:FPO_Supplier_File_new.xlsx")
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["fpo_supplier_source_file"]
        == "FPO_Supplier_File_new.xlsx"
    )


def test_fpo_supplier_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the sensor yields nothing (empty list)."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("invalid_supplier_file.xlsx", 123),
        ("another_bad_name.xlsx", 456),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.fpo_supplier_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_fpo_supplier_assets_loaded() -> None:
    """Tests that the fpo supplier assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._fpo_supplier_assets
    }
    assert asset_names == {
        "fpo_supplier_local",
        "fpo_supplier_gzipped",
        "copy_fpo_supplier_s3_bucket",
        "load_fpo_supplier_snowflake_table",
        "fpo_supplier_dbt_refresh_trigger",
    }


# -----------------------------
# FPO Supplier Allocation
# -----------------------------
def test_fpo_supplier_allocation_sensor_returns_latest_run_request() -> None:
    """Sensor yields a run request for the latest matching supplier allocation file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("FPO_Supplier_File_older.xlsx", 100),
        ("FPO_Supplier_File_latest.xlsx", 500),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.fpo_supplier_allocation_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "fpo_alloc:FPO_Supplier_File_latest.xlsx:"
    )
    assert run_request.partition_key == _FIXED_PARTITION

    # NOTE: definitions.py currently sets this tag key for allocation sensor:
    assert (
        run_request.tags["fpo_supplier_source_file"]
        == "FPO_Supplier_File_latest.xlsx"
    )


def test_fpo_supplier_allocation_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the allocation sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("invalid_supplier_file.xlsx", 999),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.fpo_supplier_allocation_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_fpo_supplier_allocation_assets_loaded() -> None:
    """Tests that the supplier alloc assets are loaded."""
    asset_names = {
        asset.key.path[-1]
        for asset in definitions._fpo_supplier_allocation_assets
    }
    assert asset_names == {
        "fpo_supplier_allocation_local",
        "fpo_supplier_allocation_gzipped",
        "copy_fpo_supplier_allocation_s3_bucket",
        "load_fpo_supplier_allocation_snowflake_table",
        "fpo_supplier_alloc_dbt_refresh_trigger",
    }


# -----------------------------
# SRM Item Cost
# -----------------------------
def test_srm_item_cost_sensor_returns_latest_run_request() -> None:
    """Sensor yields a run request for the latest SRM item cost file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("SRM_Item_Cost_File_2025_09_01.xlsx", 100),
        ("SRM_Item_Cost_File_2025_10_01.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.srm_item_cost_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "item_cost:SRM_Item_Cost_File_2025_10_01.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["srm_item_cost_source_file"]
        == "SRM_Item_Cost_File_2025_10_01.xlsx"
    )


def test_srm_item_cost_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the SRM sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_cost_file.xlsx", 123)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.srm_item_cost_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


# -----------------------------
# EMEA Sales Volume
# -----------------------------
def test_emea_sales_sensor_returns_latest_run_request() -> None:
    """EMEA sensor yields a run request for the latest matching EMEA Sales Volume file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("EMEA Sales Volume 2024.xlsx", 100),
        ("EMEA Sales Volume 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.sales_volume_emea_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "sales_volume_emea:EMEA Sales Volume 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["emea_sales_source_file"]
        == "EMEA Sales Volume 2025.xlsx"
    )


def test_emea_sales_volume_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the EMEA sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_emea_sales_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.sales_volume_emea_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_emea_sales_volume_assets_loaded() -> None:
    """Tests that the emea_sales_volume assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._emea_sales_volume_asset
    }
    assert asset_names == {
        "emea_sales_volume_local",
        "emea_sales_volume_gzipped",
        "copy_emea_sales_s3_bucket",
        "load_emea_sales_snowflake_table",
        "emea_sales_dbt_refresh_trigger",
    }


# -----------------------------
# LATAM Sales Volume
# -----------------------------
def test_latam_sales_sensor_returns_latest_run_request() -> None:
    """LATAM sensor yields a run request for the latest matching LATAM Sales Volume file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("LATAM Sales Volume 2024.xlsx", 100),
        ("LATAM Sales Volume 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.sales_volume_latam_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)
    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "sales_volume_latam:LATAM Sales Volume 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["latam_sales_source_file"]
        == "LATAM Sales Volume 2025.xlsx"
    )


def test_latam_sales_volume_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the LATAM sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_latam_sales_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.sales_volume_latam_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_latam_sales_volume_assets_loaded() -> None:
    """Tests that the latam_sales_volume assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._latam_sales_volume_asset
    }
    assert asset_names == {
        "latam_sales_volume_local",
        "latam_sales_volume_gzipped",
        "copy_latam_sales_s3_bucket",
        "load_latam_sales_snowflake_table",
        "latam_sales_dbt_refresh_trigger",
    }


# -----------------------------
# NA Direct Sales Volume
# -----------------------------
def test_na_direct_sales_sensor_returns_latest_run_request() -> None:
    """NA direct sensor yields a run request for the latest matching NA Direct Sales Volume file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("NA Direct Sales Volume 2024.xlsx", 100),
        ("NA Direct Sales Volume 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.sales_volume_na_direct_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "sales_volume_na_direct:NA Direct Sales Volume 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["na_direct_sales_source_file"]
        == "NA Direct Sales Volume 2025.xlsx"
    )


def test_na_direct_sales_volume_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the NA direct sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_na_direct_sales_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.sales_volume_na_direct_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_na_direct_sales_volume_assets_loaded() -> None:
    """Tests that the na_direct_sales_volume assets are loaded."""
    asset_names = {
        asset.key.path[-1]
        for asset in definitions._na_direct_sales_volume_asset
    }
    assert asset_names == {
        "na_direct_sales_volume_local",
        "na_direct_sales_volume_gzipped",
        "copy_na_direct_sales_s3_bucket",
        "load_na_direct_sales_snowflake_table",
        "na_direct_sales_dbt_refresh_trigger",
    }


# -----------------------------
# NA Retail Sales Volume
# -----------------------------
def test_na_retail_sales_sensor_returns_latest_run_request() -> None:
    """NA retail sensor yields a run request for the latest matching NA Retail Sales Volume file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("NA Retail Sales Volume 2024.xlsx", 100),
        ("NA Retail Sales Volume 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.sales_volume_na_retail_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)
    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "sales_volume_na_retail:NA Retail Sales Volume 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["na_retail_sales_source_file"]
        == "NA Retail Sales Volume 2025.xlsx"
    )


def test_na_retail_sales_volume_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the NA retail sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_na_retail_sales_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.sales_volume_na_retail_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_na_retail_sales_volume_assets_loaded() -> None:
    """Tests that the na_retail_sales_volume assets are loaded."""
    asset_names = {
        asset.key.path[-1]
        for asset in definitions._na_retail_sales_volume_asset
    }
    assert asset_names == {
        "na_retail_sales_volume_local",
        "na_retail_sales_volume_gzipped",
        "copy_na_retail_sales_s3_bucket",
        "load_na_retail_sales_snowflake_table",
        "na_retail_sales_dbt_refresh_trigger",
    }


# -----------------------------
# Global Temp Discount
# -----------------------------
def test_global_temp_discount_sensor_returns_latest_run_request() -> None:
    """Global temp discount sensor yields a run request for the latest matching file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("Global Temporary Discount 2024.xlsx", 100),
        ("Global Temporary Discount 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.global_temp_discount_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "global_temp_discount:Global Temporary Discount 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["global_temp_disc_source_file"]
        == "Global Temporary Discount 2025.xlsx"
    )


def test_global_temp_discount_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, global temp discount sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_global_temp_discount_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.global_temp_discount_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_global_temp_discount_assets_loaded() -> None:
    """Tests that the global_temp_discount assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._global_temp_discount_asset
    }
    assert asset_names == {
        "global_temp_discount_local",
        "global_temp_discount_gzipped",
        "copy_global_temp_discount_s3_bucket",
        "load_global_temp_discount_snowflake_table",
        "global_temp_disc_dbt_refresh_trigger",
    }


# -----------------------------
# Container Quantity
# -----------------------------
def test_container_quantity_sensor_returns_latest_run_request() -> None:
    """Container quantity sensor yields a run request for the latest matching file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("America Landed Cost Assumption 2024.xlsx", 100),
        ("America Landed Cost Assumption 2025.xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.container_quantity_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)
    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "container_quantity:America Landed Cost Assumption 2025.xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["container_qty_source_file"]
        == "America Landed Cost Assumption 2025.xlsx"
    )


def test_container_quantity_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, container quantity sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_container_quantity_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.container_quantity_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_container_quantity_assets_loaded() -> None:
    """Tests that the Container Quantity assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._container_quantity_asset
    }
    assert asset_names == {
        "container_quantity_local",
        "container_quantity_gzipped",
        "copy_container_quantity_s3_bucket",
        "load_container_quantity_snowflake_table",
        "container_quantity_dbt_refresh_trigger",
    }


# -----------------------------
# Non-SRM Cost
# -----------------------------
def test_non_srm_cost_sensor_returns_latest_run_request() -> None:
    """Non-SRM sensor yields a run request for the latest matching file."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("Non-SRM Costs.xlsx", 100),
        ("Non-SRM Costs (new).xlsx", 200),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = _run_requests(
            definitions.non_srm_cost_sensor(
                context, finance_planning_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key is not None
    assert run_request.run_key.startswith(
        "non_srm_cost:Non-SRM Costs (new).xlsx"
    )
    assert run_request.partition_key == _FIXED_PARTITION
    assert (
        run_request.tags["non_srm_cost_source_file"]
        == "Non-SRM Costs (new).xlsx"
    )


def test_non_srm_cost_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, non-SRM sensor yields nothing."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [("invalid_non_srm_cost_file.xlsx", 999)]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.non_srm_cost_sensor(
                    context, finance_planning_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_non_srm_cost_assets_loaded() -> None:
    """Tests that the Non SRM Cost assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._non_srm_cost_asset
    }
    assert asset_names == {
        "non_srm_item_cost_local",
        "non_srm_item_cost_gzipped",
        "copy_non_srm_cost_s3_bucket",
        "load_non_srm_cost_snowflake_table",
        "non_srm_cost_dbt_refresh_trigger",
    }


# -----------------------------
# Landed Cost Assumptions and FX Rates
# -----------------------------
_WORKBOOK_SPECS = (*landed_cost_assumptions.SPECS, *fx_rate_assumptions.SPECS)
_DELIVERED_AT = 1_760_000_000


def test_the_workbook_sensor_requests_one_run_for_each_settled_file() -> None:
    """Tests that one tick starts the job of each settled workbook, keyed and
    tagged by its file. Other files are ignored."""
    settled, unsettled = _WORKBOOK_SPECS[:-1], _WORKBOOK_SPECS[-1]
    files = [
        ("America Landed Cost Assumptions.xlsx", _DELIVERED_AT),
        # FX rate actuals come from Oracle SRM, so this file must start no run.
        ("FX Rate Actuals.xlsx", _DELIVERED_AT),
        *((f"~${spec.file_name}", _DELIVERED_AT) for spec in settled),
        *((spec.file_name, _DELIVERED_AT) for spec in settled),
        (unsettled.file_name, _DELIVERED_AT + 550),
    ]

    run_requests = _evaluate(files, _DELIVERED_AT + 600)

    assert [
        (request.job_name, request.run_key, request.tags)
        for request in run_requests
    ] == [
        (
            f"financial_planning_{spec.table}",
            f"{spec.table}:{spec.file_name}:{_DELIVERED_AT}",
            {
                _sftp_workbook.SOURCE_FILE_TAG: spec.file_name,
                _sftp_workbook.SOURCE_MTIME_TAG: str(_DELIVERED_AT),
            },
        )
        for spec in settled
    ]


def test_the_workbook_sensor_waits_for_a_running_job() -> None:
    """Tests that a workbook whose job is still running gets no new run, so
    two runs never load the same file at the same time."""
    spec = _WORKBOOK_SPECS[0]

    assert not _evaluate(
        [(spec.file_name, _DELIVERED_AT)],
        _DELIVERED_AT + 600,
        running_jobs=frozenset({f"financial_planning_{spec.table}"}),
    )


def test_the_workbook_sensor_requests_nothing_without_deliveries() -> None:
    """Tests that a tick with no workbook on the SFTP site starts no run."""
    assert not _evaluate(
        [("America Landed Cost Assumptions.xlsx", _DELIVERED_AT)],
        _DELIVERED_AT + 600,
    )


def test_each_workbook_has_its_own_job_and_the_sensor_starts_all() -> None:
    """Tests the assets and retry tags of each job, and that the sensor
    starts every job and follows the environment."""
    assert len(definitions._workbook_jobs) == len(_WORKBOOK_SPECS)
    resolved = _resolved_workbook_definitions()

    for spec in _WORKBOOK_SPECS:
        job = resolved.resolve_job_def(f"financial_planning_{spec.table}")
        assert job.asset_layer.executable_asset_keys == set(spec.asset_keys)
        assert job.tags["dagster/max_retries"] == "2"
        assert job.tags["domain"] == "financial_planning"
    sensor = definitions.sftp_workbook_sensor
    assert {target.job_name for target in sensor.targets} == {
        job.name for job in definitions._workbook_jobs
    }
    assert sensor.default_status == env_id.default_sensor_status


def test_each_workbook_table_has_a_freshness_check() -> None:
    """Tests that each job runs only its own table's freshness check, and
    that the checks' sensor follows the environment."""
    resolved = _resolved_workbook_definitions()

    for spec in _WORKBOOK_SPECS:
        job = resolved.resolve_job_def(f"financial_planning_{spec.table}")
        freshness = {
            key.asset_key
            for key in job.asset_layer.asset_graph.asset_check_keys
            if key.name == "freshness_check"
        }
        assert freshness == {spec.asset_keys[-1]}
    sensor = definitions._workbook_freshness_sensor
    assert sensor.default_status == env_id.default_sensor_status


def test_the_workbook_definitions_are_registered() -> None:
    """Tests that the workbooks' assets, freshness checks, jobs and sensors
    are in the package's definitions."""
    repository = definitions.defs
    assets = [id(asset) for asset in repository.assets or []]
    checks = [id(check) for check in repository.asset_checks or []]
    jobs = [id(job) for job in repository.jobs or []]
    sensors = [id(sensor) for sensor in repository.sensors or []]
    workbook_assets = [
        *definitions._landed_cost_assets,
        *definitions._fx_rate_assets,
    ]

    assert all(id(a) in assets for a in workbook_assets)
    assert all(id(c) in checks for c in definitions._workbook_freshness_checks)
    assert all(id(j) in jobs for j in definitions._workbook_jobs)
    assert all(
        id(s) in sensors
        for s in [
            definitions.sftp_workbook_sensor,
            definitions._workbook_freshness_sensor,
        ]
    )


def test_listing_the_sftp_directory_closes_the_client() -> None:
    """Tests that each sensor tick closes its SFTP connection."""
    resource = mock.Mock()
    entry = mock.Mock(filename="Royalties.xlsx", st_mtime=_DELIVERED_AT)
    resource.get_client.return_value.listdir_attr.return_value = [entry]

    with mock.patch.object(definitions.sftp, "close_client") as close:
        files = definitions._list_dir_with_mtime(
            mock.Mock(), resource, _sftp_workbook.SFTP_DIRECTORY
        )

    assert files == [("Royalties.xlsx", _DELIVERED_AT)]
    close.assert_called_once()


def _evaluate(
    files: list[tuple[str, int]],
    now: float,
    running_jobs: frozenset[str] = frozenset(),
) -> list[dagster.RunRequest]:
    """One tick of the workbook sensor, over a stubbed SFTP listing and
    stubbed runs in progress."""
    with _patch_list_dir(files), mock.patch.object(
        definitions.time, "time", return_value=now
    ), mock.patch.object(
        definitions.utils,
        "skip_reason_if_job_running",
        side_effect=lambda _context, job_name: (
            dagster.SkipReason("running") if job_name in running_jobs else None
        ),
    ):
        return list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.sftp_workbook_sensor(
                    dagster.build_sensor_context(),
                    finance_planning_sftp_resource=mock.Mock(),
                ),
            )
        )


def _resolved_workbook_definitions() -> dagster.Definitions:
    """The workbooks' assets, freshness checks and jobs, with stub
    resources, so that tests can resolve each job."""
    return dagster.Definitions(
        assets=[
            *definitions._landed_cost_assets,
            *definitions._fx_rate_assets,
        ],
        asset_checks=definitions._workbook_freshness_checks,
        jobs=definitions._workbook_jobs,
        resources={
            key: dagster.ResourceDefinition.hardcoded_resource(mock.Mock())
            for key in (
                "finance_planning_sftp_resource",
                "s3_resource",
                "snowflake",
            )
        },
    )
