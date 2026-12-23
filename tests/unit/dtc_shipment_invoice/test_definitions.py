"""In this module are test dtc shipment invoice for the module `definitions`."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import cast
from unittest import mock

import dagster
from sharkninja.dtc_shipment_invoice import definitions

# It is fine for tests to access protected members.
# pylint: disable=protected-access
# pylint: disable=R0801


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


def test_purolator_invoice_sensor_returns_latest_run_request() -> None:
    """Sensor yields a run request for the latest matching purolator file (by mtime)."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("INCSV_old.csv", 100),
        ("INCSV_new.csv", 200),  # latest
        ("not_a_match.xlsx", 999),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW

        results = _run_requests(
            definitions.purolator_invoice_sensor(
                context, dtc_shipment_invoice_sftp_resource=resource
            )
        )

    assert len(results) == 1
    run_request = results[0]
    assert isinstance(run_request, dagster.RunRequest)

    assert run_request.run_key == "purolator:INCSV_new.csv"
    assert run_request.tags["purolator_invoice_source_file"] == "INCSV_new.csv"
    assert run_request.partition_key == _FIXED_PARTITION
    assert run_request.tags["purolator_invoice_source_file"] == "INCSV_new.csv"


def test_purolator_invoice_sensor_returns_nothing_for_unexpected_file_name() -> (
    None
):
    """If no files match the regex, the sensor yields nothing (empty list)."""
    context = dagster.build_sensor_context()
    resource = mock.Mock()

    files = [
        ("invalid_purolator_file.xlsx", 123),
        ("another_bad_name.xlsx", 456),
    ]

    with _patch_list_dir(files), _patch_now() as dt_mock:
        dt_mock.now.return_value = _FIXED_NOW
        results = list(
            cast(
                Iterable[dagster.RunRequest],
                definitions.purolator_invoice_sensor(
                    context, dtc_shipment_invoice_sftp_resource=resource
                ),
            )
        )

    assert not results


def test_purolator_invoice_assets_loaded() -> None:
    """Tests that the purolator invoice assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._purolator_invoice_assets
    }
    assert asset_names == {
        "purolator_shipment_invoice_local",
        "purolator_shipment_invoice_gzipped",
        "copy_purolator_shipment_invoice_s3_bucket",
        "load_purolator_shipment_invoice_snowflake_table",
    }
