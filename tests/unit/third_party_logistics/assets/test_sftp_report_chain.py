"""In this module are tests for the shared SFTP report chain."""

import gzip
import pathlib
from typing import Final
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_report_chain

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_IDENTIFIER: Final = "example_report_migrated"
_PARTITION: Final = "2026-09-02"


def _spec(**overrides: object) -> _sftp_report_chain.ReportSpec:
    """A report whose file is found and read by stand-ins."""
    fields: dict = {
        "identifier": _IDENTIFIER,
        "partitions_def": dagster.DailyPartitionsDefinition(
            start_date="2026-09-01"
        ),
        "find_delivered_file": mock.Mock(
            return_value=pathlib.Path("/inbox/report.csv")
        ),
        "read_report": mock.Mock(
            return_value=pd.DataFrame({"sku": ["A1"], "total": ["3"]})
        ),
        "columns": ("sku", "total"),
    }
    fields.update(overrides)
    return _sftp_report_chain.ReportSpec(**fields)


def _by_name(
    assets: list[dagster.AssetsDefinition],
) -> dict[str, dagster.AssetsDefinition]:
    """The chain's assets by their key."""
    return {asset.key.to_user_string(): asset for asset in assets}


def test_the_chain_is_four_assets_in_order() -> None:
    """Tests one report builds its whole chain."""
    assets = _sftp_report_chain.build_report_assets(
        _spec(), _sftp_report_chain.CAFTP
    )

    assert [asset.key.to_user_string() for asset in assets] == [
        f"{_IDENTIFIER}_local",
        f"{_IDENTIFIER}_gzipped",
        f"{_IDENTIFIER}_in_s3_bucket",
        f"{_IDENTIFIER}_snowflake_table",
    ]


def test_the_download_takes_the_accounts_resource_pool_and_retry() -> None:
    """Every family on one account must share its guard rails."""
    local = _by_name(
        _sftp_report_chain.build_report_assets(
            _spec(), _sftp_report_chain.CAFTP
        )
    )[f"{_IDENTIFIER}_local"]

    assert "multiple_sftp_resource" in local.required_resource_keys
    assert local.op.pool == _constants.CAFTP_SFTP_POOL
    assert local.op.retry_policy == _constants.CAFTP_RETRY_POLICY


def test_the_partition_builder_is_forwarded() -> None:
    """A family's S3 layout reaches the upload and the `COPY INTO`."""
    partition_def = mock.Mock()
    with mock.patch.object(
        _sftp_report_chain._sftp_family,
        "build_downstream_assets",
        return_value=[],
    ) as downstream:
        _sftp_report_chain.build_report_assets(
            _spec(partition_def=partition_def), _sftp_report_chain.CAFTP
        )

    assert downstream.call_args.args[4].partition_def is partition_def


def test_a_delivery_is_downloaded_read_checked_and_gzipped(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the two upstream assets end to end, with SFTP stubbed."""
    monkeypatch.setattr(_sftp_report_chain, "_DOWNLOAD_ROOT", tmp_path)
    downloaded = tmp_path / "report.csv"
    downloaded.write_text("sku,total\nA1,3\n")
    find_delivered_file = mock.Mock(
        return_value=pathlib.Path("/inbox/report.csv")
    )
    read_report = mock.Mock(
        return_value=pd.DataFrame({"sku": ["A1"], "total": ["3"]})
    )
    spec = _spec(
        find_delivered_file=find_delivered_file, read_report=read_report
    )
    sftp_resource = mock.Mock()
    assets = _by_name(
        _sftp_report_chain.build_report_assets(spec, _sftp_report_chain.CAFTP)
    )

    with mock.patch.object(
        _sftp_report_chain.utils,
        "download_file_from_sftp",
        return_value=downloaded,
    ) as download:
        result = dagster.materialize(
            [assets[f"{_IDENTIFIER}_local"], assets[f"{_IDENTIFIER}_gzipped"]],
            partition_key=_PARTITION,
            resources={
                "multiple_sftp_resource": dagster.ResourceDefinition.hardcoded_resource(
                    sftp_resource
                ),
                "io_manager": dagster.FilesystemIOManager(
                    base_dir=str(tmp_path / "io")
                ),
            },
        )

    assert result.success
    assert find_delivered_file.call_args.args[1] is sftp_resource
    assert download.call_args.args[1] == pathlib.Path("/inbox/report.csv")
    assert read_report.call_args.args[1] == downloaded
    gzipped = result.output_for_node(f"{_IDENTIFIER}_gzipped")
    with gzip.open(gzipped, "rt") as file:
        assert file.read().splitlines()[0] == '"sku","total"'
    (check,) = result.get_asset_check_evaluations()
    assert check.passed


def test_an_empty_delivery_fails_naming_its_file_partition_and_table(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 0-byte file must fail with a message that names the file, the
    partition and the table."""
    monkeypatch.setattr(_sftp_report_chain, "_DOWNLOAD_ROOT", tmp_path)
    downloaded = tmp_path / "142-ClientInventory-20261130.csv"
    downloaded.write_bytes(b"")
    assets = _by_name(
        _sftp_report_chain.build_report_assets(
            _spec(read_report=lambda _logger, path: pd.read_csv(path)),
            _sftp_report_chain.CAFTP,
        )
    )

    with mock.patch.object(
        _sftp_report_chain.utils,
        "download_file_from_sftp",
        return_value=downloaded,
    ):
        result = dagster.materialize(
            [assets[f"{_IDENTIFIER}_local"], assets[f"{_IDENTIFIER}_gzipped"]],
            partition_key=_PARTITION,
            resources={
                "multiple_sftp_resource": dagster.ResourceDefinition.hardcoded_resource(
                    mock.Mock()
                ),
                "io_manager": dagster.FilesystemIOManager(
                    base_dir=str(tmp_path / "io")
                ),
            },
            raise_on_error=False,
        )

    assert not result.success
    (failure,) = [
        event
        for event in result.all_events
        if event.event_type == dagster.DagsterEventType.STEP_FAILURE
    ]
    user_failure = failure.step_failure_data.user_failure_data
    assert user_failure is not None
    message = str(user_failure.description)
    assert "142-ClientInventory-20261130.csv" in message
    assert "0 bytes" in message
    assert _PARTITION in message
    assert "THIRD_PARTY_LOGISTICS.EXAMPLE_REPORT_MIGRATED" in message
    assert "The 3PL must send the file again" in message


def test_the_target_table_is_schema_and_table() -> None:
    """The schema is the domain, as `snowflake.Client` creates it."""
    data_set = _sftp_report_chain.division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, "motivational_inventory_migrated"
    )

    assert (
        _sftp_report_chain.target_table(data_set)
        == "THIRD_PARTY_LOGISTICS.MOTIVATIONAL_INVENTORY_MIGRATED"
    )


def test_a_parse_error_points_at_a_layout_change() -> None:
    """A parse error can be a layout change that the reader must follow."""
    step = _sftp_report_chain._next_step(pd.errors.ParserError("bad row"))

    assert "update the reader" in step
