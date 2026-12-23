"""In this module are tests for the Metro assets."""

import contextlib
import datetime
import gzip
import pathlib
from collections.abc import Iterator
from typing import Any, Final, Union
from unittest import mock

import pytest
import snowflake.connector

import dagster
from sharkninja.common import constants
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    assets,
    deliveries,
    loads,
)
from sharkninja.third_party_logistics.families.motivational import (
    assets as motivational_assets,
)

_CONFIG: Final = metro_constants.RTL_CYCLECOUNT_CONFIG
_CLIENT: Final = (
    "sharkninja.third_party_logistics.assets._sftp_family.sn_snowflake.Client"
)
_PARTITION: Final = "2026-06-12"
_REPORT: Final = (
    "Cycle count form - Metro RTL,,,,,,,,,,\n,,,,,,,,,,\n,,,,,,,,,,\n"
    ",,,,Metro RTL,,,,MBI,,\n"
    # Reordered, to show the CSV follows the table's column order.
    "Item #,Whs,Location,Date,Book qty,Count,Discrepancy,"
    "MBI qty,MBI disc,Unit $,Discrepancy $\n"
    "FS605C,METRO,,12-Jun-26,0,0,0,,,,\n"
)
_NAMES: Final = (
    "RETAIL- 06-12-2026 B#5.csv",
    "RETAIL- 06-12-2026 O'B\\#6.csv",
)
_REMOTE_NAMES: Final = (
    _NAMES[0],
    _NAMES[1].replace(".csv", "-20260615074009.csv"),
)
_OLD: Final = ("RETAIL- 06-12-2026 B#4.csv", 3, 1)


def _found(tmp_path: pathlib.Path) -> list[deliveries.Delivery]:
    """Two delivered files, the second archived, written locally."""
    for remote_name in _REMOTE_NAMES:
        (tmp_path / remote_name).write_text(_REPORT)
    return [
        deliveries.Delivery(name, pathlib.Path("/remote") / remote_name, 9, 2)
        for name, remote_name in zip(_NAMES, _REMOTE_NAMES)
    ]


def _listing(
    found: list[deliveries.Delivery], present: frozenset[str] = frozenset()
) -> deliveries.Listing:
    """A listing holding `found` for the partition, and `present` besides."""
    return deliveries.Listing(
        {datetime.date.fromisoformat(_PARTITION): found} if found else {},
        present | {delivery.key for delivery in found},
    )


def _materialize(
    listing: deliveries.Listing,
    tmp_path: pathlib.Path,
    resources: dict[str, mock.Mock],
    count: int = 4,
    previously_loaded: Union[loads.Files, None] = None,
) -> dagster.ExecuteInProcessResult:
    """The first `count` assets of one partition, every system stubbed."""

    def download(
        _context: dagster.AssetExecutionContext,
        paths: list[pathlib.Path],
        _resource: mock.Mock,
        _directory: pathlib.Path,
    ) -> list[pathlib.Path]:
        return [tmp_path / path.name for path in paths]

    @contextlib.contextmanager
    def one_connection(_logger: mock.Mock, _resource: mock.Mock) -> Iterator:
        yield mock.Mock()

    with mock.patch.object(
        assets.deliveries, "list_deliveries", return_value=listing
    ), mock.patch.object(
        assets.deliveries, "one_connection", side_effect=one_connection
    ), mock.patch.object(
        assets.utils, "download_files_from_sftp", side_effect=download
    ), mock.patch.object(
        assets, "_DOWNLOAD_ROOT", tmp_path / "work"
    ), mock.patch.object(
        assets.loads, "loaded_files", return_value=previously_loaded or {}
    ):
        return dagster.materialize(
            assets.build_report_assets(_CONFIG)[:count],
            partition_key=_PARTITION,
            resources={
                name: dagster.ResourceDefinition.hardcoded_resource(resource)
                for name, resource in resources.items()
            },
        )


def _snowflake(
    rows_deleted: int,
    rows_loaded: int,
    error: Union[BaseException, None] = None,
) -> object:
    """Snowflake's answer to each script, as its statements' results."""

    def execute(script: str, _fields: object = None) -> list[tuple[Any, ...]]:
        if script == _sftp_family.CURRENT_SCHEMA_SCRIPT:
            return [("TEST_DATABASE", "THIRD_PARTY_LOGISTICS")]
        if error:
            raise error
        done = ("Statement executed successfully.",)
        return [done, (rows_deleted,), ("f", "LOADED", 1, rows_loaded), done]

    return execute


def _table_load(
    tmp_path: pathlib.Path, snowflake_answers: object
) -> mock.Mock:
    """A replace's inputs for one delivered file, invoked without a run."""
    table_load = mock.Mock()
    table_load.context.partition_key = _PARTITION
    table_load.client.execute_domain_script.side_effect = snowflake_answers
    table_load.gzipped = assets.DateFiles(
        files=[assets.LocalFile(_found(tmp_path)[0], tmp_path / "x.gz")],
        kept={},
        orphaned=[],
    )
    return table_load


def _stubbed() -> tuple[dict[str, mock.Mock], mock.Mock]:
    """Every resource the chain takes, and the Snowflake connection."""
    snowflake_resource = mock.MagicMock()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    return (
        {
            "multiple_sftp_resource": mock.Mock(),
            "s3_resource": mock.Mock(),
            "snowflake": snowflake_resource,
        },
        connection,
    )


def test_the_pool_is_the_accounts_not_a_vendors() -> None:
    """Every 3PL on the caftp account serializes on one pool."""
    for report_assets in assets.REPORT_ASSETS.values():
        assert report_assets[0].op.pool == _constants.CAFTP_SFTP_POOL
    for asset in motivational_assets.MOTIVATIONAL_MIGRATED_ASSETS:
        if asset.key.to_user_string().endswith("_local"):
            assert asset.op.pool == _constants.CAFTP_SFTP_POOL


def test_the_download_retries_a_refused_caftp_session() -> None:
    """Another 3PL may hold the shared account; a retry only re-downloads."""
    for report_assets in assets.REPORT_ASSETS.values():
        assert (
            report_assets[0].op.retry_policy == _constants.CAFTP_RETRY_POLICY
        )


def test_a_date_without_a_delivery_or_rows_skips_the_chain(
    tmp_path: pathlib.Path,
) -> None:
    """Cycle counts are not daily, so a backfill must not fail on a gap."""
    result = _materialize(
        _listing([]),
        tmp_path,
        {"multiple_sftp_resource": mock.Mock()},
        count=2,
    )

    assert result.success
    assert not result.get_asset_materialization_events()


def test_every_file_is_gzipped_in_the_tables_column_order(
    tmp_path: pathlib.Path,
) -> None:
    """The load is positional, so a reordered header must not shift."""
    result = _materialize(
        _listing(_found(tmp_path)),
        tmp_path,
        {"multiple_sftp_resource": mock.Mock()},
        count=2,
    )

    date_files = result.output_for_node(f"{_CONFIG.identifier}_gzipped")
    assert [f.delivery.file_name for f in date_files.files] == list(_NAMES)
    with gzip.open(date_files.files[0].path, "rt") as csv_file:
        header, row = csv_file.read().splitlines()
    assert header == ",".join(f'"{column}"' for column in _CONFIG.columns)
    assert row.startswith('"FS605C",,"METRO"')
    assert [
        check.passed for check in result.get_asset_check_evaluations()
    ] == [True]


@pytest.fixture(name="loaded")
def _loaded(
    tmp_path: pathlib.Path,
) -> tuple[dagster.ExecuteInProcessResult, mock.Mock, mock.Mock]:
    """The whole chain for two files, with S3 and Snowflake stubbed.

    One file resends an earlier load's under another case, and another
    earlier file is merely absent from this listing.
    """
    resources, _ = _stubbed()
    with mock.patch(_CLIENT) as client_class:
        client_class.return_value.execute_domain_script.side_effect = (
            _snowflake(1, 2)
        )
        result = _materialize(
            _listing(_found(tmp_path), frozenset({_OLD[0].casefold()})),
            tmp_path,
            resources,
            previously_loaded={
                _NAMES[0].casefold(): (_NAMES[0].upper(), 9, 1),
                _OLD[0].casefold(): _OLD,
            },
        )
    return result, resources["s3_resource"], client_class.return_value


def test_each_file_is_uploaded_to_its_own_object(
    loaded: tuple[dagster.ExecuteInProcessResult, mock.Mock, mock.Mock],
) -> None:
    """One object per file, under a directory named for the file."""
    _, s3_resource, _ = loaded
    upload_file = s3_resource.get_client.return_value.upload_file
    keys = [call.args[2] for call in upload_file.call_args_list]

    data_set_path = assets.data_set_def(_CONFIG).path
    assert keys == [
        str(data_set_path / "2026/06/12" / name / "delivery.csv.gz")
        for name in _NAMES
    ]


def test_only_the_files_being_loaded_are_replaced(
    loaded: tuple[dagster.ExecuteInProcessResult, mock.Mock, mock.Mock],
) -> None:
    """A file missing from the listing keeps its rows, and a resend
    replaces the rows it loaded under its earlier name."""
    result, _, client = loaded

    client.create_table_declare_schema.assert_called_once_with()
    client.copy_file_into_table.assert_not_called()
    script, fields = client.execute_domain_script.call_args.args
    assert script == "replace_metro_files"
    assert fields["object_list"] == (
        "'2026/06/12/RETAIL- 06-12-2026 B#5.csv/delivery.csv.gz', "
        "'2026/06/12/RETAIL- 06-12-2026 O''B\\\\#6.csv/delivery.csv.gz'"
    )
    assert fields["file_names"] == (
        "'RETAIL- 06-12-2026 B#5.CSV', 'RETAIL- 06-12-2026 B#5.csv', "
        "'RETAIL- 06-12-2026 O''B\\\\#6.csv'"
    )
    assert fields["positions"] == ", ".join(
        f"${position}" for position in range(1, len(_CONFIG.columns) + 1)
    )
    materialization = result.asset_materializations_for_node(
        f"{_CONFIG.identifier}_snowflake_table"
    )[0]
    loaded_files = materialization.metadata[metro_constants.LOADED_FILES].value
    assert isinstance(loaded_files, dict)
    assert set(loaded_files) == {
        name.casefold() for name in (*_NAMES, _OLD[0])
    }


def test_a_replace_logs_and_records_its_source_table_and_rows(
    loaded: tuple[dagster.ExecuteInProcessResult, mock.Mock, mock.Mock],
) -> None:
    """Tests the files, their objects, the resolved table and the rows
    Snowflake reports reach the metadata, as the shared load records them."""
    result, _, _ = loaded
    metadata = result.asset_materializations_for_node(
        f"{_CONFIG.identifier}_snowflake_table"
    )[0].metadata
    data_set_path = assets.data_set_def(_CONFIG).path

    assert metadata["source_files"].value == list(_NAMES)
    assert metadata["s3_objects"].value == [
        f"s3://{constants.BUCKET}/{data_set_path}/2026/06/12/{name}"
        "/delivery.csv.gz"
        for name in _NAMES
    ]
    assert metadata["table"].value == (
        f"TEST_DATABASE.THIRD_PARTY_LOGISTICS.{_CONFIG.identifier.upper()}"
    )
    assert str(metadata["scope"].value).startswith("_file_name IN (")
    assert (
        metadata["rows_deleted"].value,
        metadata["rows_loaded"].value,
        metadata["net_rows"].value,
    ) == (1, 2, 1)


@pytest.mark.parametrize(
    ("rows_deleted", "rows_loaded", "warning"),
    [(0, 0, "the partition is now empty"), (5, 2, "the partition shrank")],
)
def test_a_replace_warns_when_it_leaves_fewer_rows(
    tmp_path: pathlib.Path, rows_deleted: int, rows_loaded: int, warning: str
) -> None:
    """Tests Metro warns as the shared load does, through its logger."""
    table_load = _table_load(tmp_path, _snowflake(rows_deleted, rows_loaded))
    with mock.patch.object(assets.loads, "loaded_files", return_value={}):
        assets.replace(_CONFIG, assets.data_set_def(_CONFIG), table_load)

    warnings = [
        str(call.args[0])
        for call in table_load.context.log.warning.call_args_list
    ]
    assert any(
        f"deleted {rows_deleted}, loaded {rows_loaded}" in message
        and warning in message
        for message in warnings
    ), warnings


def test_a_loaded_file_gone_from_the_site_fails_a_check(
    tmp_path: pathlib.Path,
) -> None:
    """Its rows are kept, as the deprecated table keeps them, but loudly."""
    resources, _ = _stubbed()
    with mock.patch(_CLIENT) as client_class:
        result = _materialize(
            _listing([]),
            tmp_path,
            resources,
            previously_loaded={_OLD[0].casefold(): _OLD},
        )

    client_class.return_value.execute_domain_script.assert_not_called()
    checks = {
        check.check_name: check
        for check in result.get_asset_check_evaluations()
    }
    orphan_check = checks[assets.LOADED_FILES_ARE_DELIVERED_CHECK]
    assert not orphan_check.passed
    assert orphan_check.metadata["orphaned"].value == [_OLD[0]]


@pytest.mark.parametrize(
    "error",
    [
        snowflake.connector.errors.ProgrammingError("not found"),
        dagster.DagsterExecutionInterruptedError(),
    ],
)
def test_a_failed_replace_is_rolled_back(
    tmp_path: pathlib.Path, error: BaseException
) -> None:
    """The delete must not stand without its copy, however the run ends."""
    table_load = _table_load(tmp_path, _snowflake(0, 0, error))
    with mock.patch.object(
        assets.loads, "loaded_files", return_value={}
    ), pytest.raises(type(error)):
        assets.replace(_CONFIG, assets.data_set_def(_CONFIG), table_load)

    table_load.connection.rollback.assert_called_once_with()
