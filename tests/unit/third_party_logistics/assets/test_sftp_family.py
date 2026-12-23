"""In this module are tests for the loading the SFTP families share."""

import dataclasses
import datetime
import gzip
import pathlib
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.common import constants, division
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_family
from tests.unit.third_party_logistics import _replacing

_IDENTIFIER: Final = "shared_report"
_PARTITIONS: Final = dagster.DailyPartitionsDefinition(start_date="2026-06-01")
_DATA_SET: Final = division.PartitionedDataSetDef(
    _constants.THIRD_PARTY_LOGISTICS, _IDENTIFIER
)
_CLIENT: Final = (
    "sharkninja.third_party_logistics.assets._sftp_family.sn_snowflake.Client"
)


def _materialize(
    tail: list[dagster.AssetsDefinition],
    downloaded: object,
    gzipped: object,
) -> tuple[dagster.ExecuteInProcessResult, mock.Mock, mock.Mock]:
    """The tail after stub `_local` and `_gzipped` assets, systems stubbed."""

    @dagster.asset(name=f"{_IDENTIFIER}_local", partitions_def=_PARTITIONS)
    def local() -> object:
        return downloaded

    @dagster.asset(
        name=f"{_IDENTIFIER}_gzipped",
        partitions_def=_PARTITIONS,
        deps=[local],
    )
    def gzipped_asset() -> object:
        return gzipped

    s3_resource = mock.Mock()
    with mock.patch(_CLIENT) as client_class:
        result = dagster.materialize(
            [local, gzipped_asset, *tail],
            partition_key="2026-06-12",
            resources={
                "s3_resource": dagster.ResourceDefinition.hardcoded_resource(
                    s3_resource
                ),
                "snowflake": dagster.ResourceDefinition.hardcoded_resource(
                    mock.MagicMock()
                ),
            },
        )
    return result, s3_resource, client_class.return_value


def test_the_default_loads_one_file_with_the_standard_copy(
    tmp_path: pathlib.Path,
) -> None:
    """Every family built before the generalization loads as it did."""
    download_dir = tmp_path / "run"
    download_dir.mkdir()
    tail = _sftp_family.build_downstream_assets(
        _IDENTIFIER, _PARTITIONS, _DATA_SET, lambda _context: download_dir
    )

    result, s3_resource, client = _materialize(
        tail, pathlib.Path("O'Brien.csv"), tmp_path / "gzipped.csv.gz"
    )

    upload = s3_resource.get_client.return_value.upload_file.call_args.args
    assert upload[0] == str(tmp_path / "gzipped.csv.gz")
    assert upload[2] == str(_DATA_SET.path / "2026/06/12.csv.gz")
    name, partition_def = client.copy_file_into_table.call_args.args
    assert name == "O''Brien.csv"
    assert partition_def.path_relative_to_data_set == pathlib.Path(
        "2026/06/12.csv.gz"
    )
    assert client.copy_file_into_table.call_args.kwargs == {
        "local_file_path": tmp_path / "gzipped.csv.gz"
    }
    assert not download_dir.exists()
    assert result.success


def test_a_family_can_upload_several_files_and_load_its_own_way(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the uploads, the load, its checks and its metadata."""
    objects = [
        division.DailyPartitionDef(data_set_def=_DATA_SET, date=date)
        for date in (
            datetime.date(2026, 6, 11),
            datetime.date(2026, 6, 12),
        )
    ]
    seen = []

    def load(table_load: _sftp_family.TableLoad) -> dagster.MaterializeResult:
        seen.append(table_load)
        return dagster.MaterializeResult(
            metadata={"files": 2},
            check_results=[
                dagster.AssetCheckResult(check_name="loaded", passed=True)
            ],
        )

    tail = _sftp_family.build_loading_assets(
        _IDENTIFIER,
        _PARTITIONS,
        _DATA_SET,
        lambda _context: tmp_path / "run",
        _sftp_family.Loading(
            uploads=lambda _context, gzipped: list(zip(objects, gzipped)),
            load=load,
            check_specs=[
                dagster.AssetCheckSpec(
                    name="loaded", asset=f"{_IDENTIFIER}_snowflake_table"
                )
            ],
        ),
    )

    result, s3_resource, client = _materialize(
        tail, "listing", [tmp_path / "a.gz", tmp_path / "b.gz"]
    )

    upload_file = s3_resource.get_client.return_value.upload_file
    assert [call.args[2] for call in upload_file.call_args_list] == [
        str(object_.path) for object_ in objects
    ]
    assert [(load.downloaded, load.client) for load in seen] == [
        ("listing", client)
    ]
    client.copy_file_into_table.assert_not_called()
    materialization = result.asset_materializations_for_node(
        f"{_IDENTIFIER}_snowflake_table"
    )[0]
    assert materialization.metadata["files"].value == 2
    assert [
        check.passed for check in result.get_asset_check_evaluations()
    ] == [True]


def test_a_literal_cannot_be_ended_by_a_delivered_name() -> None:
    """Snowflake reads a backslash as an escape inside a literal."""
    assert _sftp_family.sql_literals(["a\\'b", "c"]) == "'a\\\\''b', 'c'"


def test_an_object_uri_names_the_bucket_it_is_given() -> None:
    """A family that uploads to its own bucket gets that bucket's URI."""
    object_def = mock.Mock(path="data_set/2026/06/12.csv.gz")
    assert (
        _sftp_family.s3_uri(object_def, "other-bucket")
        == "s3://other-bucket/data_set/2026/06/12.csv.gz"
    )


_DONE: Final = ("Statement executed successfully.",)
_S3_OBJECT: Final = (
    f"s3://{constants.BUCKET}/{_DATA_SET.path}/2026/06/12.csv.gz"
)


def _replace_once(
    tmp_path: pathlib.Path, rows_deleted: int, rows_loaded: int
) -> tuple[dict[str, list[dict[str, str]]], dict[str, object], mock.Mock]:
    """One replacing load, with Snowflake answering as it would: each
    script's rendered fields, its metadata and its logger."""
    gzipped = tmp_path / "gzipped.csv.gz"
    with gzip.open(gzipped, "wt") as csv_file:
        csv_file.write("QTY ,sku,undeclared\n")
    _, table = _sftp_family.build_downstream_assets(
        _IDENTIFIER,
        _PARTITIONS,
        _DATA_SET,
        lambda _context: tmp_path / "run",
        _sftp_family.OneFileLoad(
            replacement=_sftp_family.Replacement(
                columns=("sku", "qty", "absent"),
                file_name_column="file_name",
                scope=lambda context, names: [
                    _sftp_family.name_starts_with_sql(
                        "file_name", f"report_{context.partition_key}"
                    ),
                    _sftp_family.name_in_sql("file_name", names),
                ],
                delivered_name=str.upper,
            ),
        ),
    )
    responses = {
        _sftp_family.CURRENT_SCHEMA_SCRIPT: [("TEST_DATABASE", "3PL")],
        _sftp_family.DELETE_SCRIPT: [_DONE, (rows_deleted,)],
        _sftp_family.COPY_SCRIPT: [
            ("12.csv.gz", "LOADED", rows_loaded, rows_loaded, 1, 0)
        ],
        _sftp_family.COMMIT_SCRIPT: [_DONE],
    }
    with dagster.build_asset_context(
        partition_key="2026-06-12"
    ) as context, mock.patch(_CLIENT) as client_class, mock.patch.object(
        type(context), "log", new_callable=mock.PropertyMock
    ) as log:
        client_class.return_value.execute_domain_script.side_effect = (
            lambda script, _fields=None: responses[script]
        )
        result = table(
            context,
            mock.Mock(),
            mock.MagicMock(),
            pathlib.Path("o'brien.csv"),
            gzipped,
        )
    client = client_class.return_value
    client.create_table_declare_schema.assert_called_once_with()
    client.copy_file_into_table.assert_not_called()
    fields = [
        call.args for call in client.execute_domain_script.call_args_list
    ]
    assert [script for script, *_ in fields] == [
        _sftp_family.CURRENT_SCHEMA_SCRIPT,
        _sftp_family.DELETE_SCRIPT,
        _sftp_family.COPY_SCRIPT,
        _sftp_family.COMMIT_SCRIPT,
    ]
    assert isinstance(result, dagster.MaterializeResult)
    return (
        {script: rendered for script, *rendered in fields},
        dict(result.metadata or {}),
        log.return_value,
    )


def _messages(log: mock.Mock, level: str) -> str:
    """Everything logged at one level, one message a line."""
    return "\n".join(
        str(call.args[0]) for call in getattr(log, level).call_args_list
    )


def test_a_replacement_maps_the_header_by_name_and_replaces_its_scope(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the delete, copy and commit are rendered in one transaction."""
    scripts, _, _ = _replace_once(tmp_path, 0, 3)

    assert scripts[_sftp_family.DELETE_SCRIPT] == [
        {
            "table_name": _IDENTIFIER,
            "scope": (
                "STARTSWITH(file_name, 'report_2026-06-12') "
                "AND file_name IN ('O''BRIEN.CSV')"
            ),
        }
    ]
    assert scripts[_sftp_family.COPY_SCRIPT] == [
        {
            "table_name": _IDENTIFIER,
            "stage_name": _IDENTIFIER,
            "columns": "sku, qty, absent, _loaded_at, file_name",
            "expressions": (
                "$2, $1, NULL, metadata$start_scan_time, 'O''BRIEN.CSV'"
            ),
            "object_name": "'2026/06/12.csv.gz'",
        }
    ]
    assert scripts[_sftp_family.COMMIT_SCRIPT] == [{}]


def test_a_replacement_logs_and_records_its_source_table_and_rows(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the file, the S3 object, the partition, the resolved table and
    the rows Snowflake reports reach both the log and the metadata."""
    scripts, metadata, log = _replace_once(tmp_path, 2, 3)
    scope = scripts[_sftp_family.DELETE_SCRIPT][0]["scope"]
    table = f"TEST_DATABASE.3PL.{_IDENTIFIER.upper()}"

    assert metadata == {
        "source_files": dagster.MetadataValue.json(["O'BRIEN.CSV"]),
        "s3_objects": dagster.MetadataValue.json([_S3_OBJECT]),
        "table": table,
        "partition_key": "2026-06-12",
        "scope": scope,
        "rows_deleted": 2,
        "rows_loaded": 3,
        "net_rows": 1,
    }
    info = _messages(log, "info")
    for value in (table, "O'BRIEN.CSV", _S3_OBJECT, "2026-06-12"):
        assert value in info
    assert "deleted 2, loaded 3, net +1" in info
    assert scope in _messages(log, "debug")
    log.warning.assert_not_called()


@pytest.mark.parametrize(
    ("rows_deleted", "rows_loaded", "warning"),
    [
        (4, 0, "deleted 4, loaded 0, net -4; the partition is now empty"),
        (4, 1, "deleted 4, loaded 1, net -3; the partition shrank"),
    ],
)
def test_a_replacement_warns_when_it_leaves_fewer_rows(
    tmp_path: pathlib.Path, rows_deleted: int, rows_loaded: int, warning: str
) -> None:
    """Tests an empty delivery and a shrinking one are warned about."""
    _, _, log = _replace_once(tmp_path, rows_deleted, rows_loaded)

    assert warning in _messages(log, "warning")


def test_the_rows_changed_come_from_each_statements_result() -> None:
    """Tests the counts are read from the `DELETE` and every `COPY` row,
    tuples or dicts, and a `COPY` that read no file counts none."""
    assert _sftp_family.rows_changed(
        [_DONE, (5,), ("a", "LOADED", 3, 3), ("b", "LOADED", 2, 2), _DONE]
    ) == (5, 5)
    assert _sftp_family.rows_changed(
        [_DONE, (5,), ("Copy executed with 0 files processed.",), _DONE]
    ) == (5, 0)
    assert _sftp_family.rows_changed(
        [
            {"status": "ok"},
            {"number of rows deleted": 2},
            {"file": "a", "status": "LOADED", "parsed": 1, "loaded": 1},
            {"status": "ok"},
        ]
    ) == (2, 1)
    assert _sftp_family.rows_deleted([_DONE, (7,)]) == 7
    assert (
        _sftp_family.rows_loaded(
            [("a", "LOADED", 3, 3, 1, 0), ("b", "LOADED", 2, 2, 1, 0)]
        )
        == 5
    )


def test_several_files_replace_their_names_in_one_transaction(
    tmp_path: pathlib.Path,
) -> None:
    """Tests a date's files each load under their own name, replacing the
    rows those names held and nothing else."""
    files = []
    for day, name, values in ((12, "a.csv", ["1", "2"]), (13, "b.csv", ["3"])):
        gzipped = tmp_path / f"{name}.gz"
        with gzip.open(gzipped, "wt") as csv_file:
            csv_file.write("sku\n" + "".join(f"{v}\n" for v in values))
        files.append(
            _sftp_family.ReplacingFile(
                division.DailyPartitionDef(
                    data_set_def=_DATA_SET, date=datetime.date(2026, 6, day)
                ),
                name,
                gzipped,
            )
        )
    table = _replacing.Table(
        [
            {"_file_name": name, "sku": "old"}
            for name in ("a.csv", "b.csv", "c.csv")
        ],
        objects={
            f"x/{file.object_def.path_relative_to_data_set}": file.gzipped
            for file in files
        },
    )
    replacement = _sftp_family.Replacement(
        columns=("sku",),
        file_name_column="_file_name",
        scope=lambda _context, names: [
            _sftp_family.name_in_sql("_file_name", names)
        ],
    )
    table_load = mock.Mock()
    table_load.context.partition_key = "2026-06-12"
    table_load.client.execute_domain_script.side_effect = table.execute

    result = _sftp_family.replace_files(
        table_load, _DATA_SET, replacement, files
    )

    metadata = result.metadata or {}
    assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 3)
    assert sorted((row["_file_name"], row["sku"]) for row in table.rows) == [
        ("a.csv", "1"),
        ("a.csv", "2"),
        ("b.csv", "3"),
        ("c.csv", "old"),
    ]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            _sftp_family.name_starts_with_sql("_file_name", "O'B\\x_2026"),
            "STARTSWITH(_file_name, 'O''B\\\\x_2026')",
        ),
        (
            _sftp_family.name_in_sql("_file_name", ["O'B.csv", "c.csv"]),
            "_file_name IN ('O''B.csv', 'c.csv')",
        ),
    ],
)
def test_a_scope_condition_is_sargable_and_escaped(
    sql: str, expected: str
) -> None:
    """Tests a name reaches Snowflake as a literal it cannot end, in a
    condition Snowflake can prune on."""
    assert sql == expected


_BY_DATE: Final = _sftp_family.Replacement(
    columns=("sku",),
    file_name_column="_file_name",
    scope=lambda context, _names: [
        _sftp_family.name_starts_with_sql(
            "_file_name", f"report_{context.partition_key.replace('-', '')}"
        )
    ],
)
_BY_FILE_NAME: Final = dataclasses.replace(
    _BY_DATE,
    scope=lambda _context, names: [
        _sftp_family.name_in_sql("_file_name", names)
    ],
)


@pytest.mark.parametrize("check", _replacing.CHECKS)
@pytest.mark.parametrize(
    "replacement", [_BY_DATE, _BY_FILE_NAME], ids=["by_date", "by_file_name"]
)
def test_a_replacement_replaces_only_its_scope(
    replacement: _sftp_family.Replacement,
    check: _replacing.Check,
    tmp_path: pathlib.Path,
) -> None:
    """Tests the shared load against each replacement check, scoped by the
    name's date or by the name itself."""
    check(
        _replacing.Report(
            assets=_sftp_family.build_downstream_assets(
                _IDENTIFIER,
                _PARTITIONS,
                _DATA_SET,
                lambda _context: tmp_path / "run",
                _sftp_family.OneFileLoad(replacement=replacement),
            ),
            partition_key="2026-06-12",
            file_name_column="_file_name",
            column="sku",
            delivered="report_20260612.csv",
            stored="report_20260612.csv",
            outside=[
                "report_20260611.csv",
                "report_20260613.csv",
                "report.csv",
            ],
        ),
        tmp_path,
    )
