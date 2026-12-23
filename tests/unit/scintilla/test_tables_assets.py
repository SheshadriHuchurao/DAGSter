"""Unit tests for sharkninja.scintilla.assets.tables, with mocked services."""

# Unit tests may access protected members (AGENTS.md).
# pylint: disable=protected-access

import pathlib
import uuid
from typing import Callable, NamedTuple, Optional
from unittest import mock

import pytest

import dagster
from sharkninja.scintilla import (
    _api,
    _constants,
    _parquet,
    _schema,
    _snowflake,
)
from sharkninja.scintilla.assets import tables
from tests.unit import conftest

_TABLE = _constants.SharedTable("table", "SALES")
_DAILY = _constants.SharedTable("table", "SALES", replace_by="bus_dt")
_RECENT = _constants.SharedTable(
    "table", "SALES", replace_by="bus_dt", recent_values=2
)
_CA_TABLE = _constants.SharedTable("table", "SALES", feed=_constants.CA_FEED)
_MX_TABLE = _constants.SharedTable("table", "SALES", feed=_constants.MX_FEED)
_COLUMNS = (_schema.Column("bus_dt", "date"),)
_RUN_PATH = "run-abc-000000000000"


def _file(file_id: str, bus_dt: Optional[str] = None) -> _api.SharedFile:
    """A shared file of 3 bytes, for one business date."""
    values: dict[str, Optional[str]] = {}
    if bus_dt is not None:
        values["bus_dt"] = bus_dt
    return _api.SharedFile(file_id, f"https://signed/{file_id}", 3, values)


_DATED = (
    _file("old", "2023-10-08"),
    _file("mid", "2026-08-31"),
    _file("new", "2026-10-12"),
)
_ALL_DATES = ("2023-10-08", "2026-08-31", "2026-10-12")


class _History(NamedTuple):
    """What Snowflake and Walmart report about earlier loads."""

    last_version: Optional[int] = None
    full_reload: bool = False
    changed: frozenset[str] = frozenset()
    # The share the profile opens. Empty means the table's own country.
    share: str = ""


class TestBuildAssets:
    """The two assets one shared table gets."""

    def test_names_dependency_group_and_check(self) -> None:
        """The S3 asset runs first. The Snowflake asset reads its files."""
        files_s3, snowflake_table = tables.build_assets(_TABLE)
        assert files_s3.key.to_user_string() == "scintilla_sales_files_s3"
        assert (
            snowflake_table.key.to_user_string() == "scintilla_sales_snowflake"
        )
        assert files_s3.key in snowflake_table.dependency_keys
        for asset in (files_s3, snowflake_table):
            assert asset.group_names_by_key[asset.key] == _constants.GROUP_NAME
        for asset in (files_s3, snowflake_table):
            assert asset.tags_by_key[asset.key]["feed"] == "us"
        assert {spec.name for spec in snowflake_table.check_specs} == {
            "columns_match_walmart"
        }
        assert len(tables.ASSETS) == 2 * len(_constants.ALL_SHARED_TABLES)
        assert tables.LoadConfig().full_reload is False

    @pytest.mark.parametrize(
        "path",
        [
            pathlib.PurePosixPath("dev/someone"),
            pathlib.PureWindowsPath("dev\\someone"),
        ],
    )
    def test_env_scoped_prefix(self, path: pathlib.PurePath) -> None:
        """The environment comes first, with S3 slashes on any OS."""
        with mock.patch.object(tables.env_id, "path", path):
            prefix = tables.env_scoped_prefix(_TABLE)
        assert prefix == "dev/someone/scintilla/sales"


class TestStageSnapshot:
    """Copying a full-replace table's files into S3."""

    def test_every_file_is_uploaded_under_the_run(self) -> None:
        """One upload per file, keyed by environment, table and run."""
        run = _Staging((_file("a/b"), _file("c")))
        run.client.query_table.assert_called_once_with(
            "us_share", "schema", "table"
        )
        assert run.keys == [
            f"stg/scintilla/sales/{_RUN_PATH}/00000_a_b.parquet",
            f"stg/scintilla/sales/{_RUN_PATH}/00001_c.parquet",
        ]
        assert run.staged == _snowflake.StagedLoad(_RUN_PATH, 7, file_count=2)
        assert run.metadata["source_table"] == "us_share.schema.table"
        assert run.metadata["rows_staged"] == 20
        assert run.metadata["change_rows_dropped"] == 2
        run.last_version.assert_not_called()

    def test_each_file_is_prepared_with_its_partition_values(self) -> None:
        """The prepared copy, not the raw download, goes to S3."""
        run = _Staging((_file("a", "2026-10-12"),))
        args = run.prepare.call_args.args
        assert args[2:] == ({"bus_dt": "2026-10-12"}, {"bus_dt": "date"})
        assert run.upload.call_args.args[2] == args[1]
        assert args[0] != args[1]
        assert not pathlib.Path(args[1]).exists()

    def test_empty_snapshot_stops_unless_the_table_may_be_empty(self) -> None:
        """An empty snapshot keeps old rows, unless the table may be empty."""
        for shared_table in (_TABLE, _DAILY):
            with pytest.raises(RuntimeError, match="keeps its rows"):
                _Staging((), shared_table)
        empty = _constants.SharedTable("table", "SALES", may_be_empty=True)
        run = _Staging((), empty)
        run.upload.assert_not_called()
        assert run.staged == _snowflake.StagedLoad(_RUN_PATH, 7)
        run.context.log.warning.assert_called_once()

    @pytest.mark.parametrize(
        ("shared_table", "profile", "prefix"),
        [
            (_CA_TABLE, "WALMART_CLOUD_FEEDS_PROFILE_CA", "scintilla_ca"),
            (_MX_TABLE, "WALMART_CLOUD_FEEDS_PROFILE_MX", "scintilla_mx"),
        ],
    )
    def test_country_table_uses_its_profile_and_s3_prefix(
        self, shared_table: _constants.SharedTable, profile: str, prefix: str
    ) -> None:
        """A country table reads its own profile. Its S3 keys use its prefix."""
        run = _Staging((_file("a"),), shared_table)
        run.load_profile.assert_called_once_with(profile)
        assert run.keys == [f"stg/{prefix}/sales/{_RUN_PATH}/00000_a.parquet"]

    @pytest.mark.parametrize(
        ("shared_table", "share"),
        [
            (_TABLE, "ca_share"),
            (_CA_TABLE, "us_share"),
            (_MX_TABLE, "ca_share"),
        ],
    )
    def test_wrong_country_share_stops_before_any_upload(
        self, shared_table: _constants.SharedTable, share: str
    ) -> None:
        """A profile for the other country never loads into this schema."""
        with pytest.raises(RuntimeError, match="Nothing was staged"):
            _Staging((_file("a"),), shared_table, _History(share=share))

    def test_missing_profile_fails_before_any_upload(self) -> None:
        """No credentials, no partial staging."""
        with mock.patch.object(
            tables._api,
            "load_profile",
            side_effect=ValueError(_constants.PROFILE_ENV_VAR),
        ), mock.patch.object(tables.utils, "upload_file_to_s3") as mock_upload:
            with pytest.raises(ValueError, match=_constants.PROFILE_ENV_VAR):
                tables.stage_snapshot(
                    dagster.build_asset_context(),
                    (mock.MagicMock(), mock.MagicMock()),
                    _TABLE,
                )
        mock_upload.assert_not_called()

    def test_many_files_all_arrive_with_correct_totals(self) -> None:
        """The run uploads each file once. The totals are correct."""
        run = _Staging(tuple(_file(f"f{i}") for i in range(25)))
        assert len(set(run.keys)) == 25
        assert run.metadata["rows_staged"] == 250
        assert run.metadata["total_bytes"] == 75

    def test_a_failed_file_stops_the_run_and_cleans_up(self) -> None:
        """The run raises the error. It deletes every local file."""
        seen: list[pathlib.Path] = []

        def download(shared_file: _api.SharedFile, path: pathlib.Path) -> int:
            seen.append(path)
            path.write_bytes(b"x")
            if shared_file.id == "f3":
                raise RuntimeError("download of file f3 failed with HTTP 403")
            return 1

        with pytest.raises(RuntimeError, match="f3"):
            _Staging(
                tuple(_file(f"f{i}") for i in range(10)), download=download
            )
        assert seen and not any(path.exists() for path in seen)


class TestIncrementalStaging:
    """Staging only the changed values of an incremental table."""

    @pytest.mark.parametrize(
        ("shared_table", "history", "values"),
        [
            # The first load has no version to compare with.
            (_DAILY, _History(None), _ALL_DATES),
            # Snowflake retains historical dates after they leave the share.
            (
                _DAILY,
                _History(5, changed=frozenset({"2026-10-12", "2023-10-01"})),
                ("2026-10-12",),
            ),
            # A date deleted inside the window loses its rows. No file loads.
            (
                _DAILY,
                _History(5, changed=frozenset({"2026-09-15", "2026-10-12"})),
                ("2026-09-15", "2026-10-12"),
            ),
            # No new version means no upload.
            (_DAILY, _History(7), ()),
            (_DAILY, _History(5, full_reload=True), _ALL_DATES),
            # Walmart rewrote every date. The run stages only the latest 2.
            (
                _RECENT,
                _History(5, changed=frozenset(_ALL_DATES)),
                _ALL_DATES[1:],
            ),
            (_RECENT, _History(5, full_reload=True), _ALL_DATES),
            (_RECENT, _History(None), _ALL_DATES),
        ],
    )
    def test_staged_values(
        self,
        shared_table: _constants.SharedTable,
        history: _History,
        values: tuple[str, ...],
    ) -> None:
        """The run uploads only the files for the selected values."""
        run = _Staging(_DATED, shared_table, history)
        assert run.staged.replace_values == values
        assert run.staged.replace_from == (
            history.last_version is None or history.full_reload
        )
        assert run.metadata["replace_values"] == len(values)
        assert len(run.keys) == len(set(values) & set(_ALL_DATES))
        if history.full_reload:
            run.last_version.assert_not_called()
        if history.last_version in (None, 7) or history.full_reload:
            run.client.changed_values.assert_not_called()
        else:
            run.client.changed_values.assert_called_once_with(
                ("us_share", "schema", "table"), (6, 7), "bus_dt"
            )

    def test_a_file_without_the_value_stops_the_load(self) -> None:
        """No DELETE can match a file with no date, so the load stops."""
        with pytest.raises(ValueError, match="file with no bus_dt value"):
            _Staging((_file("x"), _file("y", "2026-10-12")), _DAILY)

    def test_column_must_be_a_partition_column(self) -> None:
        """A column outside the file list cannot select files."""
        weekly = _constants.SharedTable("table", "SALES", replace_by="week")
        with pytest.raises(ValueError, match="'week' is not a partition"):
            _Staging(_DATED, weekly)


class TestLastLoadedVersion:
    """Reading the last loaded version from Snowflake."""

    @pytest.mark.parametrize(
        ("existing", "expected"), [({"BUS_DT"}, 12), (set(), None)]
    )
    def test_reads_without_changing_the_table(
        self, existing: set[str], expected: Optional[int]
    ) -> None:
        """No table means no version. Only the load step adds columns."""
        resource, connection, _ = conftest.build_mock_snowflake_resource()
        client = mock.MagicMock()
        client.table_columns.return_value = existing
        client.last_loaded_version.return_value = 12
        with mock.patch.object(
            tables._snowflake, "Client", return_value=client
        ) as mock_class:
            version = tables._last_loaded_version(
                mock.MagicMock(), resource, _DAILY
            )
        assert version == expected
        assert mock_class.call_args.args[1] is connection
        client.create_table.assert_not_called()


class TestLoadSnapshot:
    """Replacing Snowflake rows from the staged folder."""

    @staticmethod
    def _load(
        shared_table: _constants.SharedTable,
        staged: _snowflake.StagedLoad,
        rows: Optional[int] = 17,
        changes: _snowflake.SchemaChanges = _snowflake.SchemaChanges(),
    ) -> tuple[dagster.MaterializeResult, mock.MagicMock]:
        """One load over a mocked Snowflake client."""
        resource, connection, _ = conftest.build_mock_snowflake_resource()
        client = mock.MagicMock()
        client.create_table.return_value = changes
        client.replace.return_value = rows
        with mock.patch.object(
            tables._snowflake, "Client", return_value=client
        ) as mock_class, mock.patch.object(
            tables.env_id, "path", pathlib.PurePosixPath("prod")
        ), mock.patch.object(
            tables, "_lineage_run_ids", return_value={"EPHEMERAL", "parent"}
        ):
            result = tables.load_snapshot(
                dagster.build_asset_context(), resource, shared_table, staged
            )
        assert mock_class.call_args.args[1] is connection
        # A run with no changed values records its version here. A replace
        # records it in its own transaction.
        if client.replace.called:
            client.record_loaded_version.assert_not_called()
        else:
            client.record_loaded_version.assert_called_once_with(
                shared_table, staged.table_version
            )
        assert result.metadata is not None
        return result, client

    def test_staged_files_of_another_run_stop_the_load(self) -> None:
        """The load does not use files that another run staged."""
        with pytest.raises(RuntimeError, match="come from another run"):
            self._load(
                _TABLE, _snowflake.StagedLoad("other-run-1", 7, _COLUMNS)
            )

    def test_a_re_execution_loads_its_parent_run_files(self) -> None:
        """Files that the parent run staged load in its re-execution."""
        _, client = self._load(
            _TABLE, _snowflake.StagedLoad("parent-1", 7, _COLUMNS)
        )
        client.replace.assert_called_once()

    def test_lineage_follows_every_parent(self) -> None:
        """The lineage holds this run and each run up to the first one."""
        runs = {
            "b": mock.MagicMock(run_id="b", parent_run_id="a"),
            "a": mock.MagicMock(run_id="a", parent_run_id=None),
        }
        context = mock.MagicMock()
        context.run = mock.MagicMock(run_id="c", parent_run_id="b")
        context.instance.get_run_by_id.side_effect = runs.get
        assert tables._lineage_run_ids(context) == {"a", "b", "c"}

    @pytest.mark.parametrize(
        ("shared_table", "values"),
        [(_TABLE, ()), (_DAILY, ("2026-10-12",))],
    )
    def test_creates_stages_and_replaces(
        self, shared_table: _constants.SharedTable, values: tuple[str, ...]
    ) -> None:
        """Table with Walmart's columns, stage, then the replacement."""
        staged = _snowflake.StagedLoad("EPHEMERAL-1", 7, _COLUMNS, values)
        result, client = self._load(shared_table, staged)
        client.create_table.assert_called_once_with(shared_table, _COLUMNS)
        client.create_stage_from_env_vars.assert_called_once_with(
            "prod/scintilla/sales", "SCINTILLA.SALES_STAGE"
        )
        client.replace.assert_called_once_with(shared_table, staged)
        assert result.metadata is not None
        assert result.metadata["rows_loaded"] == 17
        assert result.metadata["replace_values"] == len(values)
        assert list(result.check_results or [])[0].passed

    def test_incremental_without_changes_loads_nothing(self) -> None:
        """Columns are still checked, but no rows move."""
        result, client = self._load(
            _DAILY, _snowflake.StagedLoad("EPHEMERAL-1", 7, _COLUMNS)
        )
        client.create_table.assert_called_once()
        client.create_stage_from_env_vars.assert_not_called()
        client.replace.assert_not_called()
        assert result.metadata is not None
        assert result.metadata["rows_loaded"] == 0

    def test_column_changes_warn_and_unknown_rows_are_minus_one(self) -> None:
        """The check names added and lost columns. Metadata stays numeric."""
        result, _ = self._load(
            _TABLE,
            _snowflake.StagedLoad("EPHEMERAL-1", 7, _COLUMNS),
            rows=None,
            changes=_snowflake.SchemaChanges(("promo_flag",), ("old_col",)),
        )
        (check,) = list(result.check_results or [])
        assert not check.passed
        assert check.severity == dagster.AssetCheckSeverity.WARN
        assert check.metadata["added_columns"].value == "promo_flag"
        assert check.metadata["vanished_columns"].value == "old_col"
        assert result.metadata is not None
        assert result.metadata["rows_loaded"] == -1


class _Staging:
    """One staging run over mocked Walmart, Snowflake and S3."""

    def __init__(
        self,
        files: tuple[_api.SharedFile, ...],
        shared_table: _constants.SharedTable = _TABLE,
        history: _History = _History(),
        download: Optional[Callable[..., int]] = None,
    ) -> None:
        # build_asset_context refuses add_output_metadata outside a real run.
        self.context = mock.MagicMock()
        self.context.run_id = "run-abc"
        self.client = mock.MagicMock()
        share = history.share or f"{shared_table.feed.share_prefix}share"
        self.client.locate.return_value = (share, "schema")
        self.client.changed_values.return_value = set(history.changed)
        self.client.query_table.return_value = _api.TableSnapshot(
            version=7, files=files, partition_types={"bus_dt": "date"}
        )
        self.client.download.side_effect = download or (
            lambda shared_file, path: (
                path.write_bytes(b"x" * shared_file.size) or shared_file.size
            )
        )
        with mock.patch.object(
            tables._api, "load_profile"
        ) as self.load_profile, mock.patch.object(
            tables._api, "Client", return_value=self.client
        ), mock.patch.object(
            tables._parquet, "prepare", side_effect=self._prepare
        ) as self.prepare, mock.patch.object(
            tables.utils, "upload_file_to_s3"
        ) as self.upload, mock.patch.object(
            tables, "_last_loaded_version", return_value=history.last_version
        ) as self.last_version, mock.patch.object(
            tables.env_id, "path", pathlib.PurePosixPath("stg")
        ), mock.patch.object(
            tables.uuid, "uuid4", return_value=uuid.UUID(int=0)
        ):
            self.staged = tables.stage_snapshot(
                self.context,
                (mock.MagicMock(), mock.MagicMock()),
                shared_table,
                history.full_reload,
            )

    @property
    def keys(self) -> list[str]:
        """The S3 keys uploaded, sorted, as parallel staging has no order."""
        return sorted(
            str(call.args[1].path) for call in self.upload.call_args_list
        )

    @property
    def metadata(self) -> dict[str, object]:
        """The output metadata the asset recorded."""
        return dict(self.context.add_output_metadata.call_args.args[0])

    @staticmethod
    def _prepare(
        source: pathlib.Path, destination: pathlib.Path, *_: object
    ) -> _parquet.PreparedFile:
        destination.write_bytes(source.read_bytes())
        return _parquet.PreparedFile(rows=10, change_rows_dropped=1)
