"""Unit tests for the Circana S3 asset pipeline."""

from unittest import mock

import pytest

import dagster as dg
from sharkninja.circana_s3 import _constants, _snowflake
from sharkninja.circana_s3.assets import pipeline
from sharkninja.common import s3
from sharkninja.common import snowflake as sf
from tests.unit import conftest

_BRAND_KEY = "us/Coffee_Brand Level_20260701.csv"
_SAMPLE_CSV = (
    "\ufeffTime Periods,Brand,Dollars,Unnamed: 3\n"
    "Week Ending 01-04-25,SHARK,100.5,\n"
    ",,,\n"
    "Week Ending 01-11-25,NINJA,200,\n"
).encode("utf-8")


def _client_mock(
    loaded_etags: dict[str, str] | None = None,
    exists: bool = True,
    columns: list[str] | None = None,
) -> mock.MagicMock:
    """A Client double with the history, existence and column answers set."""
    circana_client = mock.create_autospec(_snowflake.Client, instance=True)
    circana_client.get_loaded_etags.return_value = loaded_etags or {}
    circana_client.table_exists.return_value = exists
    circana_client.get_column_names.return_value = columns or []
    return circana_client


def _run_ingest(
    circana_client: mock.MagicMock, files: list[dict[str, str]]
) -> dg.MaterializeResult:
    """``_ingest_files`` with Snowflake, S3 and the database env var mocked."""
    circana_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
    with (
        mock.patch.object(_snowflake, "Client", return_value=circana_client),
        mock.patch.object(s3, "download_s3_bytes", return_value=_SAMPLE_CSV),
        mock.patch.object(sf, "write_pandas_to_temp_table", return_value=2),
        mock.patch("dagster.EnvVar.get_value", return_value="test_db"),
    ):
        return pipeline._ingest_files(  # pylint: disable=protected-access
            dg.build_asset_context(),
            circana_sf,
            mock.MagicMock(),
            files,
            _constants.BRAND_TABLE,
        )


def _metadata(result: dg.MaterializeResult, name: str) -> object:
    """A metadata value from a materialization."""
    assert result.metadata is not None
    value = result.metadata[name]
    assert isinstance(value, dg.MetadataValue)
    return value.value


class TestIngestFiles:
    """Tests for the ETag-driven load loop."""

    def test_new_file_creates_table_and_loads(self) -> None:
        """A first load creates the table from staging, then loads the file."""
        circana_client = _client_mock(exists=False)
        circana_result = _run_ingest(
            circana_client, [{"key": _BRAND_KEY, "etag": '"e1"'}]
        )

        circana_client.create_and_set_schema.assert_called_once()
        circana_client.create_history_table.assert_called_once()
        circana_client.create_table_from_staging.assert_called_once_with(
            "CIRCANA_BRAND", "_STG_CIRCANA_BRAND"
        )
        circana_client.add_varchar_column.assert_not_called()
        table, staging, columns, file_info = (
            circana_client.load_file.call_args[0]
        )
        assert (table, staging) == ("CIRCANA_BRAND", "_STG_CIRCANA_BRAND")
        assert columns == [
            "TIME_PERIODS",
            "BRAND",
            "DOLLARS",
            "_RAW_FILENAME",
            "_FILE_SOURCE",
        ]
        assert file_info == {
            "key": _BRAND_KEY,
            "etag": '"e1"',
            "file_source": "Coffee_Brand Level_20260701.csv",
        }
        assert _metadata(circana_result, "row_count") == 2
        assert _metadata(circana_result, "file_count") == 1
        assert _metadata(circana_result, "snowflake_table") == (
            "TEST_DB.CIRCANA.CIRCANA_BRAND"
        )

    def test_unchanged_files_are_skipped(self) -> None:
        """Files whose ETag matches the history are not downloaded again."""
        circana_client = _client_mock(loaded_etags={_BRAND_KEY: '"e1"'})
        circana_result = _run_ingest(
            circana_client, [{"key": _BRAND_KEY, "etag": '"e1"'}]
        )
        circana_client.load_file.assert_not_called()
        assert _metadata(circana_result, "skipped_count") == 1
        assert _metadata(circana_result, "row_count") == 0

    def test_changed_and_new_deliveries_both_load(self) -> None:
        """A changed ETag reloads, and a new delivery loads alongside it."""
        circana_client = _client_mock(
            loaded_etags={_BRAND_KEY: '"old"'},
            columns=["TIME_PERIODS", "BRAND", "DOLLARS"],
        )
        circana_files = [
            {"key": _BRAND_KEY, "etag": '"new"'},
            {"key": "us/Coffee_Brand Level_20260801.csv", "etag": '"e2"'},
        ]
        circana_result = _run_ingest(circana_client, circana_files)
        assert circana_client.load_file.call_count == 2
        assert _metadata(circana_result, "file_count") == 2

    def test_existing_table_gains_missing_columns(self) -> None:
        """Columns in the file but not the table are added as VARCHAR."""
        circana_client = _client_mock(columns=["time_periods", "BRAND"])
        _run_ingest(circana_client, [{"key": _BRAND_KEY, "etag": '"e1"'}])
        circana_client.create_table_from_staging.assert_not_called()
        added = [
            c[0][1] for c in circana_client.add_varchar_column.call_args_list
        ]
        assert added == ["DOLLARS", "_RAW_FILENAME", "_FILE_SOURCE"]

    def test_raises_when_no_files(self) -> None:
        """An empty listing is an error, not a silent no-op."""
        with pytest.raises(RuntimeError, match="No matching files"):
            _run_ingest(_client_mock(), [])

    def test_raises_without_database(self) -> None:
        """A missing SNOWFLAKE_DATABASE fails before connecting."""
        with (
            mock.patch("dagster.EnvVar.get_value", return_value=None),
            pytest.raises(RuntimeError, match="SNOWFLAKE_DATABASE"),
        ):
            pipeline._get_database()  # pylint: disable=protected-access


class TestParseCsv:
    """Tests for CSV parsing and cleanup."""

    def test_cleans_and_adds_metadata(self) -> None:
        """BOM, unnamed columns and blank rows are dropped; file columns added."""
        circana_df = pipeline._parse_csv(  # pylint: disable=protected-access
            _SAMPLE_CSV, _BRAND_KEY
        )
        assert len(circana_df) == 2
        assert "UNNAMED_3" not in circana_df.columns
        assert circana_df["_FILE_SOURCE"].unique().tolist() == [
            "Coffee_Brand Level_20260701.csv"
        ]
        assert circana_df["_RAW_FILENAME"].iloc[0] == (
            f"s3://{_constants.BUCKET}/{_BRAND_KEY}"
        )
        assert "_LOADED_AT" not in circana_df.columns

    @pytest.mark.parametrize(
        "csv_bytes, message",
        [
            (b"Brand,Dollars\n,\n", "no data rows"),
            (b"Spend (a),Spend  a\n1,2\n", "duplicate names"),
        ],
    )
    def test_rejects_bad_files(self, csv_bytes: bytes, message: str) -> None:
        """Empty files and colliding headers are rejected."""
        with pytest.raises(RuntimeError, match=message):
            pipeline._parse_csv(  # pylint: disable=protected-access
                csv_bytes, _BRAND_KEY
            )

    def test_na_like_labels_are_kept_as_text(self) -> None:
        """Circana labels such as "None" stay as text; only empty cells are missing."""
        circana_df = pipeline._parse_csv(  # pylint: disable=protected-access
            b"Brand,Blade Coating,Dollars\nSHARK,None,1\nNINJA,N/A,\nOTHER,NA,3\n",
            _BRAND_KEY,
        )
        assert circana_df["BLADE_COATING"].tolist() == ["None", "N/A", "NA"]
        assert circana_df["DOLLARS"].isna().tolist() == [False, True, False]

    def test_reserved_header_cannot_clash_with_metadata(self) -> None:
        """Normalization strips the leading underscore, so a file header can
        never overwrite the metadata columns.
        """
        circana_df = pipeline._parse_csv(  # pylint: disable=protected-access
            b"Brand,_FILE_SOURCE\nSHARK,x\n", _BRAND_KEY
        )
        assert circana_df["FILE_SOURCE"].tolist() == ["x"]
        assert circana_df["_FILE_SOURCE"].tolist() == [
            "Coffee_Brand Level_20260701.csv"
        ]


class TestS3Helpers:
    """Tests for listing and filtering S3 files."""

    def test_lists_across_pages_and_prefixes(self) -> None:
        """Pagination is followed and only matching basenames are kept."""
        circana_s3 = mock.MagicMock()
        circana_s3.list_objects_v2.side_effect = [
            {
                "Contents": [
                    {"Key": "us/B_Brand Level_1.csv", "ETag": "b"},
                    {"Key": "us/B_Item Level_1.csv", "ETag": "x"},
                ],
                "IsTruncated": True,
                "NextContinuationToken": "tok",
            },
            {"Contents": [{"Key": "us/A_Brand Level_1.csv", "ETag": "a"}]},
            {},
        ]
        circana_files = pipeline._list_files_with_etags(  # pylint: disable=protected-access
            circana_s3,
            "bucket",
            ("us/", "canada/"),
            _constants.BRAND_PATTERN,
            dg.build_asset_context(),
        )
        assert [f["key"] for f in circana_files] == [
            "us/A_Brand Level_1.csv",
            "us/B_Brand Level_1.csv",
        ]
        assert (
            circana_s3.list_objects_v2.call_args_list[1].kwargs[
                "ContinuationToken"
            ]
            == "tok"
        )

    def test_filter_by_category(self) -> None:
        """Cookware and Cutlery split cleanly from the other categories."""
        circana_files = [
            {"key": "us/Cookware_Brand Level.csv", "etag": "1"},
            {"key": "us/Cutlery_Brand Level.csv", "etag": "2"},
            {"key": "us/Coffee_Brand Level.csv", "etag": "3"},
        ]
        # pylint: disable=protected-access
        included = pipeline._filter_by_category(
            circana_files,
            include_categories=_constants.COOKWARE_CUTLERY_CATEGORIES,
        )
        excluded = pipeline._filter_by_category(
            circana_files,
            exclude_categories=_constants.COOKWARE_CUTLERY_CATEGORIES,
        )
        assert [f["etag"] for f in included] == ["1", "2"]
        assert [f["etag"] for f in excluded] == ["3"]


class TestAssets:
    """Tests that each asset routes to the right table and file subset."""

    @pytest.mark.parametrize(
        "asset_fn, table, keys",
        [
            (
                pipeline.circana_brand_asset,
                _constants.BRAND_TABLE,
                ["us/Coffee_Brand Level.csv"],
            ),
            (
                pipeline.circana_item_asset,
                _constants.ITEM_TABLE,
                ["us/Coffee_Item Level.csv"],
            ),
            (
                pipeline.circana_cookware_cutlery_brand_asset,
                _constants.COOKWARE_CUTLERY_BRAND_TABLE,
                ["us/Cookware_Brand Level.csv"],
            ),
            (
                pipeline.circana_cookware_cutlery_item_asset,
                _constants.COOKWARE_CUTLERY_ITEM_TABLE,
                ["us/Cookware_Item Level.csv"],
            ),
        ],
    )
    def test_asset_routing(
        self, asset_fn: object, table: str, keys: list[str]
    ) -> None:
        """Each asset loads its own pattern and category split."""
        us_listing = {
            "Contents": [
                {"Key": k, "ETag": "e"}
                for k in (
                    "us/Coffee_Brand Level.csv",
                    "us/Coffee_Item Level.csv",
                    "us/Cookware_Brand Level.csv",
                    "us/Cookware_Item Level.csv",
                )
            ]
        }
        circana_s3 = mock.MagicMock()
        circana_s3.get_client.return_value.list_objects_v2.side_effect = (
            lambda **kwargs: (us_listing if kwargs["Prefix"] == "us/" else {})
        )
        with mock.patch.object(
            pipeline, "_ingest_files", return_value=dg.MaterializeResult()
        ) as mock_ingest:
            assert (
                asset_fn(  # type: ignore[operator]
                    context=dg.build_asset_context(),
                    snowflake=mock.MagicMock(),
                    new_s3_resource=circana_s3,
                )
                is mock_ingest.return_value
            )
        _ctx, _sf, _client, files, called_table = mock_ingest.call_args[0]
        assert called_table == table
        assert [f["key"] for f in files] == keys
