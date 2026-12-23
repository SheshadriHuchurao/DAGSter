"""Unit tests for the MG Extension asset pipeline."""

# pylint: disable=protected-access

import datetime
import io
from unittest import mock

import pandas as pd
import pytest

import dagster as dg
from sharkninja.common import s3
from sharkninja.common import snowflake as sf
from sharkninja.mg_extension import _constants
from sharkninja.mg_extension.assets import pipeline
from tests.unit import conftest


def _fresh_head() -> dict[str, object]:
    """S3 head metadata for a file that landed just now."""
    return {
        "ETag": '"abc123"',
        "LastModified": datetime.datetime.now(datetime.timezone.utc),
    }


def _sample_excel_bytes() -> bytes:
    """A minimal Excel file matching the MG Extension format."""
    rows = [[""] * 3] * _constants.EXCEL_HEADER_ROW + [
        ["Campaign", "Spend", "Impressions"],
        ["Brand_A", "1000", "50000"],
        ["Brand_B", "2000", "100000"],
    ]
    df = pd.DataFrame(rows)
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        df.to_excel(
            writer,
            sheet_name=_constants.EXCEL_SHEET,
            index=False,
            header=False,
        )
    return buf.getvalue()


class TestFindLatestExport:
    """Tests for _find_latest_export with the MG file pattern."""

    def test_returns_latest_key(self) -> None:
        """The helper returns the key with the latest export date."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {
            "Contents": [
                {
                    "Key": "mguser/Data-Share-Extension-MGxSN-NA-20250101-20260101.xlsx"
                },
                {
                    "Key": "mguser/Data-Share-Extension-MGxSN-NA-20250101-20260201.xlsx"
                },
            ],
            "IsTruncated": False,
        }
        result = pipeline._find_latest_export(client, dg.build_asset_context())
        assert (
            result
            == "mguser/Data-Share-Extension-MGxSN-NA-20250101-20260201.xlsx"
        )

    def test_returns_none_when_no_match(self) -> None:
        """None is returned when no key matches the pattern."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {
            "Contents": [{"Key": "mguser/unrelated.csv"}],
            "IsTruncated": False,
        }
        result = pipeline._find_latest_export(client, dg.build_asset_context())
        assert result is None

    def test_returns_none_when_empty(self) -> None:
        """None is returned when the prefix contains no objects."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {"IsTruncated": False}
        result = pipeline._find_latest_export(client, dg.build_asset_context())
        assert result is None


class TestSnowflakeFqn:
    """Tests for snowflake_fqn helper."""

    def test_single_part(self) -> None:
        """A single object name is double-quoted."""
        assert sf.snowflake_fqn("MY_TABLE") == '"MY_TABLE"'

    def test_three_parts(self) -> None:
        """Database.schema.table produces three quoted segments."""
        assert sf.snowflake_fqn("DB", "SCH", "TBL") == '"DB"."SCH"."TBL"'

    def test_escapes_embedded_quotes(self) -> None:
        """Embedded double-quotes are doubled inside the identifier."""
        assert sf.snowflake_fqn('A"B') == '"A""B"'

    def test_rejects_zero_parts(self) -> None:
        """Zero arguments raise ValueError."""
        with pytest.raises(ValueError):
            sf.snowflake_fqn()

    def test_rejects_four_parts(self) -> None:
        """Four arguments raise ValueError (Snowflake max is 3)."""
        with pytest.raises(ValueError):
            sf.snowflake_fqn("a", "b", "c", "d")


class TestMgExtensionAsset:
    """Tests for the mg_extension_asset function."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=2)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(
        s3, "download_s3_bytes", return_value=_sample_excel_bytes()
    )
    @mock.patch.object(s3, "get_s3_head", return_value=_fresh_head())
    @mock.patch.object(
        s3,
        "list_s3_keys_by_pattern",
        return_value=(
            ["mguser/Data-Share-Extension-MGxSN-NA-20250101-20260101.xlsx"],
            1,
        ),
    )
    def test_asset_materializes(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        _mock_download: mock.MagicMock,
        mock_ensure: mock.MagicMock,
        mock_stage: mock.MagicMock,
        mock_swap: mock.MagicMock,
        mock_not_null: mock.MagicMock,
    ) -> None:
        """The asset downloads, parses, and loads without errors."""
        mock_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        mock_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"):
            mg_result = pipeline.mg_extension_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        assert isinstance(mg_result, dg.MaterializeResult)
        assert mg_result.metadata is not None
        assert isinstance(mg_result.metadata["row_count"], dg.MetadataValue)
        assert isinstance(mg_result.metadata["column_count"], dg.MetadataValue)
        assert mg_result.metadata["row_count"].value == 2
        assert mg_result.metadata["column_count"].value == 5

        mock_ensure.assert_called_once()
        mock_stage.assert_called_once()

        mg_table = sf.snowflake_fqn(
            "TEST_DB", _constants.SCHEMA, _constants.TABLE
        )
        mg_staging = sf.snowflake_fqn(
            "TEST_DB", _constants.SCHEMA, f"_STG_{_constants.TABLE}"
        )
        mock_swap.assert_called_once_with(
            _conn, mg_table, mg_staging, logger=context.log
        )
        mock_not_null.assert_called_once_with(
            _conn, mg_table, "_LOADED_AT", logger=context.log
        )

        mg_stage_df = mock_stage.call_args[0][1]
        mg_loaded_at = mg_stage_df["_LOADED_AT"]
        assert mg_loaded_at.notna().all()
        assert str(mg_loaded_at.dtype).startswith("datetime64[")
        assert str(mg_loaded_at.dtype).endswith(", UTC]")

    @mock.patch.object(
        sf,
        "write_pandas_to_temp_table",
        side_effect=RuntimeError("write_pandas reported 0/2 rows"),
    )
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(
        s3, "download_s3_bytes", return_value=_sample_excel_bytes()
    )
    @mock.patch.object(s3, "get_s3_head", return_value=_fresh_head())
    @mock.patch.object(
        s3,
        "list_s3_keys_by_pattern",
        return_value=(
            ["mguser/Data-Share-Extension-MGxSN-NA-20250101-20260101.xlsx"],
            1,
        ),
    )
    def test_aborts_on_write_pandas_failure(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        _mock_download: mock.MagicMock,
        _mock_ensure: mock.MagicMock,
        _mock_stage: mock.MagicMock,
    ) -> None:
        """RuntimeError is raised when write_pandas reports failure."""
        mg_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        mg_s3_res = mock.MagicMock()
        mg_ctx = dg.build_asset_context()

        with mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"):
            with pytest.raises(RuntimeError, match="write_pandas reported"):
                pipeline.mg_extension_asset(
                    context=mg_ctx,
                    snowflake=mg_sf,
                    new_s3_resource=mg_s3_res,
                )

    @mock.patch.object(s3, "list_s3_keys_by_pattern", return_value=([], 0))
    def test_raises_when_no_file_found(
        self, _mock_find: mock.MagicMock
    ) -> None:
        """RuntimeError is raised when no S3 key matches the pattern."""
        mock_s3_resource = mock.MagicMock()
        mock_sf = mock.MagicMock()
        context = dg.build_asset_context()

        with pytest.raises(RuntimeError, match="No file matching"):
            pipeline.mg_extension_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )


def _wrong_sheet_excel_bytes() -> bytes:
    """An Excel file whose only sheet is not the expected one."""
    df = pd.DataFrame({"A": [1]})
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="Wrong Sheet", index=False)
    return buf.getvalue()


class TestEdgeCases:
    """Tests for error paths exercised through the full asset."""

    @mock.patch.object(
        s3, "download_s3_bytes", return_value=_wrong_sheet_excel_bytes()
    )
    @mock.patch.object(s3, "get_s3_head", return_value=_fresh_head())
    @mock.patch.object(
        s3,
        "list_s3_keys_by_pattern",
        return_value=(["mguser/file.xlsx"], 1),
    )
    def test_raises_on_missing_sheet(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        _mock_download: mock.MagicMock,
    ) -> None:
        """RuntimeError names the missing sheet and lists available ones."""
        mock_s3_resource = mock.MagicMock()
        mock_sf = mock.MagicMock()
        context = dg.build_asset_context()

        with mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"):
            with pytest.raises(RuntimeError, match="not found.*available"):
                pipeline.mg_extension_asset(
                    context=context,
                    snowflake=mock_sf,
                    new_s3_resource=mock_s3_resource,
                )


def _renamed_columns_excel_bytes() -> bytes:
    """An Excel file whose headers change during normalization."""
    rows = [[""] * 3] * _constants.EXCEL_HEADER_ROW + [
        ["Campaign Name", "Spend ($)", "Video 75%"],
        ["Brand_A", "1000", "50000"],
    ]
    df = pd.DataFrame(rows)
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        df.to_excel(
            writer,
            sheet_name=_constants.EXCEL_SHEET,
            index=False,
            header=False,
        )
    return buf.getvalue()


class TestNormalizationDiagnostic:
    """Regression tests for column-normalization rename detection."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=1)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "get_s3_head", return_value=_fresh_head())
    @mock.patch.object(
        s3,
        "list_s3_keys_by_pattern",
        return_value=(
            ["mguser/Data-Share-Extension-MGxSN-NA-20250101-20260101.xlsx"],
            1,
        ),
    )
    def test_special_chars_normalized(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        _mock_ensure: mock.MagicMock,
        mock_stage: mock.MagicMock,
        _mock_swap: mock.MagicMock,
        _mock_not_null: mock.MagicMock,
    ) -> None:
        """Column names with spaces, symbols, and percent signs are normalized."""
        raw = _renamed_columns_excel_bytes()
        mock_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        mock_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=raw),
            mock.patch.object(context.log, "debug") as mg_mock_debug,
        ):
            pipeline.mg_extension_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        mg_stage_df = mock_stage.call_args[0][1]
        assert "CAMPAIGN_NAME" in mg_stage_df.columns
        assert "SPEND_DOLLAR" in mg_stage_df.columns
        assert "VIDEO_75_PERCENT" in mg_stage_df.columns

        mg_renamed = [
            c[0][2]
            for c in mg_mock_debug.call_args_list
            if len(c[0]) >= 3 and "renamed" in str(c[0][0])
        ][0]
        assert ("Campaign Name", "CAMPAIGN_NAME") in mg_renamed
        assert ("Spend ($)", "SPEND_DOLLAR") in mg_renamed
        assert ("Video 75%", "VIDEO_75_PERCENT") in mg_renamed

    @mock.patch.object(s3, "get_s3_head", return_value=_fresh_head())
    @mock.patch.object(
        s3,
        "list_s3_keys_by_pattern",
        return_value=(
            ["mguser/Data-Share-Extension-MGxSN-NA-20250101-20260101.xlsx"],
            1,
        ),
    )
    def test_duplicate_columns_raises(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
    ) -> None:
        """RuntimeError is raised when normalization produces duplicate column names."""
        rows = [[""] * 2] * _constants.EXCEL_HEADER_ROW + [
            ["Spend (a)", "Spend  a"],
            ["1000", "2000"],
        ]
        mg_dup_df = pd.DataFrame(rows)
        buf = io.BytesIO()
        with pd.ExcelWriter(buf, engine="openpyxl") as writer:
            mg_dup_df.to_excel(
                writer,
                sheet_name=_constants.EXCEL_SHEET,
                index=False,
                header=False,
            )
        mg_dup_bytes = buf.getvalue()

        mg_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        mg_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(
                s3, "download_s3_bytes", return_value=mg_dup_bytes
            ),
            pytest.raises(RuntimeError, match="duplicate names"),
        ):
            pipeline.mg_extension_asset(
                context=context,
                snowflake=mg_sf,
                new_s3_resource=mg_s3_resource,
            )


class TestMgParseExcelCleanup:
    """Tests for column/row cleanup in _parse_excel."""

    def test_all_null_column_preserved(self) -> None:
        """All-null named columns are kept so the ingestion schema matches the source."""
        rows = [[""] * 3] * _constants.EXCEL_HEADER_ROW + [
            ["Campaign", "Notes", "Spend"],
            ["Brand_A", None, "1000"],
            ["Brand_B", None, "2000"],
        ]
        mg_df = pd.DataFrame(rows)
        mg_buf = io.BytesIO()
        with pd.ExcelWriter(mg_buf, engine="openpyxl") as writer:
            mg_df.to_excel(
                writer,
                sheet_name=_constants.EXCEL_SHEET,
                index=False,
                header=False,
            )
        mg_context = dg.build_asset_context()

        mg_cleaned = pipeline._parse_excel(mg_buf.getvalue(), mg_context)

        assert "NOTES" in mg_cleaned.columns.tolist()
        assert mg_cleaned["NOTES"].isna().all()


class TestWarnIfStale:
    """Tests for the warning about stale source files."""

    def test_fresh_file_does_not_warn(self) -> None:
        """A file younger than the limit logs no warning."""
        age, mock_warning = self._age(2)
        assert 1.9 < age < 2.1
        mock_warning.assert_not_called()

    def test_stale_file_warns(self) -> None:
        """A file older than the limit logs one warning."""
        age, mock_warning = self._age(_constants.FRESHNESS_WARN_HOURS + 5)
        assert age > _constants.FRESHNESS_WARN_HOURS
        mock_warning.assert_called_once()
        assert "Verify the drop time" in mock_warning.call_args[0][0]

    def _age(self, hours: float) -> tuple[float, mock.MagicMock]:
        last_modified = datetime.datetime.now(
            datetime.timezone.utc
        ) - datetime.timedelta(hours=hours)
        context = dg.build_asset_context()
        with mock.patch.object(context.log, "warning") as mock_warning:
            age = pipeline._warn_if_stale(
                last_modified, "mguser/file.xlsx", context
            )
        return age, mock_warning


class TestExportDate:
    """Tests for the export date sort key."""

    def test_returns_date_and_extension(self) -> None:
        """The key after the last hyphen is the export date."""
        key = "mguser/Data-Share-Extension-MGxSN-NA-20250101-20261123.xlsx"
        assert pipeline._export_date(key) == "20261123.xlsx"

    def test_latest_export_wins_across_start_dates(self) -> None:
        """A later export wins even when its start date sorts lower."""
        client = mock.MagicMock()
        client.list_objects_v2.return_value = {
            "Contents": [
                {
                    "Key": "mguser/Data-Share-Extension-MGxSN-NA-20260101-20261101.xlsx"
                },
                {
                    "Key": "mguser/Data-Share-Extension-MGxSN-NA-20250101-20261123.xlsx"
                },
            ],
            "IsTruncated": False,
        }

        result = pipeline._find_latest_export(client, dg.build_asset_context())

        assert result is not None
        assert result.endswith("20250101-20261123.xlsx")
