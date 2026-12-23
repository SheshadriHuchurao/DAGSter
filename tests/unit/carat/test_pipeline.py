"""Unit tests for the Carat Spend asset pipeline."""

# pylint: disable=protected-access

from unittest import mock

import pandas as pd
import pytest

import dagster as dg
from sharkninja.carat.assets import pipeline
from sharkninja.common import s3
from sharkninja.common import snowflake as sf
from tests.unit import conftest


def _sample_csv_bytes() -> bytes:
    """A minimal CSV file matching the Carat Spend format."""
    df = pd.DataFrame(
        {
            "Campaign": ["Brand_A", "Brand_B"],
            "Spend": ["1000", "2000"],
            "Impressions": ["50000", "100000"],
        }
    )
    return df.to_csv(index=False).encode()


class TestCaratSpendAsset:
    """Tests for the carat_spend_asset function."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=2)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(
        s3, "download_s3_bytes", return_value=_sample_csv_bytes()
    )
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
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
            carat_result = pipeline.carat_spend_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        assert isinstance(carat_result, dg.MaterializeResult)
        assert carat_result.metadata is not None
        assert isinstance(carat_result.metadata["row_count"], dg.MetadataValue)
        assert isinstance(
            carat_result.metadata["column_count"], dg.MetadataValue
        )
        assert carat_result.metadata["row_count"].value == 2
        assert carat_result.metadata["column_count"].value == 5

        mock_ensure.assert_called_once()
        mock_stage.assert_called_once()

        carat_table = sf.snowflake_fqn(
            "TEST_DB", "MEDIA_MARKETING", "CARAT_SPEND"
        )
        carat_staging = sf.snowflake_fqn(
            "TEST_DB", "MEDIA_MARKETING", "_STG_CARAT_SPEND"
        )
        mock_swap.assert_called_once_with(
            _conn, carat_table, carat_staging, logger=context.log
        )
        mock_not_null.assert_called_once_with(
            _conn, carat_table, "_LOADED_AT", logger=context.log
        )

        carat_stage_df = mock_stage.call_args[0][1]
        carat_loaded_at = carat_stage_df["_LOADED_AT"]
        assert carat_loaded_at.notna().all()
        assert str(carat_loaded_at.dtype).startswith("datetime64[")
        assert str(carat_loaded_at.dtype).endswith(", UTC]")

    @mock.patch.object(
        sf,
        "write_pandas_to_temp_table",
        side_effect=RuntimeError("write_pandas reported 0/2 rows"),
    )
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(
        s3, "download_s3_bytes", return_value=_sample_csv_bytes()
    )
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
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
        carat_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        carat_s3_res = mock.MagicMock()
        carat_ctx = dg.build_asset_context()

        with mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"):
            with pytest.raises(RuntimeError, match="write_pandas reported"):
                pipeline.carat_spend_asset(
                    context=carat_ctx,
                    snowflake=carat_sf,
                    new_s3_resource=carat_s3_res,
                )

    @mock.patch.object(s3, "find_latest_s3_file_by_name", return_value=None)
    def test_raises_when_no_file_found(
        self, _mock_find: mock.MagicMock
    ) -> None:
        """RuntimeError is raised when no S3 key matches the pattern."""
        mock_s3_resource = mock.MagicMock()
        mock_sf = mock.MagicMock()
        context = dg.build_asset_context()

        with pytest.raises(RuntimeError, match="No file matching"):
            pipeline.carat_spend_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )


class TestCaratNormalizationDiagnostic:
    """Regression tests for column-normalization rename detection."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=1)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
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
        csv_bytes = (
            b"Campaign Name,Spend ($),Video 75%\n" b"Brand_A,1000,50000\n"
        )
        mock_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        mock_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=csv_bytes),
        ):
            pipeline.carat_spend_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        carat_stage_df = mock_stage.call_args[0][1]
        assert "CAMPAIGN_NAME" in carat_stage_df.columns
        assert "SPEND_DOLLAR" in carat_stage_df.columns
        assert "VIDEO_75_PERCENT" in carat_stage_df.columns

    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
    )
    def test_duplicate_columns_raises(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
    ) -> None:
        """RuntimeError is raised when normalization produces duplicate column names."""
        csv_bytes = b"Spend (a),Spend  a\n1000,2000\n"
        carat_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        carat_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=csv_bytes),
            pytest.raises(RuntimeError, match="duplicate names"),
        ):
            pipeline.carat_spend_asset(
                context=context,
                snowflake=carat_sf,
                new_s3_resource=carat_s3_resource,
            )

    @pytest.mark.parametrize("reserved_name", ["_RAW_FILENAME", "_LOADED_AT"])
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
    )
    def test_reserved_metadata_column_raises(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        reserved_name: str,
    ) -> None:
        """RuntimeError is raised when a column collides with a metadata name."""
        collision_df = pd.DataFrame(
            {"CAMPAIGN": ["Brand_A"], reserved_name: ["val"]}
        )
        carat_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        carat_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=b"unused"),
            mock.patch.object(
                pipeline, "_parse_csv", return_value=collision_df
            ),
            pytest.raises(RuntimeError, match="reserved metadata names"),
        ):
            pipeline.carat_spend_asset(
                context=context,
                snowflake=carat_sf,
                new_s3_resource=carat_s3_resource,
            )


class TestCaratParseCsvCleanup:
    """Tests for the column and row cleanup done before the table replace."""

    @pytest.mark.parametrize(
        ("csv_text", "expected_columns", "expected_rows"),
        [
            pytest.param(
                "Campaign,,Spend\nBrand_A,x,1000\n",
                ["CAMPAIGN", "SPEND"],
                [["Brand_A", "1000"]],
                id="unnamed_column_dropped_even_with_data",
            ),
            pytest.param(
                "Campaign,Notes,Spend\nBrand_A,,1000\nBrand_B,,2000\n",
                ["CAMPAIGN", "NOTES", "SPEND"],
                [
                    ["Brand_A", float("nan"), "1000"],
                    ["Brand_B", float("nan"), "2000"],
                ],
                id="all_null_column_preserved",
            ),
            pytest.param(
                "Campaign,Spend\nBrand_A,1000\n,\nBrand_B,2000\n",
                ["CAMPAIGN", "SPEND"],
                [["Brand_A", "1000"], ["Brand_B", "2000"]],
                id="all_null_row_dropped",
            ),
        ],
    )
    def test_cleanup_keeps_only_populated_data(
        self,
        csv_text: str,
        expected_columns: list[str],
        expected_rows: list[list[str]],
    ) -> None:
        """Retained columns and values match the populated source data."""
        context = dg.build_asset_context()

        carat_cleaned = pipeline._parse_csv(csv_text.encode(), context)

        assert carat_cleaned.columns.tolist() == expected_columns
        carat_expected = pd.DataFrame(expected_rows, columns=expected_columns)
        pd.testing.assert_frame_equal(
            carat_cleaned.reset_index(drop=True),
            carat_expected,
            check_dtype=False,
        )

    @pytest.mark.parametrize(
        "csv_text",
        [
            pytest.param("Campaign,Spend\n", id="header_only"),
            pytest.param("Campaign,Spend\n,\n,\n", id="all_null_rows"),
            pytest.param(",\n1,2\n", id="only_unnamed_columns"),
        ],
    )
    def test_empty_after_cleanup_raises(self, csv_text: str) -> None:
        """A Carat export with no usable data is rejected."""
        carat_context = dg.build_asset_context()

        with pytest.raises(RuntimeError, match="no data rows after cleanup"):
            pipeline._parse_csv(csv_text.encode(), carat_context)

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table")
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="carat/To_SharkNinja/SharkNinja_DataTransfer_20260101.csv",
    )
    def test_empty_export_never_touches_target_table(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
        mock_ensure: mock.MagicMock,
        mock_stage: mock.MagicMock,
        mock_swap: mock.MagicMock,
        mock_not_null: mock.MagicMock,
    ) -> None:
        """A header-only export fails before any Snowflake write occurs."""
        carat_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        carat_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(
                s3, "download_s3_bytes", return_value=b"Campaign,Spend\n"
            ),
            pytest.raises(RuntimeError, match="no data rows after cleanup"),
        ):
            pipeline.carat_spend_asset(
                context=context,
                snowflake=carat_sf,
                new_s3_resource=carat_s3_resource,
            )

        mock_ensure.assert_not_called()
        mock_stage.assert_not_called()
        mock_swap.assert_not_called()
        mock_not_null.assert_not_called()
