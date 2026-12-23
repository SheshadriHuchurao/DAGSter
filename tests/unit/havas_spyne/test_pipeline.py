"""Unit tests for the Havas Spyne asset pipeline."""

# pylint: disable=protected-access

from unittest import mock

import pandas as pd
import pytest

import dagster as dg
from sharkninja.common import s3
from sharkninja.common import snowflake as sf
from sharkninja.havas_spyne.assets import pipeline
from tests.unit import conftest

_SAMPLE_CSV = (
    pd.DataFrame(
        {
            "Campaign": ["Brand_A", "Brand_B"],
            "Spend": ["1000", "2000"],
            "Impressions": ["50000", "100000"],
        }
    )
    .to_csv(index=False)
    .encode()
)


class TestHavasSpyneAsset:
    """Tests for the havas_spyne_asset function."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=2)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "download_s3_bytes", return_value=_SAMPLE_CSV)
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="havas/To_SharkNinja/spyne_shark_ninja_export_20260101.csv",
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
            havas_result = pipeline.havas_spyne_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        assert isinstance(havas_result, dg.MaterializeResult)
        assert havas_result.metadata is not None
        assert isinstance(havas_result.metadata["row_count"], dg.MetadataValue)
        assert isinstance(
            havas_result.metadata["column_count"], dg.MetadataValue
        )
        assert havas_result.metadata["row_count"].value == 2
        assert havas_result.metadata["column_count"].value == 5

        mock_ensure.assert_called_once()
        mock_stage.assert_called_once()

        havas_table = sf.snowflake_fqn(
            "TEST_DB", "MEDIA_MARKETING", "HAVAS_SPYNE"
        )
        havas_staging = sf.snowflake_fqn(
            "TEST_DB", "MEDIA_MARKETING", "_STG_HAVAS_SPYNE"
        )
        mock_swap.assert_called_once_with(
            _conn, havas_table, havas_staging, logger=context.log
        )
        mock_not_null.assert_called_once_with(
            _conn, havas_table, "_LOADED_AT", logger=context.log
        )

        havas_stage_df = mock_stage.call_args[0][1]
        havas_loaded_at = havas_stage_df["_LOADED_AT"]
        assert havas_loaded_at.notna().all()
        assert str(havas_loaded_at.dtype).startswith("datetime64[")
        assert str(havas_loaded_at.dtype).endswith(", UTC]")

    @mock.patch.object(
        sf,
        "write_pandas_to_temp_table",
        side_effect=RuntimeError("write_pandas reported 0/2 rows"),
    )
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "download_s3_bytes", return_value=_SAMPLE_CSV)
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="havas/To_SharkNinja/spyne_shark_ninja_export_20260101.csv",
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
        havas_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        havas_s3_res = mock.MagicMock()
        havas_ctx = dg.build_asset_context()

        with mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"):
            with pytest.raises(RuntimeError, match="write_pandas reported"):
                pipeline.havas_spyne_asset(
                    context=havas_ctx,
                    snowflake=havas_sf,
                    new_s3_resource=havas_s3_res,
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
            pipeline.havas_spyne_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )


class TestNormalizationDiagnostic:
    """Regression tests for column-normalization rename detection."""

    @mock.patch.object(sf, "alter_column_set_not_null")
    @mock.patch.object(sf, "replace_table_with_copy_grants")
    @mock.patch.object(sf, "write_pandas_to_temp_table", return_value=1)
    @mock.patch.object(sf, "ensure_schema")
    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="havas/To_SharkNinja/spyne_shark_ninja_export_20260101.csv",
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
            mock.patch.object(context.log, "debug") as havas_mock_debug,
        ):
            pipeline.havas_spyne_asset(
                context=context,
                snowflake=mock_sf,
                new_s3_resource=mock_s3_resource,
            )

        havas_stage_df = mock_stage.call_args[0][1]
        assert "CAMPAIGN_NAME" in havas_stage_df.columns
        assert "SPEND_DOLLAR" in havas_stage_df.columns
        assert "VIDEO_75_PERCENT" in havas_stage_df.columns

        havas_renamed = [
            c[0][2]
            for c in havas_mock_debug.call_args_list
            if len(c[0]) >= 3 and "renamed" in str(c[0][0])
        ][0]
        assert ("Campaign Name", "CAMPAIGN_NAME") in havas_renamed
        assert ("Spend ($)", "SPEND_DOLLAR") in havas_renamed
        assert ("Video 75%", "VIDEO_75_PERCENT") in havas_renamed

    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="havas/To_SharkNinja/spyne_shark_ninja_export_20260101.csv",
    )
    def test_duplicate_columns_raises(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
    ) -> None:
        """RuntimeError is raised when normalization produces duplicate column names."""
        csv_bytes = b"Spend (a),Spend  a\n1000,2000\n"
        havas_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        havas_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=csv_bytes),
            pytest.raises(RuntimeError, match="duplicate names"),
        ):
            pipeline.havas_spyne_asset(
                context=context,
                snowflake=havas_sf,
                new_s3_resource=havas_s3_resource,
            )

    @mock.patch.object(s3, "get_s3_etag", return_value='"abc123"')
    @mock.patch.object(
        s3,
        "find_latest_s3_file_by_name",
        return_value="havas/To_SharkNinja/spyne_shark_ninja_export_20260101.csv",
    )
    def test_reserved_metadata_column_raises(
        self,
        _mock_find: mock.MagicMock,
        _mock_etag: mock.MagicMock,
    ) -> None:
        """RuntimeError is raised when a source column normalizes to a reserved metadata name."""
        collision_df = pd.DataFrame(
            {"CAMPAIGN": ["Brand_A"], "_RAW_FILENAME": ["val"]}
        )
        havas_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        havas_s3_resource = mock.MagicMock()
        context = dg.build_asset_context()

        with (
            mock.patch("dagster.EnvVar.get_value", return_value="TEST_DB"),
            mock.patch.object(s3, "download_s3_bytes", return_value=b"unused"),
            mock.patch.object(
                pipeline, "_parse_csv", return_value=collision_df
            ),
            pytest.raises(RuntimeError, match="reserved metadata names"),
        ):
            pipeline.havas_spyne_asset(
                context=context,
                snowflake=havas_sf,
                new_s3_resource=havas_s3_resource,
            )


class TestHavasParseCsvCleanup:
    """Tests for column/row cleanup in _parse_csv."""

    def test_all_null_column_preserved(self) -> None:
        """All-null named columns are kept so the ingestion schema matches the source."""
        havas_csv = b"Campaign,Notes,Spend\nBrand_A,,1000\nBrand_B,,2000\n"
        havas_context = dg.build_asset_context()

        havas_cleaned = pipeline._parse_csv(havas_csv, havas_context)

        assert "NOTES" in havas_cleaned.columns.tolist()
        assert havas_cleaned["NOTES"].isna().all()
