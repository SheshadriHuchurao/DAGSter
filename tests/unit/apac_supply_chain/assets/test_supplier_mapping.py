"""Tests for the supplier mapping SFTP ingestion assets."""

import pathlib
import unittest.mock
import zipfile

import pandas as pd
import pytest
import snowflake.connector.errors

import dagster
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.assets import supplier_mapping


class TestSupplierZipValidation:
    """Tests for the supplier delivery archive contract."""

    def test_accepts_one_text_member(self, tmp_path: pathlib.Path) -> None:
        """An archive with exactly one text member is valid."""
        zip_path = tmp_path / "SupplierFull.zip"
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr(
                "SupplierFull.txt", "supplier\tnickname\nA\tAlpha"
            )

        validate_zip = getattr(supplier_mapping, "_validate_supplier_zip")
        validate_zip(zip_path, "SupplierFull.zip")

    def test_rejects_multiple_text_members(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An archive with multiple text members is ambiguous."""
        zip_path = tmp_path / "SupplierFull.zip"
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr("first.txt", "a\n1")
            archive.writestr("second.txt", "a\n2")

        with pytest.raises(ValueError, match="exactly one text file"):
            validate_zip = getattr(supplier_mapping, "_validate_supplier_zip")
            validate_zip(zip_path, "SupplierFull.zip")

    def test_rejects_corrupt_zip(self, tmp_path: pathlib.Path) -> None:
        """A corrupt supplier delivery is rejected clearly."""
        zip_path = tmp_path / "SupplierFull.zip"
        zip_path.write_bytes(b"not a zip")

        with pytest.raises(ValueError, match="not a valid ZIP file"):
            validate_zip = getattr(supplier_mapping, "_validate_supplier_zip")
            validate_zip(zip_path, "SupplierFull.zip")


class TestProcessSupplierZip:
    """Tests for conversion and upload of one supplier archive."""

    def test_uses_shared_parse_write_and_upload_helpers(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The supplier processor delegates generic I/O to shared helpers."""
        zip_path = tmp_path / "SupplierFull.zip"
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr(
                "SupplierFull.txt", "supplier\tnickname\nA\tAlpha"
            )

        parsed = pd.DataFrame({"Supplier": ["A"], "Nickname": ["Alpha"]})
        cleaned = pd.DataFrame(
            {
                "supplier": ["A"],
                "nickname": ["Alpha"],
                "file_name": ["SupplierFull.zip"],
                "created_timestamp": ["2026-09-11 00:00:00"],
            }
        )
        context = unittest.mock.MagicMock(spec=dagster.AssetExecutionContext)
        context.log = unittest.mock.MagicMock()
        s3_resource = unittest.mock.MagicMock()

        with (
            unittest.mock.patch.object(
                supplier_mapping.apac_utils,
                "parse_zip_to_dataframe",
                return_value=parsed,
            ) as parse_zip,
            unittest.mock.patch.object(
                supplier_mapping.apac_utils,
                "clean_dataframe",
                return_value=cleaned,
            ) as clean_dataframe,
            unittest.mock.patch.object(
                supplier_mapping.utils, "upload_file_to_s3"
            ) as upload_file,
        ):
            process_zip = getattr(supplier_mapping, "_process_sftp_zip")
            process_zip(
                zip_path,
                "SupplierFull.zip",
                s3_resource,
                "2026-09-11",
                context,
            )

        parse_zip.assert_called_once()
        clean_dataframe.assert_called_once_with(parsed, "SupplierFull.zip")
        upload_file.assert_called_once()
        uploaded_path = upload_file.call_args.args[2]
        assert uploaded_path.name == "SupplierFull.csv"
        assert uploaded_path.exists()

    def test_rejects_archive_without_data(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An archive that parses to no rows is rejected before upload."""
        zip_path = tmp_path / "SupplierFull.zip"
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr("SupplierFull.txt", "supplier\tnickname\n")
        context = unittest.mock.MagicMock(spec=dagster.AssetExecutionContext)

        with unittest.mock.patch.object(
            supplier_mapping.apac_utils,
            "parse_zip_to_dataframe",
            return_value=pd.DataFrame(),
        ):
            with pytest.raises(ValueError, match="contains no data rows"):
                process_zip = getattr(supplier_mapping, "_process_sftp_zip")
                process_zip(
                    zip_path,
                    "SupplierFull.zip",
                    unittest.mock.MagicMock(),
                    "2026-09-11",
                    context,
                )


class TestSupplierAssets:
    """Tests for supplier mapping asset orchestration."""

    def test_sftp_discovery_uses_configured_path_and_file(self) -> None:
        """Discovery targets the supplied New Horizons SFTP delivery path."""
        sftp_resource = unittest.mock.MagicMock()
        with unittest.mock.patch.object(
            supplier_mapping.sftp, "list_attr", return_value=[]
        ) as list_attr:
            get_zip_files = getattr(supplier_mapping, "_get_sftp_zip_files")
            get_zip_files(sftp_resource)

        assert list_attr.call_args.args[2] == pathlib.Path(
            "/NewHorizons/NewHorizons"
        )
        assert list_attr.call_args.kwargs["name_pattern"] == (
            "SupplierFullnamevsNickname.zip"
        )
        assert list_attr.call_args.kwargs["minimum_age_seconds"] == (
            constants.SM_SFTP_MINIMUM_AGE
        )

    def test_sftp_asset_uses_common_batch_download(self) -> None:
        """The source asset downloads all matching files through common utils."""
        context = dagster.build_asset_context()
        s3_resource = unittest.mock.MagicMock()
        sftp_resource = unittest.mock.MagicMock()
        file = unittest.mock.MagicMock()
        file.filename = "SupplierFull.zip"

        with (
            unittest.mock.patch.object(
                supplier_mapping, "_get_sftp_zip_files", return_value=[file]
            ),
            unittest.mock.patch.object(
                supplier_mapping.utils,
                "download_files_from_sftp",
                return_value=[pathlib.Path("SupplierFull.zip")],
            ) as download_files,
            unittest.mock.patch.object(
                supplier_mapping, "_process_sftp_zip"
            ) as process_zip,
        ):
            supplier_mapping.sm_sftp_to_s3(context, s3_resource, sftp_resource)

        download_files.assert_called_once()
        process_zip.assert_called_once()

    def test_sftp_asset_rejects_missing_delivery(self) -> None:
        """The source asset fails when no matching ZIP delivery exists."""
        with unittest.mock.patch.object(
            supplier_mapping, "_get_sftp_zip_files", return_value=[]
        ):
            with pytest.raises(FileNotFoundError):
                supplier_mapping.sm_sftp_to_s3(
                    dagster.build_asset_context(),
                    unittest.mock.MagicMock(),
                    unittest.mock.MagicMock(),
                )


class TestSnowflakeHelpers:
    """Tests for supplier mapping Snowflake orchestration helpers."""

    def test_setup_stage_and_formats(self) -> None:
        """Both APAC Snowflake setup helpers are called."""
        context = unittest.mock.MagicMock(spec=dagster.AssetExecutionContext)
        with (
            unittest.mock.patch.object(
                supplier_mapping.apac_utils, "create_stage_in_snowflake"
            ) as create_stage,
            unittest.mock.patch.object(
                supplier_mapping.apac_utils, "create_file_formats"
            ) as create_formats,
        ):
            setup_snowflake = getattr(
                supplier_mapping, "_setup_snowflake_stage_and_formats"
            )
            result = setup_snowflake(
                unittest.mock.MagicMock(),
                unittest.mock.MagicMock(),
                context,
            )

        assert result is True
        create_stage.assert_called_once()
        create_formats.assert_called_once()

    def test_setup_handles_database_error(self) -> None:
        """A Snowflake setup error is reported as failure."""
        context = unittest.mock.MagicMock(spec=dagster.AssetExecutionContext)
        context.log = unittest.mock.MagicMock()
        with unittest.mock.patch.object(
            supplier_mapping.apac_utils,
            "create_stage_in_snowflake",
            side_effect=snowflake.connector.errors.DatabaseError("failed"),
        ):
            setup_snowflake = getattr(
                supplier_mapping, "_setup_snowflake_stage_and_formats"
            )
            result = setup_snowflake(
                unittest.mock.MagicMock(),
                unittest.mock.MagicMock(),
                context,
            )

        assert result is False

    def test_build_table_params_preserves_s3_contract(self) -> None:
        """The Snowflake loader reads the existing dated S3 prefix."""
        build_table_params = getattr(supplier_mapping, "_build_table_params")
        result = build_table_params(
            "2026-09-11",
            unittest.mock.MagicMock(),
            unittest.mock.MagicMock(),
        )

        assert result.full_s3_path == (
            f"{constants.SM_S3_BASE_PATH}/{constants.SM_TABLE_NAME}/2026-09-11"
        )

    def test_load_delegates_to_apac_helper(self) -> None:
        """The load helper delegates table creation to APAC resources."""
        with unittest.mock.patch.object(
            supplier_mapping.apac_utils, "create_table_from_all_file"
        ) as create_table:
            load_to_snowflake = getattr(supplier_mapping, "_load_to_snowflake")
            result = load_to_snowflake(
                unittest.mock.MagicMock(),
                unittest.mock.MagicMock(),
                unittest.mock.MagicMock(),
            )

        assert result is True
        create_table.assert_called_once()
