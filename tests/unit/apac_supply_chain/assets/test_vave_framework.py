"""Unit tests for the config-driven VAVE framework asset module."""

# pylint: disable=protected-access,missing-function-docstring
# pylint: disable=missing-class-docstring,too-many-arguments
# pylint: disable=too-many-positional-arguments,too-many-locals

import io
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import ANY, MagicMock, call, patch

import pandas as pd
import pytest
import requests
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import build_asset_context
from sharkninja.apac_supply_chain.assets import vave_framework


def _context() -> Any:
    return build_asset_context()


def _config(**overrides: Any) -> dict[str, Any]:
    config = {
        "config_name": "demo",
        "sharepoint_site_name": "/teams/demo",
        "sharepoint_folder_path": "Finance VE Tracker",
        "sharepoint_file_name": "Tracker.xlsx",
        "file_name_match_type": "exact",
        "sheet_name": ["Sheet1"],
        "excel_column_range": "A:AE",
        "s3_base_path": "apac_supply_chain/vave/demo",
        "table_name": "vave_demo",
    }
    config.update(overrides)
    return config


def _http_error(status_code: int) -> requests.exceptions.HTTPError:
    error = requests.exceptions.HTTPError("boom")
    error.response = MagicMock(status_code=status_code)
    return error


def _mock_file(file_name: str, modified_at: Any = None) -> MagicMock:
    file_obj = MagicMock()
    file_obj.name = file_name
    file_obj.last_modified_date_time = modified_at
    return file_obj


def _asset_fn(asset_def: Any) -> Any:
    return asset_def.node_def.compute_fn.decorated_fn


class TestFrameworkHelpers:
    def test_file_def_initializes_path_and_extension(self) -> None:
        path = PurePosixPath("a/b/file.csv")
        file_def = vave_framework.VAVEFileDef(path)
        assert file_def.path == path
        assert file_def.extension == "csv"

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.datetime")
    def test_get_current_date_folder(self, mock_datetime: MagicMock) -> None:
        mock_date = MagicMock()
        mock_date.strftime.return_value = "2026-03-25"
        mock_datetime.date.today.return_value = mock_date
        assert vave_framework._get_current_date_folder() == "2026-03-25"

    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.get_sharepoint_site"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.get_sharepoint_resource"
    )
    def test_resolve_sharepoint_folder(
        self, mock_get_resource: MagicMock, mock_get_site: MagicMock
    ) -> None:
        context = _context()
        folder = MagicMock()
        site = MagicMock()
        site.lists = {
            "Documents": MagicMock(
                drive=MagicMock(
                    root=MagicMock(
                        get_by_path=MagicMock(
                            return_value=MagicMock(
                                get=MagicMock(
                                    return_value=MagicMock(
                                        execute_query=MagicMock(
                                            return_value=folder
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
            )
        }
        mock_get_site.return_value = site
        result = vave_framework._resolve_sharepoint_folder(
            context, "/teams/demo", "Finance VE Tracker"
        )
        assert result == folder
        mock_get_resource.assert_called_once_with(context)
        mock_get_site.assert_called_once_with(
            context, mock_get_resource.return_value, "/teams/demo"
        )

    @pytest.mark.parametrize(
        ("files", "file_name", "match_type", "expected_name"),
        [
            ([MagicMock(name="")], "Tracker.xlsx", "exact", None),
            (
                [
                    _mock_file("Tracker v1.xlsx", 1),
                    _mock_file("Tracker v2.xlsx", 2),
                ],
                "Tracker",
                "prefix",
                "Tracker v2.xlsx",
            ),
            (
                [_mock_file("Tracker.xlsx", 1)],
                "Tracker.xlsx",
                "exact",
                "Tracker.xlsx",
            ),
        ],
    )
    def test_find_matching_file(
        self,
        files: list[Any],
        file_name: str,
        match_type: str,
        expected_name: str | None,
    ) -> None:
        if expected_name is None:
            files[0].name = "Other.xlsx"
        result = vave_framework._find_matching_file(
            files, file_name, match_type
        )
        assert getattr(result, "name", None) == expected_name

    def test_find_matching_file_falls_back_when_modified_date_missing(
        self,
    ) -> None:
        first = MagicMock(name="first")
        second = MagicMock(name="second")
        first.name = second.name = "Tracker.xlsx"
        first.last_modified_date_time = None
        second.last_modified_date_time = None
        assert (
            vave_framework._find_matching_file(
                [first, second], "Tracker.xlsx", "exact"
            )
            == first
        )

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            (
                {"header_detection_columns": [" VE Creator ", "Project"]},
                ["ve creator", "project"],
            ),
            ({"header_detection_column": " VE Creator "}, ["ve creator"]),
            ({}, ["ve creator"]),
        ],
    )
    def test_get_header_detection_columns(
        self, config: dict[str, Any], expected: list[str]
    ) -> None:
        assert vave_framework._get_header_detection_columns(config) == expected

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.pd.read_excel")
    def test_find_header_row_by_config_found(
        self, mock_read_excel: MagicMock
    ) -> None:
        mock_read_excel.return_value = pd.DataFrame(
            [["x", "y"], ["Project", "VE Creator"], ["data", "data"]]
        )
        result = vave_framework._find_header_row_by_config(
            _context(),
            io.BytesIO(b"test"),
            "Tracker.xlsx",
            _config(header_detection_columns=["ve creator"]),
            "Sheet1",
        )
        assert result == 1

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.pd.read_excel")
    def test_find_header_row_by_config_not_found_or_error(
        self, mock_read_excel: MagicMock
    ) -> None:
        mock_read_excel.return_value = pd.DataFrame([["x", "y"]])
        result = vave_framework._find_header_row_by_config(
            _context(),
            io.BytesIO(b"test"),
            "Tracker.xlsx",
            _config(),
            "Sheet1",
        )
        assert result is None
        mock_read_excel.side_effect = OSError("boom")
        result = vave_framework._find_header_row_by_config(
            _context(),
            io.BytesIO(b"test"),
            "Tracker.xlsx",
            _config(),
            "Sheet1",
        )
        assert result is None

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.pd.read_excel")
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._find_header_row_by_config"
    )
    def test_read_excel_by_config(
        self, mock_find_header: MagicMock, mock_read_excel: MagicMock
    ) -> None:
        mock_find_header.return_value = 2
        mock_read_excel.return_value = pd.DataFrame({"a": [1]})
        result = vave_framework._read_excel_by_config(
            _context(),
            io.BytesIO(b"abc"),
            "Tracker.xlsx",
            _config(),
            "Sheet1",
            "A:C",
        )
        assert list(result.columns) == ["a"]
        mock_read_excel.assert_called_once_with(
            ANY,
            sheet_name="Sheet1",
            header=2,
            usecols="A:C",
            engine="openpyxl",
        )

    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._find_matching_file"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._resolve_sharepoint_folder"
    )
    def test_download_sharepoint_file_success(
        self, mock_resolve_folder: MagicMock, mock_find_matching: MagicMock
    ) -> None:
        selected_file = MagicMock()
        selected_file.name = "Tracker.xlsx"

        def _download(stream: io.BytesIO) -> MagicMock:
            stream.write(b"abc")
            return MagicMock(execute_query=MagicMock())

        selected_file.download.side_effect = _download
        folder = MagicMock()
        folder.get_files.return_value.execute_query.return_value = [
            selected_file
        ]
        mock_resolve_folder.return_value = folder
        mock_find_matching.return_value = selected_file
        file_stream, file_name = (
            vave_framework._download_sharepoint_file_for_vave(
                _context(), _config(), max_retries=1
            )
        )
        assert file_name == "Tracker.xlsx"
        assert file_stream.read() == b"abc"

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.time.sleep")
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._resolve_sharepoint_folder"
    )
    def test_download_sharepoint_file_retry_and_failure(
        self, mock_resolve_folder: MagicMock, mock_sleep: MagicMock
    ) -> None:
        mock_resolve_folder.side_effect = requests.exceptions.ConnectionError(
            "reset"
        )
        with pytest.raises(RuntimeError, match="Failed to download"):
            vave_framework._download_sharepoint_file_for_vave(
                _context(), _config(), max_retries=2, base_delay=1
            )
        mock_sleep.assert_has_calls([call(1), call(2)])

    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._resolve_sharepoint_folder"
    )
    def test_download_sharepoint_file_non_retry_http_error(
        self, mock_resolve_folder: MagicMock
    ) -> None:
        mock_resolve_folder.side_effect = _http_error(404)
        with pytest.raises(RuntimeError, match="HTTP 404"):
            vave_framework._download_sharepoint_file_for_vave(
                _context(), _config(), max_retries=2
            )

    @pytest.mark.parametrize(
        ("config", "expected"),
        [
            (_config(sheet_names=["One", "Two"]), ["One", "Two"]),
            (_config(sheet_names="One, Two"), ["One", "Two"]),
            (_config(sheet_name="One"), ["One"]),
            (_config(sheet_name=["One", "Two"]), ["One", "Two"]),
        ],
    )
    def test_get_configured_sheets(
        self, config: dict[str, Any], expected: list[str]
    ) -> None:
        assert vave_framework._get_configured_sheets(config) == expected

    def test_get_configured_sheets_raises_for_invalid_config(self) -> None:
        with pytest.raises(ValueError, match="must define"):
            vave_framework._get_configured_sheets({"config_name": "demo"})

    def test_build_upload_and_align_helpers(self) -> None:
        output_name = vave_framework._build_sheet_output_file_name(
            "Tracker.xlsm", "Cordless Vacuum"
        )
        assert output_name == "Tracker__Cordless_Vacuum.xlsm"
        with patch(
            "sharkninja.apac_supply_chain.assets.vave_framework.upload_to_s3"
        ) as mock_upload:
            dataframe = pd.DataFrame({"a": [1]})
            vave_framework._upload_dataframe_to_s3(
                _context(),
                MagicMock(spec=s3.S3Resource),
                dataframe,
                "base/file.csv",
            )
            uploaded_bytes = mock_upload.call_args.kwargs["file_like_object"]
            assert uploaded_bytes.read().decode().startswith("a")
        aligned, columns = vave_framework._align_dataframes_to_union_columns(
            [
                pd.DataFrame({"a": [1], "b": [2]}),
                pd.DataFrame({"b": [3], "c": [4]}),
            ]
        )
        assert columns == ["a", "b", "c"]
        assert aligned[1].columns.tolist() == ["a", "b", "c"]


class TestVAVEAssets:
    @patch("sharkninja.apac_supply_chain.assets.vave_framework.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._upload_dataframe_to_s3"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.generate_s3_flat_path"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.clean_dataframe"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._read_excel_by_config"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._download_sharepoint_file_for_vave"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._find_matching_file"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._resolve_sharepoint_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._get_current_date_folder"
    )
    def test_vave_sharepoint_to_s3(
        self,
        mock_date_folder: MagicMock,
        mock_resolve_folder: MagicMock,
        mock_find_matching: MagicMock,
        mock_download: MagicMock,
        mock_read_excel: MagicMock,
        mock_clean: MagicMock,
        mock_s3_path: MagicMock,
        mock_upload: MagicMock,
        _mock_load_dotenv: MagicMock,
    ) -> None:
        context = _context()
        s3_resource = MagicMock(spec=s3.S3Resource)
        good_config = _config(sheet_name=["A", "B"], config_name="good")
        missing_config = _config(config_name="missing")
        failed_config = _config(config_name="failed")
        folder = MagicMock()
        folder.get_files.return_value.execute_query.return_value = [
            MagicMock()
        ]
        mock_date_folder.return_value = "2026-03-25"
        mock_resolve_folder.side_effect = [
            folder,
            folder,
            RuntimeError("boom"),
        ]
        mock_find_matching.side_effect = [MagicMock(name="good_file"), None]
        mock_download.return_value = (io.BytesIO(b"bytes"), "Tracker.xlsx")
        mock_read_excel.side_effect = [
            pd.DataFrame({"col": [1]}),
            pd.DataFrame(),
        ]
        mock_clean.side_effect = lambda dataframe, _file_name: dataframe.copy()
        mock_s3_path.return_value = (
            "apac_supply_chain/vave/demo/2026-03-25/file.csv"
        )
        with patch.object(
            vave_framework,
            "VAVE_INGESTION_CONFIGS",
            [good_config, missing_config, failed_config],
        ):
            _asset_fn(vave_framework.vave_sharepoint_to_s3)(
                context,
                s3_resource,
            )
        assert mock_download.call_count == 1
        assert mock_upload.call_count == 1
        uploaded_df = mock_upload.call_args.args[2]
        assert uploaded_df["sheet_name"].tolist() == ["A"]

    @patch("sharkninja.apac_supply_chain.assets.vave_framework.load_dotenv")
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.create_single_table_from_date_folder"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.create_stage_in_snowflake"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.get_all_s3_file_names"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.create_file_formats"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.log_current_db_info"
    )
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework.set_database_and_schema"
    )
    @patch("sharkninja.apac_supply_chain.assets.vave_framework.get_logger")
    @patch(
        "sharkninja.apac_supply_chain.assets.vave_framework._get_current_date_folder"
    )
    def test_vave_s3_to_snowflake(
        self,
        mock_date_folder: MagicMock,
        mock_get_logger: MagicMock,
        mock_set_db: MagicMock,
        mock_log_db_info: MagicMock,
        mock_create_formats: MagicMock,
        mock_get_s3_files: MagicMock,
        mock_create_stage: MagicMock,
        mock_create_table: MagicMock,
        _mock_load_dotenv: MagicMock,
    ) -> None:
        context = _context()
        s3_resource = MagicMock(spec=s3.S3Resource)
        snowflake = MagicMock(spec=SnowflakeResource)
        connection = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            connection
        )
        mock_date_folder.return_value = "2026-03-25"
        mock_get_logger.return_value = MagicMock()
        mock_get_s3_files.side_effect = [[], ["file.csv"], ["file.csv"]]
        mock_create_table.side_effect = [
            {"files_found": 1, "files_loaded": 1},
            RuntimeError("load failed"),
        ]
        with patch.object(
            vave_framework,
            "VAVE_INGESTION_CONFIGS",
            [
                _config(config_name="skip", table_name="vave_skip"),
                _config(config_name="good", table_name="vave_good"),
                _config(config_name="bad", table_name="vave_bad"),
            ],
        ):
            _asset_fn(vave_framework.vave_s3_to_snowflake)(
                context,
                s3_resource,
                snowflake,
            )
        mock_set_db.assert_called_once()
        mock_log_db_info.assert_called_once_with(connection, context)
        mock_create_formats.assert_called_once()
        assert mock_create_stage.call_count == 2
        assert mock_create_table.call_count == 2
