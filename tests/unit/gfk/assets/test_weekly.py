"""In this module are tests for the module `weekly`."""

import datetime
import json
import pathlib
from typing import Any, Final, NamedTuple, cast
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.gfk import _constants as gfk_constants
from sharkninja.gfk._constants import DAGSTER_AWS_BUCKET
from sharkninja.gfk.assets import weekly
from tests.common import gfk

_FILE_PATHS: Final = (
    "DE/Brand/GFK_CUSTOMREPORT_SDA_HBMELCOSLTHERAPY_DE_EUROPRO_W19 25_BRAND.csv",
    "DE/Item/GFK_CUSTOMREPORT_SDA_HBMELCOSLTHERAPY_DE_EUROPRO_W19 25_ITEM.csv",
    "FR/Brand/GFK_CUSTOMREPORT_SDA_FR_EUROPRO_Custom Sales W_W20 25_BRAND.csv",
    "FR/Item/GFK_CUSTOMREPORT_SDA_FR_EUROPRO_Custom Sales W_W20 25_ITEM.csv",
    "UK/Brand/GFK_CUSTOMREPORT_SDA_FUSION_GB_EUROPRO_CUSTOMSALESWEEK_W20 25_BRAND.csv",
    "UK/Item/GFK_CUSTOMREPORT_SDA_FUSION_GB_EUROPRO_CUSTOMSALESWEEK_W20 25_ITEM.csv",
)
_WEEKLY_BRAND_HEADER: Final = gfk.BRAND_FILE_HEADER
_WEEKLY_BRAND_ROW: Final = [
    "AIR TREATMENT",
    "AIR CLEANER MONO",
    "",
    "",
    "",
    "",
    "",
    "ONLINE",
    "BEURER",
    "W44 26",
    "GREAT BRITAIN",
    "110",
    "3",
    "1.1",
    "1.6",
    "3",
]
_WEEKLY_ITEM_HEADER: Final = [
    "ReportingProductgroup",
    "Period",
    "BRAND",
    "Item",
    "SDA TOTAL TYPES",
    "ATTRIBUTE 1",
    "ATTRIBUTE 2",
    "ATTRIBUTE 3",
    "ATTRIBUTE 4",
    "ATTRIBUTE 5",
    "Country",
    "SALES VALUE <LC>",
    "SALES UNITS",
    "UNW. DIST",
    "WGT. DIST",
    "SELLING SHOPS",
]
_WEEKLY_ITEM_ROW: Final = [
    "AIR TREATMENT",
    "W44 26",
    "ABODE",
    "ADH1601",
    "DEHUMIDIFIER MONO",
    "",
    "",
    "",
    "",
    "",
    "GREAT BRITAIN",
    "1783",
    "18",
    "0.2",
    "5.6",
    "6",
]


class _DocumentsInCsvCase(NamedTuple):
    """Test inputs grouped to keep the shared helper lint-friendly."""

    filenames: list[str]
    report_document_map: dict[int, int]
    timestamp: datetime.datetime
    expected_checksum: str
    selected_weeks_by_region: dict[str, str] | None = None


# It is fine for tests to access protected members.
# pylint: disable=protected-access


def make_mock_response(
    json_data: Any, status_code: int = weekly._HTTP_OK
) -> mock.Mock:
    """Creates a mock API response."""
    mock_resp = mock.Mock()
    mock_resp.status_code = status_code
    mock_resp.json.return_value = json_data
    return mock_resp


def test_report_descriptions() -> None:
    """Tests the asset `report_descriptions`."""
    # Page 1 contains data; page 2 is an empty successful page which ends pagination.
    report_descriptions_page_1 = _get_unfiltered_report_descriptions()
    mock_startrack_portal = mock.MagicMock()
    # The asset should request page 1, then increment to page 2.
    mock_startrack_portal.get.side_effect = [
        make_mock_response(report_descriptions_page_1),
        make_mock_response([], status_code=weekly._HTTP_OK),
    ]

    context = dagster.build_asset_context()
    result = weekly.report_descriptions(context, mock_startrack_portal)

    # Verify pagination increments the page query parameter.
    mock_startrack_portal.get.assert_has_calls(
        [
            mock.call("?publishedSinceDaysOffset=21&page=1&pageSize=100"),
            mock.call("?publishedSinceDaysOffset=21&page=2&pageSize=100"),
        ]
    )

    # Only the favorite weekly reports from page 1 should be returned.
    assert isinstance(result, list)
    assert len(result) == 3
    for description in result:
        assert isinstance(description, dict)
        assert description["isFavorite"] is True
        period_name = description["periodName"]
        assert len(period_name) == 6
        assert period_name.startswith("W")
        assert period_name.endswith(" 25")


def test_report_descriptions_stops_on_page_2_bad_request() -> None:
    """Tests that a later 400 response ends pagination."""
    report_descriptions_page_1 = _get_unfiltered_report_descriptions()
    mock_startrack_portal = mock.MagicMock()
    mock_startrack_portal.get.side_effect = [
        make_mock_response(report_descriptions_page_1),
        make_mock_response(
            {"message": "Bad Request"},
            status_code=weekly._HTTP_BAD_REQUEST,
        ),
    ]

    context = dagster.build_asset_context()
    result = weekly.report_descriptions(context, mock_startrack_portal)

    mock_startrack_portal.get.assert_has_calls(
        [
            mock.call("?publishedSinceDaysOffset=21&page=1&pageSize=100"),
            mock.call("?publishedSinceDaysOffset=21&page=2&pageSize=100"),
        ]
    )
    assert isinstance(result, list)
    assert len(result) == 3


def test_report_descriptions_raises_on_non_200() -> None:
    """Tests that non-200 responses fail report_descriptions."""
    mock_startrack_portal = mock.MagicMock()
    # A non-200 on the first page should fail immediately.
    mock_startrack_portal.get.return_value = make_mock_response(
        [],
        status_code=500,
    )
    context = dagster.build_asset_context()
    with pytest.raises(RuntimeError, match="StarTrack returned status"):
        weekly.report_descriptions(context, mock_startrack_portal)
    # No page increment should happen when page 1 itself fails.
    mock_startrack_portal.get.assert_called_once_with(
        "?publishedSinceDaysOffset=21&page=1&pageSize=100"
    )


def test_get_latest_available_weeks_by_region() -> None:
    """Tests selecting the latest available week per region."""
    report_descriptions = _get_report_descriptions()
    assert weekly._get_latest_available_weeks_by_region(
        report_descriptions
    ) == {
        "France": "W20 25",
        "Great Britain": "W20 25",
        "Germany": "W19 25",
    }


def test_parse_week_label() -> None:
    """Tests parsing a weekly period label into sortable year/week values."""
    assert weekly._parse_week_label("W09 26") == (26, 9)


def test_documents_in_csv_fr_gb(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the asset `documents_in_csv` for FR and GB."""
    filenames = [
        "GFK_CUSTOMREPORT_SDA_FR_EUROPRO_Custom Sales W_W20 25.xlsx",
        "GFK_CUSTOMREPORT_SDA_FUSION_GB_EUROPRO_CUSTOMSALESWEEK_W20 25.xlsx",
    ]
    report_document_map = {5404010: 256544730, 5401680: 256508770}
    timestamp = datetime.datetime(2025, 5, 22)
    _materialize_documents_in_csv(
        tmp_path,
        monkeypatch,
        _DocumentsInCsvCase(
            filenames,
            report_document_map,
            timestamp,
            "0aeec4ae2dda6b4a7a35303053c67947af39c1c06c8c20966921d1115cb6fb60",
            {
                "France": "W20 25",
                "Great Britain": "W20 25",
            },
        ),
    )


def test_documents_in_csv_de(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the asset `documents_in_csv` for DE."""
    filenames = [
        "GFK_CUSTOMREPORT_SDA_HBMELCOSLTHERAPY_DE_EUROPRO_W19 25.xlsx",
    ]
    report_document_map = {5409880: 256172510}
    timestamp = datetime.datetime(2025, 5, 15)
    _materialize_documents_in_csv(
        tmp_path,
        monkeypatch,
        _DocumentsInCsvCase(
            filenames,
            report_document_map,
            timestamp,
            "bdb45353d309b9469f071948bac26c324386fc44155891ed944e7eb1a006bb71",
            {"Germany": "W19 25"},
        ),
    )


def test_documents_in_s3(tmp_path: pathlib.Path) -> None:
    """Tests the asset `documents_in_s3`."""
    paths = _create_s3_staging_files(tmp_path)
    context = dagster.build_asset_context()
    s3_resource = mock.MagicMock()
    relative_paths = weekly.documents_in_s3(
        context, s3_resource, weekly.CheckedFiles(tmp_path / "s3", [])
    )
    assert isinstance(relative_paths, list)
    assert len(relative_paths) == len(_FILE_PATHS)
    for relative_path in relative_paths:
        assert isinstance(relative_path, pathlib.Path)
        # assert str(relative_path).replace("\\", "/").startswith("GFK/weekly/")
        assert relative_path.parts[:2] == ("GFK", "weekly")

        assert relative_path.suffix == ".csv"
    s3_client = s3_resource.get_client.return_value
    assert len(s3_client.upload_file.call_args_list) == len(paths)
    for call in s3_client.upload_file.call_args_list:
        args, _ = call
        assert len(args) == 3
        for arg in args:
            assert isinstance(arg, str)
        first_arg_path = pathlib.Path(args[0])
        assert first_arg_path in paths
        assert args[1] == DAGSTER_AWS_BUCKET
        assert "Market_Data" in args[2]
        assert args[2].endswith(first_arg_path.name)


def test_documents_in_s3_fails_without_staging_dir(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a retry fails if the staged files from documents_in_csv are gone."""
    checked_files = weekly.CheckedFiles(tmp_path / "missing", [])
    with pytest.raises(RuntimeError, match="Run the job again"):
        weekly.documents_in_s3(
            dagster.build_asset_context(), mock.MagicMock(), checked_files
        )


def test_seek_and_maybe_download_logs_api_response_when_country_missing() -> (
    None
):
    """Tests logging of API response details when country cannot be inferred."""
    logger = mock.MagicMock()
    startrack_portal = mock.MagicMock()
    report_description = {
        "regionName": "Unknown",
        "periodName": "W19 25",
        "reportId": 123,
        "currentDocumentId": 456,
    }

    response = mock.MagicMock()
    response.status_code = weekly._HTTP_OK
    response.headers = {
        "Content-Disposition": (
            'attachment; filename="GFK_CUSTOMREPORT_SDA_EUROPRO_W19 25.xlsx"'
        )
    }
    startrack_portal.get.return_value = response

    downloader = weekly._DocumentDownloader(
        logger,
        startrack_portal,
        report_description,
        {"Unknown": "W19 25"},
    )

    downloader.seek_and_maybe_download(pathlib.Path())

    logger.warning.assert_any_call(
        "Country could not be determined from downloaded filename. "
        f"API response object: {report_description}"
    )


@pytest.mark.parametrize(
    ("header", "row", "output_end", "data_key"),
    [
        pytest.param(
            _WEEKLY_BRAND_HEADER,
            _WEEKLY_BRAND_ROW,
            "Brand/W44_BRAND.csv",
            "BRAND",
            id="brand",
        ),
        pytest.param(
            _WEEKLY_ITEM_HEADER,
            _WEEKLY_ITEM_ROW,
            "Item/W44_ITEM.csv",
            "ITEM",
            id="item",
        ),
        pytest.param(
            [
                "Item." if name == "Item" else name
                for name in _WEEKLY_ITEM_HEADER
            ],
            _WEEKLY_ITEM_ROW,
            "Item/W44_ITEM.csv",
            "ITEM",
            id="item_with_end_dot",
        ),
    ],
)
def test_convert_csv_to_output_writes_canonical_columns(
    tmp_path: pathlib.Path,
    header: list[str],
    row: list[str],
    output_end: str,
    data_key: str,
) -> None:
    """Tests that the conversion writes only canonical columns for a valid file."""
    output = _convert_weekly_file(tmp_path, _weekly_file_content(header, row))

    assert output == tmp_path / output_end
    written = pd.read_csv(output, dtype=str, keep_default_na=False)
    assert (
        list(written.columns)
        == gfk_constants.WEEKLY_CSV_CANONICAL_COLUMNS[data_key]
    )
    assert written.loc[0, "week"] == "W44 26"


def test_convert_csv_to_output_matches_header_variants(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that header case, spacing and end dots do not cause a failure."""
    header = [
        {"SALES UNITS": "SALES UNITS.", "BRAND": "Brand"}.get(name, name)
        for name in _WEEKLY_BRAND_HEADER
    ]

    output = _convert_weekly_file(
        tmp_path, _weekly_file_content(header, _WEEKLY_BRAND_ROW)
    )

    written = pd.read_csv(output, dtype=str, keep_default_na=False)
    assert written.loc[0, ["brand", "sales_units"]].tolist() == ["BEURER", "3"]


def test_convert_csv_to_output_decodes_cp1252(tmp_path: pathlib.Path) -> None:
    """Tests that a cp1252 weekly file keeps characters such as ’."""
    row = [
        "ELITE MODEL’S" if value == "BEURER" else value
        for value in _WEEKLY_BRAND_ROW
    ]

    output = _convert_weekly_file(
        tmp_path, _weekly_file_content(_WEEKLY_BRAND_HEADER, row)
    )

    written = pd.read_csv(output, dtype=str, keep_default_na=False)
    assert written.loc[0, "brand"] == "ELITE MODEL’S"


@pytest.mark.parametrize(
    ("header", "row", "expected_error"),
    [
        pytest.param(
            [
                "MANUFACTURER" if name == "BRAND" else name
                for name in _WEEKLY_BRAND_HEADER
            ],
            _WEEKLY_BRAND_ROW,
            "Weekly file W44.csv does not match the expected schema. "
            "Missing weekly columns for BRAND: ['brand']. "
            "Unexpected weekly columns for BRAND: ['MANUFACTURER']",
            id="renamed_header",
        ),
        pytest.param(
            _WEEKLY_BRAND_HEADER,
            [
                "" if value == "W44 26" else value
                for value in _WEEKLY_BRAND_ROW
            ],
            "Weekly file W44.csv has values that are not valid. "
            "1 of 1 rows have no value for week",
            id="blank_week",
        ),
        pytest.param(
            _WEEKLY_BRAND_HEADER,
            [
                "" if value == "GREAT BRITAIN" else value
                for value in _WEEKLY_BRAND_ROW
            ],
            "Weekly file W44.csv has values that are not valid. "
            "1 of 1 rows have no value for country",
            id="blank_country",
        ),
        pytest.param(
            _WEEKLY_BRAND_HEADER,
            [
                "2026-44" if value == "W44 26" else value
                for value in _WEEKLY_BRAND_ROW
            ],
            "Weekly file W44.csv has values that are not valid. "
            "1 of 1 rows have a week that is not like 'W44 26' "
            "(e.g. '2026-44')",
            id="bad_week",
        ),
    ],
)
def test_convert_csv_to_output_raises_on_bad_file(
    tmp_path: pathlib.Path,
    header: list[str],
    row: list[str],
    expected_error: str,
) -> None:
    """Tests that a bad weekly file fails and writes no output file."""
    with pytest.raises(ValueError) as error:
        _convert_weekly_file(tmp_path, _weekly_file_content(header, row))

    assert str(error.value) == expected_error
    assert not list(tmp_path.rglob("*_BRAND.csv"))


def test_documents_in_csv_skips_bad_country(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that the asset skips a bad file and continues with other countries."""
    monkeypatch.setattr(weekly, "_get_output_dir", lambda: tmp_path)
    monkeypatch.setattr(
        weekly, "_get_current_time", lambda: datetime.datetime(2026, 11, 2)
    )
    bad_header = [
        "MANUFACTURER" if name == "BRAND" else name
        for name in _WEEKLY_BRAND_HEADER
    ]
    files = {
        "Germany": (
            "GFK_DE_W44 26.csv",
            _weekly_file_content(_WEEKLY_BRAND_HEADER, _WEEKLY_BRAND_ROW),
        ),
        "Great Britain": (
            "GFK_GB_W44 26.csv",
            _weekly_file_content(bad_header, _WEEKLY_BRAND_ROW),
        ),
    }
    descriptions = [
        {
            "regionName": region,
            "periodName": "W44 26",
            "reportId": report_id,
            "currentDocumentId": report_id * 10,
        }
        for report_id, region in enumerate(files, start=1)
    ]
    startrack_portal = mock.MagicMock()
    startrack_portal.get.side_effect = [
        _make_file_response(file_name, content)
        for file_name, content in files.values()
    ]
    stale_file = tmp_path / "s3/GFK/weekly/UK/Brand/W43_BRAND.csv"
    stale_file.parent.mkdir(parents=True)
    stale_file.touch()

    context = dagster.build_asset_context()
    checked_files = cast(
        weekly.CheckedFiles,
        weekly.documents_in_csv(context, startrack_portal, descriptions),
    )
    failures = checked_files.failures

    assert len(failures) == 1
    assert failures[0].startswith("Great Britain report 2: Weekly file ")
    assert "Missing weekly columns for BRAND: ['brand']" in failures[0]
    run_dir = tmp_path / "s3" / context.run_id
    assert checked_files.staging_dir == run_dir
    s3_files = sorted(
        path.relative_to(run_dir).as_posix()
        for path in run_dir.rglob("*")
        if path.is_file()
    )
    assert s3_files == ["GFK/weekly/DE/Brand/GFK_DE_W44 26_BRAND.csv"]


@pytest.mark.parametrize(
    ("failures", "expected_error"),
    [
        pytest.param([], None, id="no_failures"),
        pytest.param(
            ["Great Britain report 2: bad file"],
            "1 weekly files failed the checks and were not loaded: "
            "Great Britain report 2: bad file",
            id="one_failure",
        ),
    ],
)
def test_item_table_raises_after_load_on_failures(
    failures: list[str], expected_error: str | None
) -> None:
    """Tests that item_table loads first and then fails for bad files."""
    with mock.patch(
        "sharkninja.gfk._snowflake.Client"
    ) as mock_client_cls, mock.patch(
        "sharkninja.gfk.assets.weekly._common.log_row_count"
    ):
        if expected_error is None:
            weekly.item_table(
                dagster.build_asset_context(),
                mock.MagicMock(),
                [pathlib.Path("GFK/weekly/UK/Item/W44_ITEM.csv")],
                weekly.CheckedFiles(pathlib.Path(), failures),
            )
        else:
            with pytest.raises(RuntimeError) as error:
                weekly.item_table(
                    dagster.build_asset_context(),
                    mock.MagicMock(),
                    [pathlib.Path("GFK/weekly/UK/Item/W44_ITEM.csv")],
                    weekly.CheckedFiles(pathlib.Path(), failures),
                )
            assert str(error.value) == expected_error

        mock_client_cls.return_value.copy_into_table.assert_called_once()


def _materialize_documents_in_csv(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    test_case: _DocumentsInCsvCase,
) -> None:
    """Materializes the asset `documents_in_csv`."""

    # Prevents parallel tests from racing over shared generated CSV files.
    monkeypatch.setattr(weekly, "_get_output_dir", lambda: tmp_path)
    context = dagster.build_asset_context()
    report_descriptions = _get_report_descriptions(
        test_case.selected_weeks_by_region
    )
    data_dir = _get_data_dir()
    mock_startrack_portal = mock.MagicMock()
    mock_get_responses = [
        mock.MagicMock() for _ in range(len(test_case.filenames))
    ]
    for i, filename in enumerate(test_case.filenames):
        response = mock_get_responses[i]
        response.status_code = weekly._HTTP_OK
        response.headers = {
            "Content-Disposition": f'attachment; filename="{filename}"; '
            f"filename*=UTF-8''{filename.replace(' ', '%20')}"
        }
        file_path = data_dir / filename
        response.iter_content = lambda chunk_size, fp=file_path: [
            fp.read_bytes()
        ]
    mock_startrack_portal.get.side_effect = mock_get_responses
    with mock.patch(
        "sharkninja.gfk.assets.weekly._get_current_time",
        return_value=test_case.timestamp,
    ) as mock_get_current_time:
        weekly.documents_in_csv(
            context,
            mock_startrack_portal,
            report_descriptions,
        )
    mock_get_current_time.assert_called_once_with()
    mock_startrack_portal.get.assert_has_calls(
        _make_expected_calls(test_case.report_document_map)
    )
    gfk.assert_csv_files_have_expected_checksum(
        test_case.expected_checksum, context.run_id
    )


def _create_s3_staging_files(tmp_path: pathlib.Path) -> list[pathlib.Path]:
    """Creates isolated weekly CSV files in a pytest temp directory."""
    s3_destined_dir = tmp_path / "s3"
    path_start = s3_destined_dir / "GFK/weekly"
    paths = []
    for path_end in _FILE_PATHS:
        path = path_start / path_end
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
        paths.append(path)
    return paths


def _get_report_descriptions(
    selected_weeks_by_region: dict[str, str] | None = None,
) -> list[dict]:
    """Gets filtered report descriptions, optionally scoped by region/week."""
    unfiltered_report_descriptions = _get_unfiltered_report_descriptions()
    report_description_api_response = mock.MagicMock()
    report_description_api_response.json.return_value = (
        unfiltered_report_descriptions
    )
    report_descriptions = weekly._filter_weekly_favorited_reports(
        report_description_api_response
    )
    if selected_weeks_by_region is None:
        return report_descriptions
    return [
        description
        for description in report_descriptions
        if selected_weeks_by_region.get(str(description["regionName"]))
        == description["periodName"]
    ]


def _get_unfiltered_report_descriptions() -> list[dict[str, Any]]:
    """Gets a partial report-descriptions response from the Startrack API."""
    data_dir = _get_data_dir()
    path = data_dir / "report_descriptions.json"
    contents = path.read_text()
    return cast(list[dict[str, Any]], json.loads(contents))


def _get_data_dir() -> pathlib.Path:
    """Gets the data directory."""
    return pathlib.Path(__file__).parent / "data"


def _make_expected_calls(
    report_document_map: dict[int, int],
) -> list[mock._Call]:
    """Builds expected mock get calls for downloads."""
    return [
        *[
            mock.call(
                f"/{report_id}/{document_id}/file",
                stream=True,
            )
            for report_id, document_id in report_document_map.items()
        ],
    ]


def test_brand_table_runs_alter_before_copy_into() -> None:
    """Verifies the ALTER TABLE migration runs after create and before COPY INTO."""
    context = dagster.build_asset_context()

    mock_snowflake_resource = mock.MagicMock()
    mock_s3_resource = mock.MagicMock()

    with mock.patch(
        "sharkninja.gfk._snowflake.Client"
    ) as mock_client_cls, mock.patch(
        "sharkninja.gfk.assets.weekly._common.log_row_count"
    ):
        mock_client = mock_client_cls.return_value
        documents = [pathlib.Path("GFK/weekly/UK/Brand/W30_BRAND.csv")]

        weekly.brand_table(
            context, mock_snowflake_resource, mock_s3_resource, documents
        )

        mock_client.create_table_declare_schema.assert_called_once_with(
            "brands_weekly_revised"
        )
        mock_client.execute_domain_script.assert_called_once_with(
            "alter_table_brands_weekly_revised_drop_not_null"
        )

        # Verify ordering: alter is called before copy_into_table
        call_order = [
            call[0]
            for call in mock_client.method_calls
            if call[0]
            in (
                "create_table_declare_schema",
                "execute_domain_script",
                "copy_into_table",
            )
        ]
        assert call_order == [
            "create_table_declare_schema",
            "execute_domain_script",
            "copy_into_table",
        ]


def test_convert_and_cleanup_removes_workbook_outputs_on_failure(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests that a failed workbook leaves no output file for S3."""
    workbook = tmp_path / "GB_W44.xlsx"
    workbook.touch()
    brand_output = tmp_path / "Brand/GB_W44_BRAND.csv"

    def convert_brand(*_args: Any) -> None:
        brand_output.parent.mkdir()
        brand_output.touch()

    def convert_sku(*_args: Any) -> None:
        raise ValueError("bad SKU sheet")

    monkeypatch.setattr(weekly, "_convert_brand_level_to_csv", convert_brand)
    monkeypatch.setattr(weekly, "_convert_sku_level_to_csv", convert_sku)
    downloader = weekly._DocumentDownloader(
        mock.MagicMock(), mock.MagicMock(), {}, {}
    )

    with pytest.raises(ValueError, match="bad SKU sheet"):
        downloader._convert_and_cleanup(
            workbook, weekly._COUNTRY_SPECIFICS["GB"], tmp_path, workbook.name
        )

    assert not workbook.exists()
    assert not brand_output.exists()


def _weekly_file_content(header: list[str], row: list[str]) -> bytes:
    """Returns a weekly file in the StarTrack format: quoted, tab-delimited."""
    lines = [
        "\t".join(f'"{value}"' for value in values) for values in (header, row)
    ]
    return ("\r\n".join(lines) + "\r\n").encode("cp1252")


def _convert_weekly_file(
    tmp_path: pathlib.Path, content: bytes
) -> pathlib.Path:
    """Converts a weekly file and returns the path of the output file."""
    raw_path = tmp_path / "W44.csv"
    raw_path.write_bytes(content)
    weekly._convert_csv_to_output(
        raw_path, tmp_path, raw_path.name, mock.MagicMock()
    )
    (output,) = [
        path
        for path in tmp_path.rglob("*.csv")
        if path.name.endswith(("_BRAND.csv", "_ITEM.csv"))
    ]
    return output


def _make_file_response(file_name: str, content: bytes) -> mock.MagicMock:
    """Returns a mock StarTrack response for a weekly file download."""
    response = mock.MagicMock()
    response.status_code = weekly._HTTP_OK
    response.headers = {
        "Content-Disposition": f'attachment; filename="{file_name}"'
    }
    response.iter_content.return_value = [content]
    return response
