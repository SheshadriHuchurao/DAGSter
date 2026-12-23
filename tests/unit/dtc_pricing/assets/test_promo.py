"""Unit tests for the module `promo`."""

import datetime
import pathlib
from types import GeneratorType, SimpleNamespace
from typing import Final
from unittest import mock

import openpyxl
import pandas as pd
import pytest

import dagster
from sharkninja.common import share_point
from sharkninja.dtc_pricing import _config, _constants, _geography
from sharkninja.dtc_pricing.assets import _extraction, promo

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_YEAR: Final = 2026
_CONFIG: Final = _config.PromoConfig(
    year=_YEAR,
    destinations=[
        _config.Destination.SHARE_POINT,
        _config.Destination.SNOWFLAKE,
    ],
)


def test_build_price_spans_merges_consecutive_dates() -> None:
    """The price span builder should collapse contiguous runs and drop bad data."""

    df_long = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 4),
                _extraction.NET_PRICE: 12.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 5),
                _extraction.NET_PRICE: 12.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 3),
                _extraction.NET_PRICE: None,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 6),
                _extraction.NET_PRICE: 20.0,
                _extraction.IS_BLUE: True,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU2",
                _constants.SITE_SKU: "SKU2Z",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 5.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU2",
                _constants.SITE_SKU: "SKU2Z",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 5.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: True,
            },
        ]
    )

    result = promo._build_price_spans_sans_some(df_long)

    expected = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                promo._NEW_PRICE_USD: 10.0,
                promo._ONLINE_FROM: datetime.date(_YEAR, 1, 1),
                promo._ONLINE_TO: datetime.date(_YEAR, 1, 2),
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                promo._NEW_PRICE_USD: 12.0,
                promo._ONLINE_FROM: datetime.date(_YEAR, 1, 4),
                promo._ONLINE_TO: datetime.date(_YEAR, 1, 5),
            },
            {
                _constants.SKU: "SKU2",
                _constants.SITE_SKU: "SKU2Z",
                promo._NEW_PRICE_USD: 5.0,
                promo._ONLINE_FROM: datetime.date(_YEAR, 1, 1),
                promo._ONLINE_TO: datetime.date(_YEAR, 1, 1),
            },
        ],
        columns=list(promo._COLUMN_NAMES),
    )

    pd.testing.assert_frame_equal(result, expected)


def test_price_spans_for_site_sku_handles_price_changes_and_gaps() -> None:
    """_price_spans_for_site_sku should react to gaps and price changes."""

    group = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 5),
                _extraction.NET_PRICE: 12,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 10,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 3),
                _extraction.NET_PRICE: 12,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 10,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 4),
                _extraction.NET_PRICE: 15,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 6),
                _extraction.NET_PRICE: 12,
            },
        ]
    )

    spans = promo._build_price_spans_for_site_sku("SKU1A", group)

    assert spans == [
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            promo._NEW_PRICE_USD: 10,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 1),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 2),
        },
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            promo._NEW_PRICE_USD: 12,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 3),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 3),
        },
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            promo._NEW_PRICE_USD: 15,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 4),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 4),
        },
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            promo._NEW_PRICE_USD: 12,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 5),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 6),
        },
    ]


def test_color_price_spans_for_site_sku_respects_color_changes() -> None:
    """Color-aware span builder should split spans when color changes."""
    color_one = openpyxl.styles.Color(rgb="FFFFFFFF")
    color_two = openpyxl.styles.Color(rgb="00000000")

    group = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 10,
                _extraction.IS_BLUE: False,
                _extraction.COLOR: color_one,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 10,
                _extraction.IS_BLUE: True,
                _extraction.COLOR: color_two,
            },
            {
                _constants.SKU: "SKU1",
                _extraction.DATE: datetime.date(_YEAR, 1, 3),
                _extraction.NET_PRICE: 10,
                _extraction.IS_BLUE: True,
                _extraction.COLOR: color_two,
            },
        ]
    )

    spans = promo._build_color_price_spans_for_site_sku("SKU1A", group)

    assert spans == [
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            _extraction.NET_PRICE: 10,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 1),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 1),
            _extraction.IS_BLUE: False,
            _extraction.COLOR: color_one,
        },
        {
            _constants.SKU: "SKU1",
            _constants.SITE_SKU: "SKU1A",
            _extraction.NET_PRICE: 10,
            promo._ONLINE_FROM: datetime.date(_YEAR, 1, 2),
            promo._ONLINE_TO: datetime.date(_YEAR, 1, 3),
            _extraction.IS_BLUE: True,
            _extraction.COLOR: color_two,
        },
    ]


def test_extract_values_with_color_awareness(
    tmp_path: pathlib.Path, sample_workbook: openpyxl.Workbook
) -> None:
    """Tests the function `_extract_values_with_color_awareness`."""

    expected = (
        _extraction.Extractor(_YEAR, sample_workbook.active)
        .extract()
        .reset_index(drop=True)
    )

    file_path = tmp_path / "sample.xlsm"
    sample_workbook.save(file_path)

    extracted_values = promo._extract_values_with_color_awareness(
        _YEAR, file_path, promo._Brand.SHARK
    )
    actual = extracted_values.reset_index(drop=True)

    pd.testing.assert_frame_equal(actual, expected)


def test_create_csv_file_writes_expected_output(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`_create_csv_file` should write the price spans CSV."""

    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)

    long_df = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: f"{_YEAR}-01-01 00:00:00",
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: False,
            }
        ]
    )

    spans_df = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                promo._NEW_PRICE_USD: 10.0,
                promo._ONLINE_FROM: datetime.date(_YEAR, 1, 1),
                promo._ONLINE_TO: datetime.date(_YEAR, 1, 1),
            }
        ],
        columns=list(promo._COLUMN_NAMES),
    )

    def fake_build_price_spans(values: pd.DataFrame) -> pd.DataFrame:
        pd.testing.assert_frame_equal(values, long_df)
        return spans_df

    monkeypatch.setattr(
        promo, "_build_price_spans_sans_some", fake_build_price_spans
    )

    csv_path = promo._create_csv_file(long_df, "US", promo._Brand.SHARK)

    expected_path = tmp_path / "us_shark_nps.csv"
    assert csv_path == expected_path
    assert csv_path.exists()

    actual = pd.read_csv(csv_path)
    expected = spans_df.copy()
    expected[promo._ONLINE_FROM] = expected[promo._ONLINE_FROM].astype(str)
    expected[promo._ONLINE_TO] = expected[promo._ONLINE_TO].astype(str)

    pd.testing.assert_frame_equal(actual, expected, check_dtype=False)


def test_download_file(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the function `_download_file`."""

    tmp_dir = tmp_path / "calendar"
    tmp_dir.mkdir()
    assert _geography.UNITED_STATES.excel_file_name_template
    original_name = (
        _geography.UNITED_STATES.excel_file_name_template.substitute(
            year=_YEAR
        )
    )
    assert original_name
    expected_path = tmp_dir / original_name
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_dir)

    promo_file = mock.Mock()
    promo_file.name = original_name
    download_operation = mock.Mock()
    promo_file.download.return_value = download_operation

    documents_list = _make_mock_folders(promo_file)
    folders = (
        documents_list.drive.root.get_folders.return_value.execute_query.return_value
    )
    general_folder = share_point.get_item(folders, "General")
    general_folder_contents = (
        general_folder.get_folders.return_value.execute_query.return_value
    )

    downloaded_path = promo._download_file(
        general_folder_contents, original_name
    )

    promo_file.download.assert_called_once()
    local_file = promo_file.download.call_args.args[0]
    assert local_file.name == str(expected_path)
    download_operation.execute_query.assert_called_once_with()
    assert downloaded_path == expected_path
    assert expected_path.exists()


def test_upload_file(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the function `_upload_file`."""

    file_path = tmp_path / "pricebook.csv"
    file_path.write_text("sample", encoding="utf-8")

    general_contents = object()

    upload_execute_calls: list[bool] = []

    class DummyUploadResult:
        """Tracks whether execute_query was invoked."""

        def execute_query(self) -> "DummyUploadResult":
            """Marks that `execute_query` was called."""
            upload_execute_calls.append(True)
            return self

    class DummyFolder:
        """Captures uploaded paths."""

        def __init__(self) -> None:
            self.uploaded_paths: list[pathlib.Path] = []

        def upload_file(self, path: pathlib.Path) -> DummyUploadResult:
            """Records the uploaded path."""
            self.uploaded_paths.append(path)
            return DummyUploadResult()

    folder = DummyFolder()

    def fake_get_item(collection: object, name: str) -> DummyFolder:
        assert collection is general_contents
        assert name == "SFCC Pricebooks"
        return folder

    monkeypatch.setattr(promo.share_point, "get_item", fake_get_item)

    monkeypatch.setattr(
        promo.timestamp_utils,
        "get_current_time_utc",
        lambda: datetime.datetime(
            _YEAR,
            2,
            3,
            4,
            5,
            6,
            tzinfo=datetime.timezone.utc,
        ),
    )

    context = dagster.build_asset_context()
    promo._upload_file_to_share_point(context.log, general_contents, file_path)

    expected_new_path = tmp_path / f"pricebook_{_YEAR}-02-03T040506Z.csv"

    assert expected_new_path.exists()
    assert folder.uploaded_paths == [expected_new_path]
    assert upload_execute_calls == [True]


def test_price_books_sftp() -> None:
    """Tests the asset `price_books_sftp`."""

    context = dagster.build_asset_context()
    file_path = pathlib.Path("/tmp/book.xml")
    dtc_na_sftp_resource = mock.Mock()
    sftp_client = mock.Mock()
    dtc_na_sftp_resource.get_client.return_value = sftp_client

    promo.price_books_sftp(context, dtc_na_sftp_resource, file_path)

    expected_remote = pathlib.Path("/") / promo._SFTP_DIR / file_path.name
    sftp_client.put.assert_called_once_with(
        str(file_path), str(expected_remote)
    )


def test_create_error_file_writes_message(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`_create_error_file` should write the error message to disk."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)

    error = _extraction.DuplicateSiteSKUError("Duplicated")
    error_path = promo._create_error_file(error, "US", promo._Brand.NINJA)

    assert error_path == tmp_path / "us_ninja_nps_error.txt"
    assert error_path.read_text(encoding="utf-8") == "Duplicated"


def test_dtc_pricing_promo_share_point_creates_csvs(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tests the asset `dtc_pricing_promo_share_point`."""
    fixtures = _set_up_dtc_pricing_promo_share_point_test(
        tmp_path, monkeypatch
    )

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_share_point(
        context, _CONFIG, fixtures.share_point_resource, fixtures.df_mapping
    )
    assert isinstance(generator, GeneratorType)
    output = next(generator)

    assert fixtures.share_point_resource.get_general_folder_contents.called
    assert output.value == fixtures.created_paths_by_country
    assert fixtures.uploaded_paths == [
        path
        for country in promo._COUNTRIES
        for path in fixtures.created_paths_by_country[country]
    ]


def test_dtc_pricing_promo_share_point_skips_output_on_duplicates(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`dtc_pricing_promo_share_point` should skip output on duplicates."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)

    def fake_create_csv(
        data_frame: pd.DataFrame, country_code: str, brand: promo._Brand
    ) -> pathlib.Path:
        assert isinstance(data_frame, pd.DataFrame)
        assert country_code == "US"
        path = tmp_path / f"{country_code}_{brand.value}.csv"
        path.write_text("ok", encoding="utf-8")
        return path

    def fake_create_error(
        error: _extraction.DuplicateSiteSKUError,
        country_code: str,
        brand: promo._Brand,
    ) -> pathlib.Path:
        assert str(error) == "duplicate"
        path = tmp_path / f"{country_code}_{brand.value}_error.txt"
        path.write_text("dup", encoding="utf-8")
        return path

    uploaded_paths: list[pathlib.Path] = []

    def fake_upload(
        _: object, folder_contents: object, path: pathlib.Path
    ) -> None:
        assert folder_contents is general_contents
        uploaded_paths.append(path)

    monkeypatch.setattr(promo, "_create_csv_file", fake_create_csv)
    monkeypatch.setattr(promo, "_create_error_file", fake_create_error)
    monkeypatch.setattr(promo, "_upload_file_to_share_point", fake_upload)

    general_contents = object()
    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = (
        general_contents
    )

    df_mapping = {
        _geography.UNITED_STATES: {
            promo._Brand.SHARK: _extraction.DuplicateSiteSKUError("duplicate"),
            promo._Brand.NINJA: pd.DataFrame({"sku": ["abc"]}),
        }
    }

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_share_point(
        context, _CONFIG, share_point_resource, df_mapping
    )
    assert isinstance(generator, GeneratorType)

    with pytest.raises(StopIteration):
        next(generator)

    assert uploaded_paths == [
        tmp_path / "US_shark_error.txt",
        tmp_path / "US_ninja.csv",
    ]


def test_dtc_pricing_promo_gzipped_writes_expected_file(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`dtc_pricing_promo_gzipped` should emit a gzipped CSV."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    gzipped_path = tmp_path / promo._DATA_SET_DEF.path.name
    monkeypatch.setattr(promo, "_GZIPPED_FILE_PATH", gzipped_path)

    color_one = openpyxl.styles.Color(rgb="FFFFFFFF")

    df = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: False,
                _extraction.COLOR: color_one,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: False,
                _extraction.COLOR: color_one,
            },
        ]
    )

    df_mapping = {
        _geography.UNITED_STATES: {
            promo._Brand.SHARK: df,
            promo._Brand.NINJA: df.copy(),
        }
    }

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_gzipped(context, _CONFIG, df_mapping)
    assert isinstance(generator, GeneratorType)
    output = next(generator)

    assert output.value == gzipped_path
    assert gzipped_path.exists()

    actual = pd.read_csv(gzipped_path, compression="gzip")

    assert list(actual.columns) == [
        _constants.SKU,
        _constants.SITE_SKU,
        promo._common.COUNTRY,
        promo._common.CURRENCY_CODE,
        promo._ONLINE_FROM,
        promo._ONLINE_TO,
        _extraction.NET_PRICE,
        _extraction.IS_BLUE,
        promo._COLOR_TYPE,
        promo._COLOR_RGB,
        promo._COLOR_THEME,
        promo._COLOR_TINT,
    ]

    assert set(actual[promo._common.COUNTRY]) == {"US"}
    assert set(actual[promo._common.CURRENCY_CODE]) == {"USD"}
    assert set(actual[promo._COLOR_TYPE]) == {"rgb"}
    assert set(actual[promo._COLOR_RGB]) == {"FFFFFFFF"}


def test_dtc_pricing_promo_gzipped_skips_on_duplicate(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`dtc_pricing_promo_gzipped` should not emit output on duplicates."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    gzipped_path = tmp_path / promo._DATA_SET_DEF.path.name
    monkeypatch.setattr(promo, "_GZIPPED_FILE_PATH", gzipped_path)

    df_mapping = {
        _geography.UNITED_STATES: {
            promo._Brand.SHARK: _extraction.DuplicateSiteSKUError("duplicate")
        }
    }

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_gzipped(context, _CONFIG, df_mapping)
    assert isinstance(generator, GeneratorType)

    with pytest.raises(StopIteration):
        next(generator)

    assert not gzipped_path.exists()


def test_dtc_pricing_promo_data_frames_collects_brands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`dtc_pricing_promo_data_frames` should map countries to brand frames."""
    general_contents = object()
    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = (
        general_contents
    )

    downloaded_path = pathlib.Path("/tmp/excel.xlsm")

    def fake_download(folder_contents: object, file_name: str) -> pathlib.Path:
        assert folder_contents is general_contents
        assert file_name == f"CY{_YEAR}-DTC-Promo-Calendar.xlsm"
        return downloaded_path

    shark_df = pd.DataFrame({"sku": ["abc"]})
    duplicate_error = _extraction.DuplicateSiteSKUError("duplicate")

    def fake_extract(
        year: int, path: pathlib.Path, brand: promo._Brand
    ) -> pd.DataFrame:
        assert year == _YEAR
        assert path == downloaded_path
        if brand is promo._Brand.SHARK:
            return shark_df
        raise duplicate_error

    monkeypatch.setattr(promo, "_download_file", fake_download)
    monkeypatch.setattr(
        promo, "_extract_values_with_color_awareness", fake_extract
    )

    context = dagster.build_asset_context()
    mapping = promo.dtc_pricing_promo_data_frames(
        context, _CONFIG, share_point_resource
    )
    assert isinstance(mapping, dict)

    country_mapping = mapping[_geography.UNITED_STATES]
    assert country_mapping[promo._Brand.SHARK] is shark_df
    assert country_mapping[promo._Brand.NINJA] is duplicate_error


def test_dtc_pricing_promo_data_frames_raises_without_excel_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`dtc_pricing_promo_data_frames` should require an Excel file name."""
    monkeypatch.setattr(promo, "_COUNTRIES", (_geography.CANADA,))

    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = object()

    context = dagster.build_asset_context()
    with pytest.raises(ValueError, match="No Excel file name"):
        promo.dtc_pricing_promo_data_frames(
            context, _CONFIG, share_point_resource
        )


def test_dtc_pricing_promo_share_point_raises_on_unexpected_value(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`dtc_pricing_promo_share_point` should reject unexpected mapping values."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)

    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = object()

    df_mapping = {_geography.UNITED_STATES: {promo._Brand.SHARK: 123}}

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_share_point(
        context, _CONFIG, share_point_resource, df_mapping
    )
    assert isinstance(generator, GeneratorType)

    with pytest.raises(TypeError, match="DuplicateSiteSKUError"):
        next(generator)


def test_dtc_pricing_promo_share_point_raises_on_non_path(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`dtc_pricing_promo_share_point` should reject non-`Path` file values."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)
    monkeypatch.setattr(promo, "_create_csv_file", lambda *_: "not-a-path")

    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = object()

    df_mapping = {
        _geography.UNITED_STATES: {
            promo._Brand.SHARK: pd.DataFrame({"sku": ["abc"]})
        }
    }

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_share_point(
        context, _CONFIG, share_point_resource, df_mapping
    )
    assert isinstance(generator, GeneratorType)

    with pytest.raises(TypeError, match="pathlib.Path"):
        next(generator)


def test_price_books_local(monkeypatch: pytest.MonkeyPatch) -> None:
    """`price_books_local` should build the price-books file."""
    expected_path = pathlib.Path("/tmp/price_books.xml")
    file_path_mapping = {_geography.UNITED_STATES: [pathlib.Path("/tmp/a")]}

    def fake_build(tmp_dir: pathlib.Path, mapping: dict) -> pathlib.Path:
        assert tmp_dir == _constants.TMP_DIR
        assert mapping == file_path_mapping
        return expected_path

    monkeypatch.setattr(promo._price_books, "build", fake_build)

    assert promo.price_books_local(file_path_mapping) == expected_path


def test_dtc_pricing_promo_gzipped_raises_on_unexpected_value() -> None:
    """`dtc_pricing_promo_gzipped` should reject unexpected mapping values."""
    df_mapping = {_geography.UNITED_STATES: {promo._Brand.SHARK: 123}}

    context = dagster.build_asset_context()
    generator = promo.dtc_pricing_promo_gzipped(context, _CONFIG, df_mapping)
    assert isinstance(generator, GeneratorType)

    with pytest.raises(TypeError, match="DuplicateSiteSKUError"):
        next(generator)


def test_dtc_pricing_promo_share_point_skips_without_destination() -> None:
    """`dtc_pricing_promo_share_point` skips uploads when SharePoint is absent."""
    config = _config.PromoConfig(
        year=_YEAR, destinations=[_config.Destination.SNOWFLAKE]
    )
    context = dagster.build_asset_context()
    share_point_resource = mock.Mock()
    df_mapping: dict = {}

    with mock.patch.object(context.log, "info") as mock_info:
        generator = promo.dtc_pricing_promo_share_point(
            context, config, share_point_resource, df_mapping
        )
        assert isinstance(generator, GeneratorType)

        with pytest.raises(StopIteration):
            next(generator)

    mock_info.assert_called_once_with(
        "SharePoint is not in the destinations list in the config, so the"
        " price spans will not be uploaded to the SharePoint folder."
    )
    assert not share_point_resource.get_general_folder_contents.called


def test_dtc_pricing_promo_gzipped_skips_without_destination() -> None:
    """`dtc_pricing_promo_gzipped` skips uploads when Snowflake is absent."""
    config = _config.PromoConfig(
        year=_YEAR, destinations=[_config.Destination.SHARE_POINT]
    )
    context = dagster.build_asset_context()
    df_mapping: dict = {}

    with mock.patch.object(context.log, "info") as mock_info:
        generator = promo.dtc_pricing_promo_gzipped(
            context, config, df_mapping
        )
        assert isinstance(generator, GeneratorType)

        with pytest.raises(StopIteration):
            next(generator)

    mock_info.assert_called_once_with(
        "Snowflake is not in the destinations list in the config, so the"
        " price spans will not be uploaded to the Snowflake database."
    )


def test_dtc_pricing_promo_in_s3_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`dtc_pricing_promo_in_s3_bucket` should upload the gzipped file."""
    s3_resource = mock.Mock()
    gzipped_file_path = pathlib.Path("/tmp/promo.csv.gz")
    upload_calls: list[tuple] = []

    def fake_upload(
        resource: object, data_set_def: object, file_path: pathlib.Path
    ) -> None:
        upload_calls.append((resource, data_set_def, file_path))

    monkeypatch.setattr(promo.utils, "upload_file_to_s3", fake_upload)

    promo.dtc_pricing_promo_in_s3_bucket(s3_resource, gzipped_file_path)

    assert upload_calls == [
        (s3_resource, promo._DATA_SET_DEF, gzipped_file_path)
    ]


def test_dtc_pricing_promo_snowflake_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`dtc_pricing_promo_snowflake_table` should copy data into Snowflake."""
    s3_resource = mock.Mock()
    snowflake = mock.Mock()
    copy_calls: list[tuple] = []

    def fake_copy(
        context: object,
        resource: object,
        snowflake_resource: object,
        data_set_def: object,
    ) -> None:
        copy_calls.append(
            (context, resource, snowflake_resource, data_set_def)
        )

    monkeypatch.setattr(promo._common, "copy_into_snowflake_table", fake_copy)

    context = dagster.build_asset_context()
    promo.dtc_pricing_promo_snowflake_table(context, s3_resource, snowflake)

    assert copy_calls == [
        (context, s3_resource, snowflake, promo._DATA_SET_DEF)
    ]


def _set_up_dtc_pricing_promo_share_point_test(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> SimpleNamespace:
    """Sets up mocks and fixtures for `dtc_pricing_promo_share_point` tests."""
    monkeypatch.setattr(_constants, "TMP_DIR", tmp_path)

    created_paths_by_country: dict[_geography.Country, list[pathlib.Path]] = {
        country: [] for country in promo._COUNTRIES
    }
    uploaded_paths: list[pathlib.Path] = []
    countries_by_code = {country.code: country for country in promo._COUNTRIES}
    df_mapping = {
        country: {
            brand: pd.DataFrame({"sku": [f"{country.code}-{brand.value}"]})
            for brand in promo._Brand
        }
        for country in promo._COUNTRIES
    }

    def fake_create(
        data_frame: pd.DataFrame, country_code: str, brand: promo._Brand
    ) -> pathlib.Path:
        assert country_code in countries_by_code
        country = countries_by_code[country_code]
        assert data_frame.equals(df_mapping[country][brand])
        csv_path = tmp_path / f"{country.code}_{brand.value}.csv"
        csv_path.write_text(f"{country.code}:{brand.value}", encoding="utf-8")
        created_paths_by_country[country].append(csv_path)
        return csv_path

    general_contents = object()

    def fake_upload(
        _: object, folder_contents: object, path: pathlib.Path
    ) -> None:
        assert folder_contents is general_contents
        uploaded_paths.append(path)

    monkeypatch.setattr(promo, "_create_csv_file", fake_create)
    monkeypatch.setattr(promo, "_upload_file_to_share_point", fake_upload)

    share_point_resource = mock.Mock()
    share_point_resource.get_general_folder_contents.return_value = (
        general_contents
    )

    return SimpleNamespace(
        created_paths_by_country=created_paths_by_country,
        df_mapping=df_mapping,
        uploaded_paths=uploaded_paths,
        share_point_resource=share_point_resource,
    )


def _make_mock_folders(mock_promo_file: mock.Mock) -> mock.Mock:
    assortment_folder = mock.Mock()
    assortment_folder.name = "Assortment and Promo"
    assortment_folder.get_files.return_value.execute_query.return_value = [
        mock_promo_file
    ]

    general_folder = mock.Mock()
    general_folder.name = "General"
    general_folder.get_folders.return_value.execute_query.return_value = [
        assortment_folder
    ]

    documents_list = mock.Mock()
    documents_list.drive = mock.Mock()
    documents_list.drive.root = mock.Mock()
    documents_list.drive.root.get_folders.return_value.execute_query.return_value = [
        SimpleNamespace(name="Other"),
        general_folder,
    ]
    return documents_list
