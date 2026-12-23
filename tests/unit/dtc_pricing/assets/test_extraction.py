"""Unit tests for the module `_extraction`."""

import datetime
from typing import Final

import openpyxl
import pandas as pd
import pytest

from sharkninja.dtc_pricing import _constants
from sharkninja.dtc_pricing.assets import _extraction

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_YEAR: Final = 2026


def test_parse_price() -> None:
    """Tests the function `_parse_price`."""
    assert _extraction._parse_price(None) is None
    assert _extraction._parse_price(float("nan")) is None
    assert _extraction._parse_price(12.5) == 12.5
    assert _extraction._parse_price("$1,234.56") == 1234.56
    assert _extraction._parse_price("invalid") is None


def test_is_blue_identifies_theme_cells() -> None:
    """Tests that `_is_blue` identifies theme fills."""
    themed = openpyxl.styles.PatternFill(
        patternType="solid",
        fgColor=_extraction._EXCLUDED_THEME_COLOR,
    )
    plain = openpyxl.styles.PatternFill(
        patternType="solid", fgColor="FFFFFFFF"
    )
    assert _extraction._is_blue(themed.fgColor) is True
    assert _extraction._is_blue(plain.fgColor) is False


def test_is_blue_identifies_rgb_cells() -> None:
    """Tests that `_is_blue` identifies RGB fills."""
    blue = openpyxl.styles.PatternFill(
        patternType="solid",
        fgColor=openpyxl.styles.Color(rgb="FFDDEBF7"),
    )
    not_blue = openpyxl.styles.PatternFill(
        patternType="solid",
        fgColor=openpyxl.styles.Color(rgb="FFFFFFFF"),
    )
    assert _extraction._is_blue(blue.fgColor) is True
    assert _extraction._is_blue(not_blue.fgColor) is False


def test_extractor_detects_header_and_date_columns(
    sample_workbook: openpyxl.Workbook,
) -> None:
    """`Extractor` should locate headers and date columns."""

    extractor = _extraction.Extractor(_YEAR, sample_workbook.active)

    assert extractor._header_row_idx == 3
    assert extractor._collect_indexed_dates() == [
        (11, f"{_YEAR}-01-01 00:00:00"),
        (13, f"{_YEAR}-01-02 00:00:00"),
    ]
    assert extractor._find_column_idx("SKU status") == 2
    assert extractor._find_column_idx("Site SKU") == 10
    assert extractor._get_value(7, 9) == "SKU3"
    assert extractor._get_value(7, 10) == "SKU3Z"


def test_extractor_filters_rows_and_marks_ignored_cells(
    sample_workbook: openpyxl.Workbook,
) -> None:
    """Extracting should skip removed/blank SKUs and preserve ignore markers."""

    extractor = _extraction.Extractor(_YEAR, sample_workbook.active)

    actual = extractor.extract().reset_index(drop=True)
    expected = pd.DataFrame(
        [
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 10.0,
                _extraction.IS_BLUE: True,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU1",
                _constants.SITE_SKU: "SKU1A",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 12.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU3",
                _constants.SITE_SKU: "SKU3Z",
                _extraction.DATE: datetime.date(_YEAR, 1, 1),
                _extraction.NET_PRICE: 15.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
            {
                _constants.SKU: "SKU3",
                _constants.SITE_SKU: "SKU3Z",
                _extraction.DATE: datetime.date(_YEAR, 1, 2),
                _extraction.NET_PRICE: 17.0,
                _extraction.IS_BLUE: False,
                _extraction.IS_PURPLE: False,
            },
        ],
        columns=[
            _constants.SKU,
            _constants.SITE_SKU,
            _extraction.NET_PRICE,
            _extraction.IS_BLUE,
            _extraction.IS_PURPLE,
            _extraction.DATE,
        ],
    )

    pd.testing.assert_frame_equal(
        actual.drop(columns=[_extraction.COLOR]), expected
    )

    color_details = pd.DataFrame(
        actual[_extraction.COLOR]
        .apply(
            lambda color: {
                "COLOR_TYPE": color.type,
                "COLOR_RGB": _to_none(color.rgb),
                "COLOR_THEME": _to_none(color.theme),
                "COLOR_TINT": color.tint,
            }
        )
        .tolist()
    )
    expected_colors = pd.DataFrame(
        [
            {
                "COLOR_TYPE": "theme",
                "COLOR_RGB": None,
                "COLOR_THEME": _extraction._EXCLUDED_THEME_COLOR.theme,
                "COLOR_TINT": _extraction._EXCLUDED_THEME_COLOR.tint,
            },
            {
                "COLOR_TYPE": "rgb",
                "COLOR_RGB": "00000000",
                "COLOR_THEME": None,
                "COLOR_TINT": 0.0,
            },
            {
                "COLOR_TYPE": "rgb",
                "COLOR_RGB": "00000000",
                "COLOR_THEME": None,
                "COLOR_TINT": 0.0,
            },
            {
                "COLOR_TYPE": "rgb",
                "COLOR_RGB": "00000000",
                "COLOR_THEME": None,
                "COLOR_TINT": 0.0,
            },
        ]
    )

    pd.testing.assert_frame_equal(
        color_details.reset_index(drop=True),
        expected_colors,
        check_dtype=False,
    )


def test_find_column_idx_raises_when_column_missing(
    sample_workbook: openpyxl.Workbook,
) -> None:
    """`_find_column_idx` should raise when the column is absent."""
    extractor = _extraction.Extractor(_YEAR, sample_workbook.active)

    with pytest.raises(RuntimeError, match="Missing"):
        extractor._find_column_idx("Missing")


def test_extractor_raises_when_header_row_missing() -> None:
    """`Extractor` should raise when no header row contains the SKU column."""
    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    assert worksheet
    worksheet.append(["Not a header"])

    with pytest.raises(RuntimeError, match="Header row not found."):
        _extraction.Extractor(_YEAR, worksheet)


def test_extract_without_sku_status_column() -> None:
    """Extracting should keep all SKUs when no "SKU status" column exists."""
    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    assert worksheet
    worksheet.append(
        [
            _constants.SKU,
            "Site SKU",
            f"{_YEAR}-01-01 00:00:00",
        ]
    )
    worksheet.append(["SKU1", "SKU1A", 10])

    extractor = _extraction.Extractor(_YEAR, worksheet)
    actual = extractor.extract()

    assert list(actual[_constants.SKU]) == ["SKU1"]
    assert list(actual[_extraction.NET_PRICE]) == [10.0]


def test_check_for_duplicate_site_skus_raises() -> None:
    """`_check_for_duplicate_site_skus` should raise on duplicates."""
    with pytest.raises(_extraction.DuplicateSiteSKUError) as exc_info:
        _extraction._check_for_duplicate_site_skus({"ABC": [2, 5], "DEF": [3]})

    assert 'There are duplicate site SKUs:\n  "ABC" in rows 2, 5' in str(
        exc_info.value
    )


def test_check_for_duplicate_site_skus_allows_unique() -> None:
    """`_check_for_duplicate_site_skus` should allow unique values."""
    _extraction._check_for_duplicate_site_skus({"ABC": [2], "DEF": [3]})
    # This test passes if no exception is raised.


def _to_none(value: object) -> object | None:
    """Returns None for openpyxl empty color descriptors."""
    if str(value).startswith("Values must be of type"):
        return None
    return value
