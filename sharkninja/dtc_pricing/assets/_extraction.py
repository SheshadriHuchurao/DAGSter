"""Excel worksheet extraction utilities for DTC promo pricing."""

from typing import Any, Final

import openpyxl
import pandas as pd

from sharkninja.dtc_pricing import _color, _constants

# Column names and field constants
_RAW_DATE: Final = "RAW_DATE"
DATE: Final = "DATE"
NET_PRICE: Final = "NET_PRICE"
COLOR: Final = "COLOR"
IS_BLUE: Final = "EXCEL_CELL_COLOR_IS_BLUE"
IS_PURPLE: Final = "EXCEL_CELL_COLOR_IS_PURPLE"

# Light blue
_EXCLUDED_THEME_COLOR: Final = openpyxl.styles.Color(
    theme=8, tint=0.7999816888943144
)


class DuplicateSiteSKUError(Exception):
    """Raised when duplicate site SKU values are found."""


class Extractor:
    """Extracts data from a worksheet."""

    def __init__(
        self, year: int, worksheet: openpyxl.worksheet.worksheet.Worksheet
    ) -> None:
        self._year = year
        self._worksheet = worksheet
        self._header_row_idx = self._find_header_row_idx()
        self._header = self._extract_header()

    def extract(self) -> pd.DataFrame:
        """Extracts data from the provided worksheet."""
        indexed_dates = self._collect_indexed_dates()
        try:
            sku_status_col_idx = self._find_column_idx("SKU status")
        except RuntimeError:
            sku_status_col_idx = None
        sku_col_idx = self._find_column_idx(_constants.SKU)
        site_sku_col_idx = self._find_column_idx("Site SKU")
        records = []
        site_sku_rows: dict[str, list[int]] = {}
        for row_idx in range(
            self._header_row_idx + 1, self._worksheet.max_row + 1
        ):
            if sku_status_col_idx is None:
                sku_status = None
            else:
                sku_status = self._get_value(row_idx, sku_status_col_idx)
            sku = self._get_value(row_idx, sku_col_idx)
            site_sku = self._get_value(row_idx, site_sku_col_idx)
            if sku_status == "Removed" or not sku:
                continue
            for col_idx, date_ in indexed_dates:
                cell = self._worksheet.cell(row=row_idx, column=col_idx)
                records.append(
                    {
                        _constants.SKU: sku,
                        _constants.SITE_SKU: site_sku,
                        _RAW_DATE: date_,
                        NET_PRICE: _parse_price(cell.value),
                        IS_BLUE: _is_blue(cell.fill.fgColor),
                        IS_PURPLE: _is_purple(cell.fill.fgColor),
                        COLOR: cell.fill.fgColor,
                    }
                )
            # Catch duplicate site SKUs.
            site_sku_rows.setdefault(site_sku, []).append(row_idx)
        _check_for_duplicate_site_skus(site_sku_rows)
        df = pd.DataFrame(records)
        df[DATE] = pd.to_datetime(
            df[_RAW_DATE], format="%Y-%m-%d %H:%M:%S", errors="coerce"
        ).dt.date
        df.drop(columns=[_RAW_DATE], inplace=True)
        return df

    def _find_header_row_idx(self) -> int:
        """Finds the header row index."""
        for row_idx in range(1, self._worksheet.max_row + 1):
            for column_idx in range(1, 100):
                if self._get_value(row_idx, column_idx) == _constants.SKU:
                    return row_idx
        raise RuntimeError("Header row not found.")

    def _extract_header(self) -> tuple[str, ...]:
        """Extracts the header from the worksheet."""
        return tuple(
            self._get_value(self._header_row_idx, col_idx)
            for col_idx in range(1, self._worksheet.max_column + 1)
        )

    def _collect_indexed_dates(self) -> list[tuple[int, str]]:
        """Identifies date columns in the sheet header."""
        date_cols: list[tuple[int, str]] = []
        for idx, value in enumerate(self._header, start=1):
            if value.startswith(f"{self._year}-"):
                date_cols.append((idx, value))
        return date_cols

    def _find_column_idx(self, column_name: str) -> int:
        """Finds the column index for the given column name."""
        for idx, name in enumerate(self._header, start=1):
            if name == column_name:
                return idx
        raise RuntimeError(f"Column '{column_name}' not found.")

    def _get_value(self, row_idx: int, col_idx: int) -> str:
        """Returns the cell value as a trimmed string."""
        return str(
            self._worksheet.cell(row=row_idx, column=col_idx).value or ""
        ).strip()


def _is_blue(color: openpyxl.styles.Color) -> bool:
    """Returns `True` if the color is blue."""
    answer = False
    if color.type == "rgb":
        answer = _color.is_blue(color.rgb)
    elif color.type == "theme":
        if (
            color.theme == _EXCLUDED_THEME_COLOR.theme
            and color.tint == _EXCLUDED_THEME_COLOR.tint
        ):
            answer = True
    return answer


def _is_purple(color: openpyxl.styles.Color) -> bool:
    """Returns `True` if the color is "purple"."""
    answer = False
    if color.type == "rgb":
        answer = _color.is_purple(color.rgb)
    return answer


def _parse_price(val: Any) -> float | None:
    """Converts a raw price into a float, returning `None` on failure."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        try:
            return float(str(val).replace("$", "").replace(",", ""))
        except (TypeError, ValueError):
            return None


def _check_for_duplicate_site_skus(
    site_sku_rows: dict[str, list[int]],
) -> None:
    """Raises an error if duplicate site SKU values are found."""
    message_pieces = ["There are duplicate site SKUs:"]
    for site_sku, rows in site_sku_rows.items():
        if len(rows) > 1:
            row_part = ", ".join(map(str, rows))
            message_pieces.append(f'  "{site_sku}" in rows {row_part}')
    if len(message_pieces) > 1:
        raise DuplicateSiteSKUError("\n".join(message_pieces))
