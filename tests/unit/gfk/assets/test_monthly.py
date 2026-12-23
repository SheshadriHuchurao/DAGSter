"""Mock-heavy unit tests for GfK monthly Dagster assets with high coverage and pylint hygiene."""

from __future__ import annotations

import types
from typing import Final, cast
from unittest import mock

import pandas as pd
import pytest
from typing_extensions import Literal

import dagster

# First-party import (update path if needed).
from sharkninja.gfk import _constants as gfk_constants
from sharkninja.gfk.assets import monthly as monthly_mod
from tests.common import gfk


def _ctx(partition_key: str = "2025-05") -> dagster.AssetExecutionContext:
    """Create a Dagster asset context with a partition key."""
    return dagster.build_asset_context(partition_key=partition_key)


@pytest.fixture(name="portal_mock")
def fixture_portal_mock() -> mock.MagicMock:
    """Provide a mocked StarTrack portal resource."""
    return mock.MagicMock()


@pytest.fixture(name="report_de")
def fixture_report_de() -> dict:
    """Provide a minimal report definition used by tests."""
    return {"report_id": 123, "report_name": "DE Report", "data_key": "de"}


def test_gfk_monthly_raw_success_returns_df(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Ensure gfk_monthly_raw returns a non-empty DataFrame on success."""
    ctx = _ctx()

    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=b"A\tB\n1\t2\n3\t4\n",
        headers={},
    )

    df = monthly_mod.gfk_monthly_raw(ctx, portal_mock, report_de)

    assert isinstance(df, pd.DataFrame)
    assert not df.empty
    portal_mock.get_monthly_report_exists.assert_called_once()
    portal_mock.get_monthly_report_data.assert_called_once()


def test_gfk_monthly_raw_reads_cells_as_text(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Tests that gfk_monthly_raw keeps blank cells blank and numbers as text."""
    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=b'"A"\t"B"\n""\t3\n',
        headers={},
    )

    df = monthly_mod.gfk_monthly_raw(_ctx(), portal_mock, report_de)

    assert df.to_dict("records") == [{"A": "", "B": "3"}]


@pytest.mark.parametrize(
    ("content", "expected_brand"),
    [
        pytest.param(
            "BRAND\nERIKSSØN\n".encode("utf-8"), "ERIKSSØN", id="utf_8"
        ),
        pytest.param(
            "\ufeffBRAND\nERIKSSØN\n".encode("utf-8"),
            "ERIKSSØN",
            id="utf_8_bom",
        ),
        pytest.param(
            "BRAND\nERIKSSØN\n".encode("cp1252"), "ERIKSSØN", id="cp1252"
        ),
        pytest.param(
            "BRAND\nELITE MODEL’S\n".encode("cp1252"),
            "ELITE MODEL’S",
            id="cp1252_quote",
        ),
    ],
)
def test_gfk_monthly_raw_decodes_known_encodings(
    portal_mock: mock.MagicMock,
    report_de: dict,
    content: bytes,
    expected_brand: str,
) -> None:
    """Tests that gfk_monthly_raw decodes UTF-8 and cp1252 report files."""
    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=content,
        headers={},
    )

    df = monthly_mod.gfk_monthly_raw(_ctx(), portal_mock, report_de)

    assert df.loc[0, "BRAND"] == expected_brand


def test_gfk_monthly_raw_raises_on_unknown_encoding(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Tests that gfk_monthly_raw fails if no expected encoding fits."""
    portal_mock.get_monthly_report_exists.return_value = "Success"
    # 0x81 is not valid UTF-8 and has no character in cp1252.
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=b"BRAND\n\x81\n",
        headers={},
    )

    with pytest.raises(ValueError, match="expected encodings"):
        monthly_mod.gfk_monthly_raw(_ctx(), portal_mock, report_de)


def test_gfk_monthly_raw_logs_source_file_name(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Tests that gfk_monthly_raw logs the file name that StarTrack returns."""
    ctx = mock.MagicMock()

    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=b"A\tB\n1\t2\n",
        headers={"Content-Disposition": "attachment; filename=GB_Sep26.csv"},
    )

    monthly_mod.gfk_monthly_raw(ctx, portal_mock, report_de)

    ctx.log.info.assert_any_call(
        "Got 1 rows for report DE Report from file GB_Sep26.csv"
    )


def test_gfk_monthly_raw_raises_when_report_missing(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Ensure gfk_monthly_raw raises when the report is not accessible."""
    ctx = _ctx()

    portal_mock.get_monthly_report_exists.return_value = "NotFound"

    with pytest.raises(RuntimeError):
        monthly_mod.gfk_monthly_raw(ctx, portal_mock, report_de)


def test_gfk_monthly_raw_raises_when_empty_df(
    portal_mock: mock.MagicMock,
    report_de: dict,
) -> None:
    """Ensure gfk_monthly_raw raises when the returned DataFrame is empty."""
    ctx = _ctx()

    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=b"A\tB\n",  # header-only => empty df
        headers={},
    )

    with pytest.raises(RuntimeError):
        monthly_mod.gfk_monthly_raw(ctx, portal_mock, report_de)


def test_gfk_monthly_transformed_raises_when_no_map(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure gfk_monthly_transformed raises if no rename map exists for the data_key."""
    ctx = _ctx()
    raw = pd.DataFrame({"A": [1]})
    report = {"data_key": "missing_key"}

    # pylint: disable=protected-access
    monkeypatch.setattr(
        monthly_mod._gfk_constant,
        "MONTHLY_RENAME_MAPS",
        {},
        raising=True,
    )
    # pylint: enable=protected-access

    with pytest.raises(ValueError):
        monthly_mod.gfk_monthly_transformed(ctx, raw, report)


def test_gfk_monthly_transformed_aliases_sales_units_header() -> None:
    """Ensure SALES UNITS (without dot) is normalized and transformed."""
    ctx = _ctx()
    raw = pd.DataFrame(
        {
            "ReportingProductgroup": ["AIR TREATMENT"],
            "Period": ["JAN 26"],
            "BRAND": ["ABODE"],
            "Item": ["OTHERS"],
            "SDA TOTAL TYPES": [None],
            "ATTRIBUTE 1": [None],
            "ATTRIBUTE 2": [None],
            "ATTRIBUTE 3": [None],
            "ATTRIBUTE 4": [None],
            "ATTRIBUTE 5": [None],
            "Country": ["GB"],
            "SALES VALUE <LC>": [371.0],
            "SALES UNITS": [3.0],
            "UNW. DIST": [None],
            "WGT. DIST": [None],
            "SELLING SHOPS": [None],
        }
    )
    report = {"data_key": "item"}

    out_obj = monthly_mod.gfk_monthly_transformed(ctx, raw, report)
    out = cast(pd.DataFrame, out_obj)

    assert "sales_units" in out.columns
    assert out.loc[0, "sales_units"] == 3.0


_GB_BRAND_REPORT: Final = {
    "data_key": "BRAND",
    "report_name": "GB Mth Brand SKA +FC",
    "report_id": 5590690,
}
_SCHEMA_ERROR_PREFIX: Final = (
    "Report GB Mth Brand SKA +FC (5590690) does not match the expected schema. "
)
_NO_HEADER_NOTE: Final = (
    " ('Unnamed: N' is a blank header at 0-based column position N)"
)
_VALUE_ERROR_PREFIX: Final = (
    "Report GB Mth Brand SKA +FC (5590690) has values that are not valid. "
)
_BRAND_VALUES: Final = {
    "ReportingProductgroup": "AIR TREATMENT",
    "SDA TOTAL TYPES": "AIR CLEANER MONO",
    "Channel/Price Segment": "EL. TRAD. INDEP/BUYGR",
    "BRAND": "BEURER",
    "Period": "SEP 26",
    "Country": "GREAT BRITAIN",
    "SALES VALUE <LC>": "110",
    "SALES UNITS.": "3",
    "UNW. DIST": "1.1",
    "WGT. DIST": "1.6",
    "SELLING SHOPS": "3",
}


def _brand_raw(
    drop: tuple[str, ...] = (), add: dict[str, list] | None = None
) -> pd.DataFrame:
    """Returns a one-row raw BRAND DataFrame with the real GfK headers."""
    columns: dict[str, list] = {
        header: [_BRAND_VALUES.get(header, "")]
        for header in gfk_constants.MONTHLY_BRAND_RENAME_MAP
        if header not in drop
    }
    columns.update(add or {})
    return pd.DataFrame(columns)


def test_gfk_monthly_transformed_passes_valid_brand_file() -> None:
    """Tests that a file with all expected headers passes in canonical order."""
    out = monthly_mod.gfk_monthly_transformed(
        _ctx(), _brand_raw(), _GB_BRAND_REPORT
    )

    assert (
        list(out.columns) == gfk_constants.MONTHLY_CANONICAL_COLUMNS["BRAND"]
    )


@pytest.mark.parametrize(
    ("raw", "expected_errors"),
    [
        pytest.param(
            _brand_raw(drop=("Period",)),
            "Missing monthly columns for BRAND: ['period']",
            id="missing_column",
        ),
        pytest.param(
            _brand_raw(add={"Unnamed: 16": ["SEP 26"]}),
            "Columns with no header for BRAND: ['Unnamed: 16']"
            + _NO_HEADER_NOTE,
            id="no_header_with_data",
        ),
        pytest.param(
            _brand_raw(add={"PROMO FLAG": ["Y"]}),
            "Unexpected monthly columns for BRAND: ['PROMO FLAG']",
            id="unexpected_named_column",
        ),
        pytest.param(
            _brand_raw(drop=("BRAND",), add={"MANUFACTURER": ["BEURER"]}),
            "Missing monthly columns for BRAND: ['brand']. "
            "Unexpected monthly columns for BRAND: ['MANUFACTURER']",
            id="renamed_header",
        ),
        pytest.param(
            _brand_raw(add={"brand": ["BEURER"]}),
            "Duplicate monthly columns for BRAND after renaming: ['brand']",
            id="duplicate_after_rename",
        ),
        pytest.param(
            _brand_raw(add={"SALES UNITS": ["3"]}),
            "Duplicate monthly columns for BRAND after renaming: "
            "['sales_units']",
            id="duplicate_after_alias",
        ),
        pytest.param(
            _brand_raw(
                drop=("Channel/Price Segment", "BRAND", "Period"),
                add={
                    "Unnamed: 7": ["EL. TRAD. INDEP/BUYGR"],
                    "Unnamed: 8": ["BEURER"],
                    "Unnamed: 9": ["SEP 26"],
                    "PROMO FLAG": ["Y"],
                },
            ),
            "Missing monthly columns for BRAND: "
            "['channel_price_segment', 'brand', 'period']. "
            "Columns with no header for BRAND: "
            "['Unnamed: 7', 'Unnamed: 8', 'Unnamed: 9']"
            + _NO_HEADER_NOTE
            + ". "
            "Unexpected monthly columns for BRAND: ['PROMO FLAG']",
            id="all_errors",
        ),
    ],
)
def test_gfk_monthly_transformed_raises_on_schema_mismatch(
    raw: pd.DataFrame, expected_errors: str
) -> None:
    """Tests that each schema mismatch fails with the exact error message."""
    with pytest.raises(ValueError) as error:
        monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert str(error.value) == _SCHEMA_ERROR_PREFIX + expected_errors


def test_gfk_monthly_transformed_matches_header_variants() -> None:
    """Tests that header case, spacing and end dots do not cause a failure."""
    raw = _brand_raw(
        drop=("BRAND", "Period", "SALES UNITS."),
        add={
            "Brand": ["BEURER"],
            "  period ": ["SEP 26"],
            "Sales  Units": ["3"],
        },
    )

    out = monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert out.loc[0, ["brand", "period", "sales_units"]].tolist() == [
        "BEURER",
        "SEP 26",
        "3",
    ]


def test_gfk_monthly_transformed_accepts_lower_case_data_key() -> None:
    """Tests that the data key selects the rename map in any case."""
    report = {**_GB_BRAND_REPORT, "data_key": "brand"}

    out = monthly_mod.gfk_monthly_transformed(_ctx(), _brand_raw(), report)

    assert (
        list(out.columns) == gfk_constants.MONTHLY_CANONICAL_COLUMNS["BRAND"]
    )


def test_gfk_monthly_transformed_drops_trailing_empty_columns() -> None:
    """Tests that the transform removes empty blank-header columns at the end."""
    raw = _brand_raw(add={"Unnamed: 16": [""], "Unnamed: 17": [""]})

    out = monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert (
        list(out.columns) == gfk_constants.MONTHLY_CANONICAL_COLUMNS["BRAND"]
    )


def test_gfk_monthly_transformed_raises_on_empty_named_column() -> None:
    """Tests that an extra named column fails even if it has no values."""
    with pytest.raises(ValueError) as error:
        monthly_mod.gfk_monthly_transformed(
            _ctx(), _brand_raw(add={"NOTES": [""]}), _GB_BRAND_REPORT
        )

    assert str(error.value) == (
        _SCHEMA_ERROR_PREFIX
        + "Unexpected monthly columns for BRAND: ['NOTES']"
    )


def test_gfk_monthly_transformed_raises_on_empty_blank_column_in_row() -> None:
    """Tests that an empty blank-header column inside the row fails."""
    raw = _brand_raw().rename(columns={"ATTRIBUTE 5": "Unnamed: 6"})

    with pytest.raises(ValueError, match="no header"):
        monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)


def test_gfk_monthly_transformed_repairs_blank_header_layout(
    portal_mock: mock.MagicMock,
) -> None:
    """Tests that a file with blank headers and shifted rows is repaired."""
    ctx = mock.MagicMock()
    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=_blank_header_brand_file(),
        headers={},
    )

    raw = monthly_mod.gfk_monthly_raw(ctx, portal_mock, _GB_BRAND_REPORT)
    out = monthly_mod.gfk_monthly_transformed(ctx, raw, _GB_BRAND_REPORT)

    repaired_columns = ["channel_price_segment", "brand", "period", "country"]
    assert out[repaired_columns].values.tolist() == [
        ["EL. TRAD. INDEP/BUYGR", "BEURER", "SEP 26", "GREAT BRITAIN"],
        ["ONLINE", "DYSON", "SEP 26", "GREAT BRITAIN"],
    ]
    assert out["sales_value_lc"].tolist() == ["110", "1054312"]
    ctx.log.info.assert_any_call(
        "Repaired columns with no header: moved values in positions 7 to 11 "
        "to ['channel_price_segment', 'brand', 'period', 'country']. "
        "1 of 2 rows were shifted to the right."
    )


def test_gfk_monthly_transformed_raises_when_repair_does_not_fit(
    portal_mock: mock.MagicMock,
) -> None:
    """Tests that a row with too few values stops the blank-header repair."""
    portal_mock.get_monthly_report_exists.return_value = "Success"
    portal_mock.get_monthly_report_data.return_value = types.SimpleNamespace(
        content=_blank_header_brand_file(
            extra_row=(
                '"VACUUM CLEANERS"\t""\t""\t""\t""\t""\t""\t"ONLINE"\t"DYSON"'
                '\t""\t""\t""\t5\t1\t1.0\t1.0\t1\n'
            )
        ),
        headers={},
    )
    raw = monthly_mod.gfk_monthly_raw(_ctx(), portal_mock, _GB_BRAND_REPORT)

    with pytest.raises(ValueError) as error:
        monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert str(error.value).startswith(
        "Report GB Mth Brand SKA +FC (5590690): Cannot repair the columns"
    )
    assert "1 of 3 rows do not have exactly 4" in str(error.value)


_BRAND_HEADER: Final = gfk.BRAND_FILE_HEADER
_BRAND_ROW: Final = [_BRAND_VALUES.get(name, "") for name in _BRAND_HEADER]
_BLANK_BLOCK: Final = ["Unnamed: 7", "Unnamed: 8", "Unnamed: 9", "Unnamed: 10"]


@pytest.mark.parametrize(
    ("header", "row", "expected_error"),
    [
        pytest.param(
            [*_BRAND_HEADER[:11], "Unnamed: 11", *_BRAND_HEADER[12:]],
            _BRAND_ROW,
            "Missing monthly columns for BRAND: ['sales_value_lc']",
            id="blank_metric_header",
        ),
        pytest.param(
            [_BRAND_HEADER[0], "BRAND", *_BRAND_HEADER[1:7], "Unnamed: 8"]
            + _BRAND_HEADER[8:],
            ["AT", "OTHER", *_BRAND_ROW[1:]],
            "Duplicate monthly columns for BRAND after renaming: ['brand']",
            id="duplicate_outside_block",
        ),
        pytest.param(
            [_BRAND_HEADER[0], "Unnamed: 1", "ATTRIBUTE 2", "ATTRIBUTE 1"]
            + _BRAND_HEADER[4:],
            ["AT", "ACM", "V2", "V1", "V3", "V4", "V5", *_BRAND_ROW[7:]],
            "Columns with no header for BRAND: ['Unnamed: 1']",
            id="reordered_named_headers",
        ),
        pytest.param(
            [*_BRAND_HEADER[:2], *_BRAND_HEADER[3:7], "Unnamed: 6"]
            + _BRAND_HEADER[7:],
            ["AT", "ACM", "", "", "", "", "X", *_BRAND_ROW[7:]],
            "Missing monthly columns for BRAND: ['attribute_1']",
            id="missing_column_outside_block",
        ),
        pytest.param(
            [
                *_BRAND_HEADER[:7],
                *_BLANK_BLOCK,
                "Country",
                *_BRAND_HEADER[11:],
            ],
            [*_BRAND_ROW[:7], "ONLINE", "", "BEURER", "SEP 26", "GB"]
            + _BRAND_ROW[11:],
            "do not have exactly 4 adjacent values",
            id="gap_between_values",
        ),
        pytest.param(
            [*_BRAND_HEADER[:7], "Unnamed: 7", "Country", *_BLANK_BLOCK[2:]]
            + ["Unnamed: 11", *_BRAND_HEADER[11:]],
            [*_BRAND_ROW[:7], "ONLINE", "BEURER", "SEP 26", "GB", ""]
            + _BRAND_ROW[11:],
            "that agree with the named headers",
            id="named_header_over_other_value",
        ),
    ],
)
def test_gfk_monthly_transformed_does_not_repair_unsafe_blocks(
    header: list[str], row: list[str], expected_error: str
) -> None:
    """Tests that the transform fails, and does not repair, an unsafe block."""
    raw = pd.DataFrame([row], columns=header)

    with pytest.raises(ValueError) as error:
        monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert str(error.value).startswith("Report GB Mth Brand SKA +FC (5590690)")
    assert expected_error in str(error.value)


@pytest.mark.parametrize(
    ("raw", "expected_errors"),
    [
        pytest.param(
            _brand_raw(drop=("BRAND",), add={"BRAND": [""]}),
            "1 of 1 rows have no value for brand",
            id="blank_brand",
        ),
        pytest.param(
            _brand_raw(drop=("Period",), add={"Period": ["2026-09"]}),
            "1 of 1 rows have a period that is not like 'SEP 26' "
            "(e.g. '2026-09')",
            id="bad_period",
        ),
        pytest.param(
            _brand_raw(drop=("Period",), add={"Period": ["XYZ 26"]}),
            "1 of 1 rows have a period that is not like 'SEP 26' "
            "(e.g. 'XYZ 26')",
            id="bad_month",
        ),
        pytest.param(
            _brand_raw(
                drop=("SALES VALUE <LC>",), add={"SALES VALUE <LC>": ["n/a"]}
            ),
            "1 of 1 rows have a sales_value_lc that is not a number "
            "(e.g. 'n/a')",
            id="not_a_number",
        ),
        pytest.param(
            _brand_raw(
                drop=("SALES VALUE <LC>",), add={"SALES VALUE <LC>": ["inf"]}
            ),
            "1 of 1 rows have a sales_value_lc that is not a number "
            "(e.g. 'inf')",
            id="infinite_number",
        ),
        pytest.param(
            _brand_raw(
                drop=("BRAND", "Period"), add={"BRAND": [""], "Period": [""]}
            ),
            "1 of 1 rows have no value for period. "
            "1 of 1 rows have no value for brand",
            id="all_errors",
        ),
    ],
)
def test_gfk_monthly_transformed_raises_on_bad_values(
    raw: pd.DataFrame, expected_errors: str
) -> None:
    """Tests that each value check fails with the exact error message."""
    with pytest.raises(ValueError) as error:
        monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert str(error.value) == _VALUE_ERROR_PREFIX + expected_errors


def test_gfk_monthly_transformed_allows_blank_country_and_metrics() -> None:
    """Tests that blank country and metric cells pass, as in OTHERS rows."""
    raw = _brand_raw(
        drop=("Country", "UNW. DIST"), add={"Country": [""], "UNW. DIST": [""]}
    )

    out = monthly_mod.gfk_monthly_transformed(_ctx(), raw, _GB_BRAND_REPORT)

    assert out.loc[0, ["country", "unw_dist"]].tolist() == ["", ""]


def test_gfk_monthly_s3_partition_uploads_and_normalizes_path(
    monkeypatch: pytest.MonkeyPatch,
    report_de: dict,
) -> None:
    """Ensure gfk_monthly_s3_partition uploads and returns a normalized S3-style path."""
    ctx = _ctx(partition_key="2025-05")
    df = pd.DataFrame({"x": [1]})
    s3_resource = mock.MagicMock()

    # pylint: disable=protected-access
    monkeypatch.setattr(
        monthly_mod._gfk_utils,
        "get_table_name_by_report_id",
        lambda _rid: "MY_TABLE",
        raising=True,
    )
    monkeypatch.setattr(
        monthly_mod._gfk_utils,
        "compress_dataframe",
        lambda _df: b"gzip-bytes",
        raising=True,
    )
    # pylint: enable=protected-access

    part_def = types.SimpleNamespace(
        path=r"s3\GFK\my_table\2025-05",
        path_relative_to_data_set="2025-05.csv.gz",
    )
    monkeypatch.setattr(
        monthly_mod.partition_utils,
        "build_partition_def",
        lambda *_args, **_kwargs: part_def,
        raising=True,
    )

    upload_mock = mock.MagicMock()
    monkeypatch.setattr(
        monthly_mod.utils,
        "upload_to_s3",
        upload_mock,
        raising=True,
    )

    s3_path = monthly_mod.gfk_monthly_s3_partition(
        ctx,
        s3_resource,
        df,
        report_de,
    )

    upload_mock.assert_called_once()
    assert s3_path == "123/2025-05.csv.gz"


def test_load_to_snowflake_calls_client_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure load_to_snowflake builds a client and calls copy_file_into_table."""
    ctx = _ctx()
    fake_client = mock.MagicMock()
    monkeypatch.setattr(
        "sharkninja.gfk.assets.monthly._gfk_snowflake.MonthlyClient",
        lambda *a, **k: fake_client,
    )
    monkeypatch.setattr(
        "sharkninja.gfk.assets.monthly._common.log_row_count",
        lambda *a, **k: None,
    )

    load_ctx = monthly_mod.LoadContext(
        context=ctx,
        s3_resource=mock.MagicMock(),
        sf_conn=mock.MagicMock(),
    )

    monthly_mod.load_to_snowflake(
        load_ctx=load_ctx,
        table_name="MY_TABLE",
        data_set_def=mock.MagicMock(),
        partition_def=mock.MagicMock(),
    )

    fake_client.copy_file_into_table.assert_called_once()


def test_gfk_monthly_snowflake_loaded_calls_loader(
    monkeypatch: pytest.MonkeyPatch,
    report_de: dict,
) -> None:
    """Ensure gfk_monthly_snowflake_loaded opens a connection and delegates to load_to_snowflake."""
    ctx = _ctx(partition_key="2025-05")
    s3_resource = mock.MagicMock()
    snowflake = mock.MagicMock()

    # pylint: disable=protected-access
    monkeypatch.setattr(
        monthly_mod._gfk_utils,
        "get_table_name_by_report_id",
        lambda _rid: "MY_TABLE",
        raising=True,
    )
    # pylint: enable=protected-access

    monkeypatch.setattr(
        monthly_mod.partition_utils,
        "build_partition_def",
        lambda *_args, **_kwargs: mock.MagicMock(),
        raising=True,
    )

    loader_mock = mock.MagicMock()
    monkeypatch.setattr(
        monthly_mod,
        "load_to_snowflake",
        loader_mock,
        raising=True,
    )

    class ConnCtx:
        """Minimal context manager to mimic snowflake.get_connection()."""

        def __enter__(self) -> mock.MagicMock:
            """Return a fake Snowflake connection object."""
            return mock.MagicMock()

        def __exit__(self, exc_type, exc, tb) -> Literal[False]:
            """Do not suppress exceptions."""
            return False

    # In tests, a tiny context manager class is fine; suppress pylint locally.
    # pylint: disable=too-few-public-methods
    snowflake.get_connection.return_value = ConnCtx()
    # pylint: enable=too-few-public-methods

    monthly_mod.gfk_monthly_snowflake_loaded(
        context=ctx,
        snowflake=snowflake,
        gfk_s3_resource=s3_resource,
        gfk_monthly_s3_partition_path="123/2025-05.csv.gz",
        gfk_report=report_de,
    )

    loader_mock.assert_called_once()


def test_build_monthly_assets_for_report_uses_unique_asset_keys() -> None:
    """Ensure each monthly report gets its own distinct Dagster asset keys."""
    brand_report = {
        "report_id": 5608910,
        "report_name": "DE Mth SteamCleaner Brand SKA +FC",
        "data_key": "BRAND",
    }
    item_report = {
        "report_id": 5608920,
        "report_name": "DE Mth SteamCleaner SKU SKA +FC",
        "data_key": "ITEM",
    }

    brand_assets = monthly_mod.build_monthly_assets_for_report(brand_report)
    item_assets = monthly_mod.build_monthly_assets_for_report(item_report)

    brand_keys = {
        tuple(asset.key.path)  # type: ignore[attr-defined]
        for asset in brand_assets
    }
    item_keys = {
        tuple(asset.key.path)  # type: ignore[attr-defined]
        for asset in item_assets
    }

    assert len(brand_keys) == 4
    assert len(item_keys) == 4
    assert brand_keys.isdisjoint(item_keys)


def _blank_header_brand_file(extra_row: str = "") -> bytes:
    """Returns a BRAND file in the blank-header layout, with one shifted row."""
    header = (
        '"ReportingProductgroup"\t"SDA TOTAL TYPES"\t"ATTRIBUTE 1"'
        '\t"ATTRIBUTE 2"\t"ATTRIBUTE 3"\t"ATTRIBUTE 4"\t"ATTRIBUTE 5"'
        '\t""\t""\t""\t""\t"Country"\t"SALES VALUE <LC>"\t"SALES UNITS"'
        '\t"UNW. DIST"\t"WGT. DIST"\t"SELLING SHOPS"\n'
    )
    normal_row = (
        '"AIR TREATMENT"\t"AIR CLEANER MONO"\t""\t""\t""\t""\t""'
        '\t"EL. TRAD. INDEP/BUYGR"\t"BEURER"\t"SEP 26"\t"GREAT BRITAIN"\t""'
        "\t110\t3\t1.1\t1.6\t3\n"
    )
    shifted_row = (
        '"VACUUM CLEANERS"\t"BEAT&BRUSH (DRY ONLY)"\t"MAINS ONLY"'
        '\t"UPR(BEAT&BRUSH)"\t"ONLY DRY_V"\t"NOT APPLICABLE"\t"N.A."'
        '\t""\t"ONLINE"\t"DYSON"\t"SEP 26"\t"GREAT BRITAIN"'
        "\t1054312\t4035\t79.4\t95.5\t189\n"
    )
    return (header + normal_row + shifted_row + extra_row).encode("cp1252")
