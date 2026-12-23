"""Unit tests for parsing one HAP extract."""

import dataclasses
import datetime

import pandas as pd
import pytest

from sharkninja.hap_allocation import _constants, _extract

EXTRACT = _extract.Extract(
    key="hap/HAP_Allocation_Forecast_20261016_100000.csv",
    etag='"e1"',
    extracted_at=datetime.datetime(2026, 10, 16, 10, 0, 0),
    last_modified=datetime.datetime(2026, 10, 16, 10, 5, tzinfo=datetime.UTC),
)
HEADER = (
    "bu,allocation type,period type,customer code,sku,start date,quantity,"
    "last updated at"
)
AT = "2026-10-16 09:00:00"
CSV = (
    f"\ufeff{HEADER}\n"
    f"BU_SN_UK,Allocation,Weekly,AMAZ002,AE1001UK,27-Sep-2026,1,{AT}\n"
    f"BU_SN_FR,Forecast,Monthly,CARR001,CH901EU,2026-10-01,0,{AT}\n"
    ",,,,,,,\n"
).encode("utf-8")


def _parse(csv_text: str) -> pd.DataFrame:
    """``parse`` on a CSV string."""
    return _extract.parse(csv_text.encode("utf-8"), EXTRACT)


class TestParseExtract:
    """Tests for turning one HAP CSV into typed rows."""

    def test_typed_columns(self) -> None:
        """The parser upper-cases the header names. It converts each value to its type."""
        hap_df = _extract.parse(CSV, EXTRACT)

        assert hap_df.columns.tolist() == [
            "BU",
            "ALLOCATION_TYPE",
            "PERIOD_TYPE",
            "CUSTOMER_CODE",
            "SKU",
            "START_DATE",
            "QUANTITY",
            "LAST_UPDATED_AT",
            "_SOURCE_FILE",
            "_SOURCE_FILE_AT",
        ]
        assert len(hap_df) == 2
        assert hap_df["START_DATE"].tolist() == [
            datetime.date(2026, 9, 27),
            datetime.date(2026, 10, 1),
        ]
        # The parser keeps quantities as text, so Snowflake's NUMBER cast is exact.
        assert hap_df["QUANTITY"].tolist() == ["1", "0"]
        assert set(hap_df["LAST_UPDATED_AT"]) == {pd.Timestamp(AT, tz="UTC")}
        assert set(hap_df["_SOURCE_FILE"]) == {
            "HAP_Allocation_Forecast_20261016_100000.csv"
        }
        assert set(hap_df["_SOURCE_FILE_AT"]) == {EXTRACT.extracted_at}

    def test_last_updated_at_accepts_mixed_iso_precision(self) -> None:
        """ISO times with and without fractions parse to UTC."""
        hap_df = _parse(
            f"{HEADER}\n"
            "UK,Allocation,Weekly,A1,S1,2026-10-04,5,"
            "2026-10-16T09:15:00+01:00\n"
            "UK,Allocation,Weekly,A1,S2,2026-10-04,5,"
            "2026-10-16T09:15:00.123+01:00\n"
        )

        assert hap_df["LAST_UPDATED_AT"].tolist() == [
            pd.Timestamp("2026-10-16 08:15:00", tz="UTC"),
            pd.Timestamp("2026-10-16 08:15:00.123", tz="UTC"),
        ]

    def test_hap_export_format(self) -> None:
        """A line as HAP writes it: camel-case lastUpdatedAt without an
        offset, quoted values, CRLF and a trailing comma on every line.
        """
        hap_df = _parse(
            "\ufeffbu,allocation type,period type,customer code,sku,"
            "start date,quantity,lastUpdatedAt,\r\n"
            '"BU_SN_UK","Allocation","Weekly","ARGO001","IY143HUK",'
            '"2026-12-06","0","2026-10-26 15:39:20",\r\n'
        )

        assert hap_df.loc[0, "SKU"] == "IY143HUK"
        assert hap_df.loc[0, "QUANTITY"] == "0"
        assert hap_df.loc[0, "LAST_UPDATED_AT"] == pd.Timestamp(
            "2026-10-26 15:39:20", tz="UTC"
        )

    def test_far_future_date_and_long_decimal_are_kept_exactly(self) -> None:
        """An open-ended 9999-12-31 date and a 20-digit quantity load as
        sent, beyond what pandas timestamps and floats can hold.
        """
        hap_df = _parse(
            f"{HEADER}\n"
            f"UK,Allocation,Weekly,A1,S1,9999-12-31,12345678901234.123456,{AT}\n"
        )

        assert hap_df["START_DATE"].tolist() == [datetime.date(9999, 12, 31)]
        assert hap_df["QUANTITY"].tolist() == ["12345678901234.123456"]

    def test_header_only_file_is_empty(self) -> None:
        """A file with no rows parses to an empty frame."""
        assert _parse(f"{HEADER}\n").empty

    @pytest.mark.parametrize(
        ("csv_text", "message"),
        [
            (
                "bu,allocation type,period type,customer code,sku,"
                "start date\n",
                "missing columns.*quantity",
            ),
            (
                "allocation and forecast maintenance report,,,,,,,\n"
                f"{HEADER}\n",
                "missing columns",
            ),
            (f"{HEADER},Quantity\n", "repeats columns.*quantity"),
            (f"{HEADER},sku\n", "unknown columns.*sku_1"),
            (f"{HEADER},region\n", "unknown columns.*region"),
            (
                f"{HEADER},\nUK,Allocation,Weekly,A1,S1,2026-10-04,5,{AT},x\n",
                "unknown columns.*unnamed_8",
            ),
            (
                "bu,,allocation type,period type,customer code,sku,"
                "start date,quantity,last updated at\n",
                "unknown columns.*unnamed_1",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,,S1,2026-10-04,5,{AT}\n",
                "1 rows with a blank key",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,04/10/2026,5,{AT}\n",
                "unreadable start_date",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,2026-10-04,five,{AT}\n",
                "unreadable quantity",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,2026-10-04,,{AT}\n",
                "unreadable quantity",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,2026-10-04,1e400,{AT}\n",
                "unreadable quantity",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,2026-10-04,5,yesterday\n",
                "unreadable last_updated_at",
            ),
            (
                f"{HEADER}\nUK,Allocation,Weekly,A1,S1,2026-10-04,5,\n",
                "unreadable last_updated_at",
            ),
        ],
        ids=[
            "missing",
            "title-row",
            "repeated",
            "repeated-exact",
            "new-key-column",
            "headerless-data",
            "headerless-middle",
            "blank-key",
            "date",
            "text-qty",
            "blank-qty",
            "exponent-qty",
            "bad-time",
            "blank-time",
        ],
    )
    def test_bad_file_raises(self, csv_text: str, message: str) -> None:
        """A file the load cannot trust fails with a clear reason."""
        with pytest.raises(RuntimeError, match=message):
            _parse(csv_text)

    def test_extra_field_fails_instead_of_shifting_the_key(self) -> None:
        """An unquoted comma does not silently move every column left."""
        with pytest.raises(RuntimeError, match="extra fields"):
            _parse(
                f"{HEADER}\n"
                "BU_SN_US,Allocation,Weekly,WMT001,Walmart, Inc.,AE1,"
                f"2026-10-04,1,{AT}\n"
            )


class TestNameIsPlausible:
    """Tests for rejecting a name dated well after the upload."""

    @pytest.mark.parametrize(
        ("uploaded_after_name", "plausible"),
        [
            (datetime.timedelta(days=3), True),
            (-_constants.MAX_NAME_CLOCK_SKEW, True),
            (
                -_constants.MAX_NAME_CLOCK_SKEW
                - datetime.timedelta(seconds=1),
                False,
            ),
        ],
        ids=["late-upload", "at-limit", "past-limit"],
    )
    def test_boundary(
        self, uploaded_after_name: datetime.timedelta, plausible: bool
    ) -> None:
        """A late upload passes. A name ahead by more than the skew fails."""
        uploaded_at = EXTRACT.extracted_at + uploaded_after_name
        extract = dataclasses.replace(
            EXTRACT, last_modified=uploaded_at.replace(tzinfo=datetime.UTC)
        )
        assert extract.name_is_plausible is plausible
