"""Tests for the carrier workbook parsing rules.

Each test names the real workbook behaviour it defends against, because
every one of these rules exists because an invoice in the mailbox breaks
the obvious implementation.
"""

import logging

import pandas as pd
import pytest

from sharkninja.seko import _constants
from sharkninja.seko.assets import _parsing

_LOGGER = logging.getLogger(__name__)


class TestNormaliseColumn:
    """Tests turning a carrier's header into a Snowflake identifier."""

    @pytest.mark.parametrize(
        ("header", "expected"),
        [
            ("Seko Reference", "seko_reference"),
            ("C-City", "c_city"),
            ("Invoice #", "invoice_number"),
            ("Tax %", "tax_percent"),
            ("REPACKING / REBOXING", "repacking_reboxing"),
            ("Re-boxing/Repackaging", "re_boxing_repackaging"),
            ("Beyond Pickup (50-99 mi)", "beyond_pickup_50_99_mi"),
            ("  Accessorial  ", "accessorial"),
        ],
    )
    def test_produces_a_legal_identifier(
        self, header: str, expected: str
    ) -> None:
        """Punctuation becomes separators and `#`/`%` become words."""
        assert _parsing.normalise_column(header) == expected

    def test_keeps_the_two_repack_spellings_apart(self) -> None:
        """They bill at different rates, so they are different columns."""
        assert _parsing.normalise_column(
            "REPACKING / REBOXING"
        ) != _parsing.normalise_column("Re-boxing/Repackaging")


class TestResolveSheet:
    """Tests locating a sheet whose name the carrier varies."""

    def test_matches_an_underscored_spelling(self) -> None:
        """One Canadian workbook writes `Invoice_Detail`."""
        assert (
            _parsing.resolve_sheet(
                ["NAFF_SUMMARY", "Invoice_Detail"],
                ("invoice detail",),
                "detail",
            )
            == "Invoice_Detail"
        )

    def test_fails_when_no_sheet_matches(self) -> None:
        """A renamed sheet means the layout changed; stop rather than
        load part of an invoice."""
        with pytest.raises(ValueError, match="No detail sheet found"):
            _parsing.resolve_sheet(["Cover"], ("invoice detail",), "detail")


class TestPrepareHeaders:
    """Tests naming the columns, including the ones the carrier did not."""

    def test_captures_a_blank_header_that_holds_money(self) -> None:
        """NAFF bills real charges in columns with no header at all."""
        frame = pd.DataFrame({"Freight": ["145"], "Unnamed: 21": ["75"]})
        prepared = _parsing.prepare_headers(frame, 2, _LOGGER)
        assert list(prepared.columns) == ["freight", "unlabelled_charge_1"]
        assert prepared["unlabelled_charge_1"].tolist() == ["75"]

    def test_drops_a_blank_header_that_holds_nothing(self) -> None:
        """An empty spacer column carries no charge and is not a column."""
        frame = pd.DataFrame({"Freight": ["145"], "Unnamed: 21": [""]})
        prepared = _parsing.prepare_headers(frame, 2, _LOGGER)
        assert list(prepared.columns) == ["freight"]

    def test_rejects_two_headers_that_collapse_to_one_name(self) -> None:
        """The loader would map the first and discard the second in
        silence, so this must stop the run instead."""
        frame = pd.DataFrame({"Tax %": ["0.13"], "tax percent": ["0.13"]})
        with pytest.raises(ValueError, match="both normalise to"):
            _parsing.prepare_headers(frame, 0, _LOGGER)

    def test_loads_a_new_spelling_into_the_charge_column_it_belongs_in(
        self,
    ) -> None:
        """NAFF billed invoice 00206463's beyond charge as `Beyond
        Delivery/Pickup`, a header the table does not declare, so the
        COPY dropped $804.69 across six shipments. The region's own
        aliases must carry it into `beyond_delivery`."""
        frame = pd.DataFrame(
            {"Freight": ["265"], "Beyond Delivery/Pickup": ["50"]}
        )
        prepared = _parsing.prepare_headers(
            frame,
            2,
            _LOGGER,
            _constants.CANADA.header_aliases,
        )
        assert list(prepared.columns) == ["freight", "beyond_delivery"]
        assert prepared["beyond_delivery"].tolist() == ["50"]

    def test_rejects_a_workbook_billing_both_spellings(self) -> None:
        """An alias must not merge two columns in silence: a workbook
        carrying the old and the new spelling would otherwise load one
        and discard the other."""
        frame = pd.DataFrame(
            {"Beyond Delivery": ["10"], "Beyond Delivery/Pickup": ["50"]}
        )
        with pytest.raises(ValueError, match="both normalise to"):
            _parsing.prepare_headers(
                frame,
                0,
                _LOGGER,
                _constants.CANADA.header_aliases,
            )


class TestDropNonShipmentRows:
    """Tests keeping only rows that describe a shipment."""

    def test_drops_the_totals_row_that_would_double_an_invoice(
        self,
    ) -> None:
        """One invoice ends its detail sheet with a totals line whose
        only value is the invoice total. Filtering on the charge keeps
        it and doubles the invoice; filtering on the key drops it."""
        frame = pd.DataFrame(
            {
                "shipper_reference": ["SN106184", "SN106169", ""],
                "total_charge": ["512.16", "399.42", "911.58"],
            }
        )
        kept = _parsing.drop_non_shipment_rows(
            frame, "shipper_reference", _LOGGER
        )
        assert len(kept) == 2
        assert "911.58" not in kept["total_charge"].tolist()

    def test_drops_padding_rows(self) -> None:
        """A sheet can carry hundreds of entirely empty rows."""
        frame = pd.DataFrame(
            {"shipper_reference": ["SN1", "", ""], "freight": ["1", "", ""]}
        )
        kept = _parsing.drop_non_shipment_rows(
            frame, "shipper_reference", _LOGGER
        )
        assert len(kept) == 1

    def test_fails_when_the_key_column_is_absent(self) -> None:
        """Without the tracking number there is no way to tell a
        shipment from a footer."""
        with pytest.raises(ValueError, match="has no 'seko_reference'"):
            _parsing.drop_non_shipment_rows(
                pd.DataFrame({"freight": ["1"]}), "seko_reference", _LOGGER
            )


class TestNullifyPlaceholders:
    """Tests turning the carriers' stand-ins for blank into NULL."""

    @pytest.mark.parametrize("placeholder", ["-", "N/A", "nan", ""])
    def test_becomes_none_not_an_empty_string(self, placeholder: str) -> None:
        """`None` is what the CSV writer renders as a bare field, which
        Snowflake reads as NULL. An empty string is quoted and loads as
        the empty string, and a `-` fails a NUMBER column outright."""
        frame = _parsing.nullify_placeholders(
            pd.DataFrame({"tax": [placeholder]})
        )
        assert frame["tax"].iloc[0] is None

    def test_leaves_a_real_value_alone(self) -> None:
        """A zero is a number, not an absence."""
        frame = _parsing.nullify_placeholders(pd.DataFrame({"tax": ["0"]}))
        assert frame["tax"].iloc[0] == "0"


class TestSummarySheet:
    """Tests reading the free-form block the summary sheet is."""

    def test_finds_the_account_number(self) -> None:
        """This is the only thing separating our invoices from another
        company's, which arrive from the same address."""
        cells = ["Manifest Summary For:", "ACCT# TEST00000ORD", "PHONE#"]
        assert _parsing.account_number(cells) == "TEST00000ORD"

    def test_finds_a_foreign_account_number(self) -> None:
        """Shevick Sales Corp's invoices name their own account."""
        assert _parsing.account_number(["ACCT# OTHER0000ORD1"]) == (
            "OTHER0000ORD1"
        )

    def test_reports_no_account_when_there_is_none(self) -> None:
        """Ambiguous provenance must not be read as ours."""
        assert _parsing.account_number(["Manifest Summary For:"]) is None

    def test_finds_the_value_after_a_label(self) -> None:
        """The manifest date is the only date an invoice carries."""
        cells = ["Manifest Date", "2026-09-17 00:00:00", "Payment Terms"]
        assert (
            _parsing.value_after_label(cells, _constants.MANIFEST_DATE_LABEL)
            == "2026-09-17 00:00:00"
        )

    def test_strips_non_breaking_spaces(self) -> None:
        """Canadian summary sheets are full of them."""
        frame = pd.DataFrame([["12 Example Way"]])
        assert _parsing.summary_text(frame) == ["12 Example Way"]


class TestToNumber:
    """Tests reading a money cell."""

    @pytest.mark.parametrize(
        ("value", "expected"),
        [("1,122.94", 1122.94), ("$75", 75.0), ("0", 0.0), ("-12.5", -12.5)],
    )
    def test_reads_a_number(self, value: str, expected: float) -> None:
        """Thousands separators and currency symbols are formatting."""
        assert _parsing.to_number(value) == expected

    @pytest.mark.parametrize("value", ["-", "N/A", "", "FIELD DESTROY"])
    def test_reports_no_number(self, value: str) -> None:
        """A placeholder or a note is an absence, not a zero."""
        assert _parsing.to_number(value) is None


class TestToDate:
    """Tests reading a date cell.

    Every value here is one a carrier actually wrote. Three invoices
    failed to load because of them: Snowflake rejects the whole COPY
    over one cell it cannot read.
    """

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("2026-09-17 00:00:00", "2026-09-17"),
            ("2026-08-11 16:44:00", "2026-08-11"),
            ("2026-03-13", "2026-03-13"),
            ("19-02-2026", "2026-02-19"),
            ("26-02-2026", "2026-02-26"),
            ("June-19-2026", "2026-06-19"),
        ],
    )
    def test_reads_every_spelling_the_carriers_use(
        self, value: str, expected: str
    ) -> None:
        """NAFF writes the date by hand when its system does not."""
        assert _parsing.to_date(value) == expected

    def test_refuses_a_day_that_does_not_exist(self) -> None:
        """One invoice bills a delivery on the 31st of June. Guessing a
        real date from it would hide the carrier's error."""
        assert _parsing.to_date("06-31-2026") is None

    @pytest.mark.parametrize("value", ["", "-", "N/A", "nan", "FREIGHT"])
    def test_reports_no_date(self, value: str) -> None:
        """A placeholder or a stray label is an absence, not a date."""
        assert _parsing.to_date(value) is None

    def test_does_not_guess_between_day_first_and_month_first(self) -> None:
        """`12-25-2026` can only be month-first, which is not a spelling
        these carriers use; reading it day-first would silently invent
        the 12th of an impossible month."""
        assert _parsing.to_date("12-25-2026") is None


class TestChargeColumns:
    """Tests deciding which columns hold a charge."""

    def test_treats_an_unknown_column_as_a_charge(self) -> None:
        """Defined by exclusion, so a charge type the carrier has never
        billed before is reconciled the first time it appears."""
        frame = pd.DataFrame(
            columns=["seko_reference", "freight", "brand_new_surcharge"]
        )
        charges = _parsing.charge_columns(
            frame, _constants.UNITED_STATES.non_charge_columns
        )
        assert "brand_new_surcharge" in charges
        assert "seko_reference" not in charges
