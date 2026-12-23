"""Tests for the asset chain and the checks over it."""

import datetime
import importlib
import logging
import pathlib
import zipfile
from collections.abc import Sequence
from typing import Final
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.seko import _constants
from sharkninja.seko.assets import _checks, _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_LOGGER = logging.getLogger(__name__)

# Made up, both of them. The account this module checks against is read
# from the environment rather than committed, and the rejection tests
# only need a value that differs from it -- a real carrier account,
# ours or another company's, has no business in the repository.
_OUR_ACCOUNT: Final = "TEST00000ORD"
_ANOTHER_ACCOUNT: Final = "OTHER0000ORD"


@pytest.fixture(autouse=True)
def _account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The account the module checks against, which is not committed."""
    monkeypatch.setenv(_constants.ACCOUNT_NUMBER_VAR, _OUR_ACCOUNT)


class TestFileNaming:
    """Tests the names an invoice is stored and keyed under."""

    def test_tells_apart_names_that_reduce_alike(self) -> None:
        """The reduction maps every awkward character to an underscore,
        so two names differing only in those characters reduce to the
        same text. That text is both the run key and `_file_name`: a
        collision would have the sensor treat two invoices as one, and
        the pre-load guard skip the second after the first landed."""
        assert _common.safe_stem("a'.xls") != _common.safe_stem("a_.xls")
        assert _common.run_key_for("us", "a'.xls") != _common.run_key_for(
            "us", "a_.xls"
        )

    def test_still_gives_one_invoice_one_identity(self) -> None:
        """The digest is of the file name, so the same invoice keeps one
        identity whether it arrived on its own or inside the archive."""
        assert _common.run_key_for(
            "us", "Manifest-2026/Jul/SEK202629-SHA 07-13.xls"
        ) == _common.run_key_for("us", "SEK202629-SHA 07-13.xls")

    def test_keeps_the_cents_in_the_file_name(self) -> None:
        """`Path.with_suffix` reads `.59` as an extension and replaces
        it, which loses part of the name and collides two invoices
        whose amounts share a whole-dollar part."""
        stem = _common.safe_stem("SEK202637-SHA 09-08 $24,840.59.xls")
        # The cents survive; the digest that makes the reduction
        # injective is appended after them.
        assert "840.59" in stem

    def test_strips_characters_that_are_awkward_in_a_key(self) -> None:
        """Invoice names carry currency symbols and commas."""
        assert "$" not in _common.safe_stem("SEK1 $1,000.00.xls")
        assert "," not in _common.safe_stem("SEK1 $1,000.00.xls")

    def test_gives_an_invoice_one_key_wherever_it_arrived_from(
        self,
    ) -> None:
        """Three invoices were sent on their own and again inside the
        archive. Keyed on the message they would load twice."""
        assert _common.run_key_for(
            "us", "Manifest-2026/Jul-2026/SEK202629-SHA 07-13 $12,740.92 .xls"
        ) == _common.run_key_for("us", "SEK202629-SHA 07-13 $12,740.92 .xls")

    def test_gives_different_invoices_different_keys(self) -> None:
        """The amount is part of the name, so a revision is new work."""
        assert _common.run_key_for(
            "us", "SEK1 $1.00.xls"
        ) != _common.run_key_for("us", "SEK1 $2.00.xls")

    def test_keeps_the_carriers_apart(self) -> None:
        """One sensor serves both jobs and a run key belongs to the
        sensor, not the job. Two carriers naming a file alike would
        otherwise share a key and the second would simply vanish."""
        assert _common.run_key_for("us", "INVOICE - 001.xlsx") != (
            _common.run_key_for("ca", "INVOICE - 001.xlsx")
        )


class TestFileNameIdentity:
    """Tests the value an invoice's rows carry as `_file_name`.

    Both the pre-load guard and the duplicate check compare on it, so an
    invoice must reduce to one value however it was delivered, and that
    value reaches a Snowflake string literal.
    """

    def test_is_the_same_however_the_invoice_arrived(self) -> None:
        """Three invoices are delivered both on their own and inside the
        history archive. Were the archived copy to keep its folders, the
        guard would not recognise the standalone copy already loaded and
        re-materialising one would double 334 shipments."""
        assert _common.file_name_for(
            "Manifest-2026/Jul-2026/SEK202629-SHA 07-13 $12,740.92 .xls"
        ) == _common.file_name_for("SEK202629-SHA 07-13 $12,740.92 .xls")

    def test_keeps_the_cents(self) -> None:
        """The amount is part of the carrier's name and distinguishes a
        revision from the original."""
        assert "12_740.92" in _common.file_name_for(
            "SEK202629-SHA 07-13 $12,740.92 .xls"
        )

    @pytest.mark.parametrize("hostile", ["a'; DROP TABLE x; --.xls", "a'.xls"])
    def test_cannot_carry_sql_punctuation(self, hostile: str) -> None:
        """This value is interpolated into a Snowflake string literal,
        and the repo's escape only doubles quotes, which Snowflake's own
        backslash escapes defeat."""
        safe = _common.file_name_for(hostile)
        assert "'" not in safe
        assert "\\" not in safe
        assert ";" not in safe


class TestChargeReconciliation:
    """Tests which columns a row's total is reconciled against."""

    def test_excludes_a_charge_the_table_cannot_hold(self) -> None:
        """A charge type the carrier has just introduced is in the CSV
        but not in the table. Summing it would make the row reconcile
        exactly and the check pass, while the loader dropped the column
        and its money."""
        frame = pd.DataFrame(
            {
                "seko_reference": ["SN1"],
                "freight": ["100"],
                "lift_gate": ["85"],
                "total_charge": ["185"],
            }
        )
        columns = _checks.reconciled_charge_columns(
            frame, _constants.UNITED_STATES
        )
        assert "lift_gate" not in columns
        assert "freight" in columns

    def test_the_new_column_then_breaks_the_sum(self) -> None:
        """Which is what turns the check red, and is the only reason the
        table's CREATE script can promise that a column added by the
        carrier is noticed."""
        frame = pd.DataFrame(
            {
                "seko_reference": ["SN1"],
                "freight": ["100"],
                "lift_gate": ["85"],
                "total_charge": ["185"],
            }
        )
        columns = _checks.reconciled_charge_columns(
            frame, _constants.UNITED_STATES
        )
        assert _checks._reconcile(frame, columns, "total_charge").differences


class TestDeclaredColumns:
    """Tests what the table is said to declare."""

    @pytest.mark.parametrize("region", _constants.REGIONS)
    def test_the_copy_populates_both_provenance_columns(
        self, region: _constants.Region
    ) -> None:
        """Neither can appear in the parsed CSV, so reporting them as
        missing would put a permanent false entry on every run."""
        declared = _checks._declared_columns(region)
        assert _checks._SYSTEM_COLUMNS <= declared


class TestPartitionPath:
    """Tests where an invoice lands in S3."""

    def test_appends_the_extension_rather_than_replacing_one(self) -> None:
        """The stem already ends in a decimal amount."""
        partition = _common.SekoInvoicePartitionDef(
            data_set_def=_constants.UNITED_STATES.data_set_def,
            file_stem=_common.safe_stem("SEK202637-SHA 09-08 $24,840.59.xls"),
        )
        assert "840.59" in partition.path.name
        assert partition.path.name.endswith(".csv.gz")

    def test_keeps_the_cents_in_the_s3_key(self) -> None:
        """The gzipped file's name is already a safe stem, so reducing
        it a second time reads `.90` as an extension. The file would
        upload under its full name and the COPY would then look for the
        truncated one, which is not there."""
        partition = _common._partition_def(
            _constants.UNITED_STATES,
            pathlib.Path("SEK202628-SHA_07-06_17_621.90.csv.gz"),
        )
        assert partition.path.name == "SEK202628-SHA_07-06_17_621.90.csv.gz"

    def test_gives_each_invoice_its_own_object(self) -> None:
        """Twenty-nine invoices arrive at once; one fixed key would
        have them overwrite each other."""
        first = _common.SekoInvoicePartitionDef(
            data_set_def=_constants.UNITED_STATES.data_set_def,
            file_stem="a",
        )
        second = _common.SekoInvoicePartitionDef(
            data_set_def=_constants.UNITED_STATES.data_set_def,
            file_stem="b",
        )
        assert first.path != second.path


class TestAssetFactory:
    """Tests building a region's chain."""

    @pytest.mark.parametrize("region", _constants.REGIONS)
    def test_builds_the_whole_chain(self, region: _constants.Region) -> None:
        """One factory produces both carriers' chains."""
        assets = _common.build_invoice_assets(region)
        names = [list(asset.keys)[0].to_user_string() for asset in assets]
        assert names == [
            f"seko_{region.name}_shipment_invoice_local",
            f"seko_{region.name}_shipment_invoice_raw_in_s3",
            f"seko_{region.name}_shipment_invoice_gzipped",
            f"seko_{region.name}_shipment_invoice_in_s3",
            f"seko_{region.name}_shipment_invoice_snowflake_table",
        ]


class TestWorkbookEngines:
    """Tests that the engines the carriers need are actually present."""

    @pytest.mark.parametrize("region", _constants.REGIONS)
    def test_the_engine_is_installed(self, region: _constants.Region) -> None:
        """SEKO bills the US on BIFF8 `.xls`, which openpyxl cannot read
        at all and which only `xlrd` opens. Nothing else in this suite
        opens one, so without this the dependency could be dropped from
        `setup.py` and every US invoice would fail in production while
        the tests stayed green."""
        assert importlib.import_module(region.engine)


class TestParseWorkbook:
    """Tests the guards around reading one workbook."""

    def _workbook(
        self, tmp_path: pathlib.Path, account: str, date: str = "2026-09-17"
    ) -> pathlib.Path:
        """A minimal Canadian workbook."""
        path = tmp_path / "invoice.xlsx"
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            pd.DataFrame(
                [
                    ["Manifest Summary For:"],
                    [f"ACCT# {account}"],
                    ["Manifest Date"],
                    [date],
                ]
            ).to_excel(
                writer, sheet_name="NAFF SUMMARY", index=False, header=False
            )
            pd.DataFrame(
                {
                    "Shipper Reference": ["SN1"],
                    "Freight": ["100"],
                    "Subtotal": ["100"],
                    "Total Charge": ["113"],
                }
            ).to_excel(writer, sheet_name="Invoice Detail", index=False)
        return path

    def test_verifies_ownership_without_parsing_any_rows(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The gate that runs before the raw copy reaches S3.

        Canada has no marker in the file name, so the account number on
        the summary sheet is the only thing standing between another
        company's customer names and addresses and our bucket. Checked
        before the upload rather than at parse time, which is after it.
        """
        _common.verify_account(
            self._workbook(tmp_path, _OUR_ACCOUNT),
            _constants.CANADA,
            _LOGGER,
        )

    def test_refuses_another_company_before_anything_is_retained(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The carrier bills more than one company from this address."""
        with pytest.raises(dagster.Failure, match="not SharkNinja's"):
            _common.verify_account(
                self._workbook(tmp_path, _ANOTHER_ACCOUNT),
                _constants.CANADA,
                _LOGGER,
            )

    def test_refuses_when_the_account_is_not_configured(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unset variable must fail loudly rather than compare
        against an empty string and reject every invoice with a
        confusing message about the carrier."""
        monkeypatch.delenv(_constants.ACCOUNT_NUMBER_VAR, raising=False)
        with pytest.raises(dagster.Failure, match="is not set"):
            _common.verify_account(
                self._workbook(tmp_path, _OUR_ACCOUNT),
                _constants.CANADA,
                _LOGGER,
            )

    def test_reads_our_own_invoice(self, tmp_path: pathlib.Path) -> None:
        """The ordinary case."""
        frame = _common.parse_workbook(
            _LOGGER,
            self._workbook(tmp_path, _OUR_ACCOUNT),
            _constants.CANADA,
        )
        assert len(frame) == 1
        assert frame["invoice_date"].iloc[0] == "2026-09-17"

    def test_refuses_another_company_s_invoice(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Shevick Sales Corp's invoices are structurally identical to
        ours and hold that company's customers' addresses. The account
        number is the only thing that separates them."""
        with pytest.raises(dagster.Failure, match="not SharkNinja"):
            _common.parse_workbook(
                _LOGGER,
                self._workbook(tmp_path, _ANOTHER_ACCOUNT),
                _constants.CANADA,
            )

    def test_refuses_a_workbook_with_no_account_number(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Ambiguous provenance is not treated as ours."""
        with pytest.raises(dagster.Failure, match="No account number"):
            _common.parse_workbook(
                _LOGGER,
                self._workbook(tmp_path, ""),
                _constants.CANADA,
            )

    def test_refuses_a_workbook_with_no_manifest_date(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The detail sheet carries no date of its own, so without this
        every row would land with a NULL invoice date."""
        with pytest.raises(dagster.Failure, match="No manifest date"):
            _common.parse_workbook(
                _LOGGER,
                self._workbook(tmp_path, _OUR_ACCOUNT, ""),
                _constants.CANADA,
            )


class TestChecks:
    """Tests what the checks report."""

    def test_reconciles_a_row_whose_charges_add_up(self) -> None:
        """The ordinary case across 3,222 real rows."""
        frame = pd.DataFrame(
            {"freight": ["100"], "fuel_surcharge": ["20"], "subtotal": ["120"]}
        )
        assert not _checks._reconcile(
            frame, ["freight", "fuel_surcharge"], "subtotal"
        ).differences

    def test_reports_a_row_missing_a_charge_column(self) -> None:
        """This is what a charge type we have no column for looks
        like: the row stops adding up."""
        frame = pd.DataFrame(
            {"freight": ["100"], "fuel_surcharge": ["20"], "subtotal": ["195"]}
        )
        result = _checks._reconcile(
            frame, ["freight", "fuel_surcharge"], "subtotal"
        )
        assert result.differences == [75.0]

    def test_reports_a_row_with_no_total_to_compare_against(self) -> None:
        """A row whose expected total is missing cannot be reconciled.
        Passing over it silently means a row with no subtotal reconciles
        by never having been looked at."""
        frame = pd.DataFrame({"freight": ["100"], "subtotal": [None]})
        result = _checks._reconcile(frame, ["freight"], "subtotal")
        assert result.without_target == 1
        assert not result.differences

    def test_reports_a_target_column_that_is_not_there(self) -> None:
        """A renamed or dropped total column makes reconciliation
        impossible rather than clean, and no other check covers it."""
        frame = pd.DataFrame({"freight": ["100"]})
        result = _checks._reconcile(frame, ["freight"], "subtotal")
        assert result.target_missing

    def test_ignores_a_carrier_s_rounding(self) -> None:
        """The largest real discrepancy is 29 cents, from the carrier's
        own arithmetic, and must not be reported as our error."""
        frame = pd.DataFrame({"freight": ["100"], "subtotal": ["100.29"]})
        assert not _checks._reconcile(
            frame, ["freight"], "subtotal"
        ).differences

    def test_declares_every_charge_the_carrier_can_bill(self) -> None:
        """SEKO gave us the full list of charges they can raise against
        this account, with the header spellings they would arrive under.

        A charge the table does not name is read from the invoice and
        then dropped by the COPY, so declaring the whole list is what
        makes the first one that arrives land rather than vanish. The
        match is on the exact header, so these spellings are the
        contract -- pinned here because a typo would stay invisible
        until the carrier billed that charge.
        """
        declared = _checks._declared_columns(_constants.UNITED_STATES)
        catalogued = {
            "_2_man_pick_up",
            "beyond_delivery_50_99_mi",
            "beyond_delivery_tier_7",
            "beyond_delivery_tier_8",
            "beyond_pickup_tier_4",
            "beyond_pickup_tier_5",
            "beyond_pickup_tier_7",
            "beyond_pickup_tier_8",
            "reconsignment",
            "special_delivery",
        }
        assert catalogued <= declared

    def test_a_digit_leading_charge_keeps_its_prefix(self) -> None:
        """`2 Man Pick-Up` is why a header may not begin with a digit.
        The column has to be spelled exactly as the normaliser renders
        the header, or the COPY cannot map the two and the charge is
        dropped."""
        assert (
            _checks._parsing.normalise_column("2 Man Pick-Up")
            == "_2_man_pick_up"
        )

    @pytest.mark.parametrize("region", _constants.REGIONS)
    def test_reads_the_declared_columns_from_the_table_definition(
        self, region: _constants.Region
    ) -> None:
        """Taken from the CREATE TABLE script so the two cannot
        drift."""
        declared = _checks._declared_columns(region)
        assert "total_charge" in declared
        assert "_loaded_at" in declared
        assert _checks._parsing.normalise_column(region.key_column) in (
            declared
        )

    def test_selects_the_schema_before_querying(self) -> None:
        """A check opens its own connection, which starts with no schema
        selected, so the unqualified table name in the script would not
        resolve and every post-load check would error."""
        target = _checks._Target(
            _constants.UNITED_STATES, mock.MagicMock(), mock.MagicMock()
        )
        with mock.patch.object(_checks.sn_snowflake, "Client") as built:
            built.return_value.execute_domain_script.return_value = []
            _checks._query(mock.MagicMock(), target, "loaded_row_count", {})
        called = [name for name, _, _ in built.return_value.method_calls]
        assert called.index("create_and_set_schema") < called.index(
            "execute_domain_script"
        )

    def test_builds_every_check_for_a_region(self) -> None:
        """Six per carrier."""
        checks = _checks.build_invoice_checks(_constants.UNITED_STATES)
        assert len(checks) == 6

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [([{"a": 3}], 3), ([(7,)], 7), ([], None), ([(None,)], None)],
    )
    def test_reads_a_result_row_however_the_driver_shapes_it(
        self, rows: list[_checks._Row], expected: object
    ) -> None:
        """Snowflake hands back a mapping or a tuple depending on the
        cursor in use."""
        assert _checks._first_value(rows) == expected


class TestScratchPaths:
    """Tests where a run keeps its working files."""

    def test_gives_each_run_its_own_directory(self) -> None:
        """Several invoices are processed at once."""
        assert _common.scratch_dir("run-a") != _common.scratch_dir("run-b")

    def test_derives_the_csv_name_from_the_invoice(self) -> None:
        """So a check can find the file without the asset passing it."""
        run = mock.MagicMock(spec=dagster.DagsterRun)
        run.run_id = "run-1"
        run.tags = {_common.INVOICE_TAG: "SEK202637-SHA 09-08 $24,840.59.xls"}
        path = _common.gzipped_path_for(run)
        assert "840.59" in path.name
        assert path.name.endswith(".csv.gz")
        assert "run-1" in str(path)


class TestChecksExecute:
    """Runs each check, rather than only the helpers underneath it.

    Every one of these defends money or provenance, so the check itself
    is what has to be exercised: a check can be green because its logic
    is right, or because it never looked.
    """

    @staticmethod
    def _checks_by_name(
        region: _constants.Region,
    ) -> dict[str, dagster.AssetChecksDefinition]:
        """The region's checks, keyed on the name Dagster shows."""
        return {
            list(check.check_specs)[0].name: check
            for check in _checks.build_invoice_checks(region)
        }

    @staticmethod
    def _frame() -> pd.DataFrame:
        """One ordinary US shipment row."""
        return pd.DataFrame(
            {
                "seko_reference": ["SN1"],
                "freight": ["100"],
                "fuel": ["20"],
                "total_charge": ["120"],
            }
        )

    def _run(
        self,
        name: str,
        frame: pd.DataFrame,
        region: _constants.Region = _constants.UNITED_STATES,
    ) -> dagster.AssetCheckResult:
        """One frame-level check against a frame."""
        check = self._checks_by_name(region)[name]
        with mock.patch.object(_checks, "_parsed_rows", return_value=frame):
            with dagster.DagsterInstance.ephemeral() as instance:
                result = check(
                    dagster.build_asset_check_context(instance=instance)
                )
        assert isinstance(result, dagster.AssetCheckResult)
        return result

    def test_charges_reconcile_passes_an_ordinary_invoice(self) -> None:
        """The case that holds across 2,947 real rows."""
        assert self._run("charges_reconcile", self._frame()).passed

    def test_charges_reconcile_catches_a_charge_the_table_lacks(
        self,
    ) -> None:
        """The carrier introduces a charge type. It reaches the CSV but
        not the table, so the loader drops it and its money. Summing the
        invoice's own columns would reconcile the row exactly and pass
        green, which is what this check existed to prevent and did not."""
        frame = self._frame().assign(lift_gate=["85"], total_charge=["205"])
        assert not self._run("charges_reconcile", frame).passed

    def test_total_charge_present_catches_a_missing_total(self) -> None:
        """The figure logistics and finance read this table for."""
        frame = self._frame().assign(total_charge=[None])
        assert not self._run("total_charge_present", frame).passed

    def test_total_charge_present_catches_an_empty_invoice(self) -> None:
        """An empty frame has no row missing a total, so without a row
        count this ERROR-severity check passes an invoice that produced
        nothing at all."""
        result = self._run("total_charge_present", self._frame().iloc[0:0])
        assert not result.passed

    def test_columns_are_declared_catches_an_undeclared_column(
        self,
    ) -> None:
        """Names the column a human has to add to the table."""
        frame = self._frame().assign(lift_gate=["85"])
        result = self._run("columns_are_declared", frame)
        assert not result.passed
        assert "lift_gate" in str(result.metadata["undeclared_columns"])

    def test_columns_are_declared_does_not_report_system_columns(
        self,
    ) -> None:
        """`_loaded_at` and `_file_name` are written by the COPY, so
        neither can be in the parsed CSV and reporting them would put a
        permanent false entry on every run."""
        result = self._run("columns_are_declared", self._frame())
        absent = str(result.metadata["declared_but_absent"])
        assert "_file_name" not in absent
        assert "_loaded_at" not in absent

    def _run_table_check(
        self, name: str, rows: Sequence[object]
    ) -> dagster.AssetCheckResult:
        """One Snowflake-backed check against a stubbed result set."""
        check = self._checks_by_name(_constants.UNITED_STATES)[name]
        # `_run_started_at` reads `context.run`, which Dagster does not
        # provide when a check is invoked directly.
        started = datetime.datetime(2026, 9, 1, tzinfo=datetime.timezone.utc)
        with mock.patch.object(
            _checks, "_run_started_at", return_value=started
        ), mock.patch.object(_checks, "_query", return_value=rows):
            with dagster.DagsterInstance.ephemeral() as instance:
                result = check(
                    dagster.build_asset_check_context(
                        instance=instance,
                        resources={
                            "s3_resource": mock.MagicMock(),
                            "snowflake": mock.MagicMock(),
                        },
                    )
                )
        assert isinstance(result, dagster.AssetCheckResult)
        return result

    def test_invoices_are_arriving_passes_within_the_cadence(self) -> None:
        """Invoices arrive weekly; three days is the ordinary case."""
        assert self._run_table_check("invoices_are_arriving", [(3,)]).passed

    def test_invoices_are_arriving_reports_a_long_gap(self) -> None:
        """Beyond the threshold the rhythm has broken."""
        assert not self._run_table_check(
            "invoices_are_arriving", [(40,)]
        ).passed

    def test_invoices_are_arriving_passes_on_a_first_load(self) -> None:
        """NULL means no load precedes this one, which is the first
        invoice a new deployment loads. There is no rhythm yet to have
        broken, and reporting one would put a red check on every new
        environment's first run."""
        assert self._run_table_check("invoices_are_arriving", [(None,)]).passed

    def test_invoices_are_arriving_bounds_on_this_run_not_the_newest_load(
        self,
    ) -> None:
        """A run that loaded nothing must not look stale.

        The pre-load guard skips an invoice the table already holds, so
        that run makes no load of its own. Excluding the newest load
        regardless would then drop a real one and measure from the load
        before it, reporting a gap that never happened -- on an
        ERROR-severity check. Bounding on the run's start time instead
        keeps a load this run did not make in view.
        """
        sql = pathlib.Path(
            "sharkninja/seko/sql/days_since_last_load.sql"
        ).read_text(encoding="utf-8")
        assert "_loaded_at < '{run_started_at}'" in sql
        assert "max(newest._loaded_at)" not in sql

    def test_table_matches_declaration_passes_when_they_agree(
        self,
    ) -> None:
        """The ordinary case: the table has what the script declares."""
        declared = _checks._declared_columns(_constants.UNITED_STATES)
        rows = [(name,) for name in sorted(declared)]
        assert self._run_table_check("table_matches_declaration", rows).passed

    def test_table_matches_declaration_catches_an_unmigrated_column(
        self,
    ) -> None:
        """The failure no other check can see.

        The table is created with CREATE TABLE IF NOT EXISTS, so adding
        a charge column to the script does nothing to a table that
        already exists. The invoice then carries that charge, the
        contract declares it, reconciliation counts it -- and the COPY,
        which maps onto the columns Snowflake really has, drops it.
        Every other check stays green while the money goes missing.
        """
        declared = _checks._declared_columns(_constants.UNITED_STATES)
        live = sorted(declared - {"field_destroy"})
        result = self._run_table_check(
            "table_matches_declaration", [(name,) for name in live]
        )
        assert not result.passed
        assert "field_destroy" in str(
            result.metadata["declared_but_not_on_table"]
        )

    def test_no_repeated_file_rows_passes_a_single_copy(self) -> None:
        """One COPY, so one `_loaded_at` across the file's rows."""
        with mock.patch.object(
            _common, "required_tag", return_value="SEK1.xls"
        ):
            assert self._run_table_check(
                "no_repeated_file_rows", [(1, 100, 0)]
            ).passed

    def test_no_repeated_file_rows_catches_a_doubled_file(self) -> None:
        """Two COPYs of one file, which is what re-materialising an
        already-loaded invoice does to an append-only table."""
        with mock.patch.object(
            _common, "required_tag", return_value="SEK1.xls"
        ):
            assert not self._run_table_check(
                "no_repeated_file_rows", [(2, 200, 0)]
            ).passed

    def test_no_repeated_file_rows_tolerates_a_repeated_key(self) -> None:
        """A multi-piece shipment legitimately bills one tracking number
        across several lines. Counting distinct keys would call that a
        duplicate and go on doing so for every future run of the check."""
        with mock.patch.object(
            _common, "required_tag", return_value="SEK1.xls"
        ):
            assert self._run_table_check(
                "no_repeated_file_rows", [(1, 100, 0)]
            ).passed


class TestNormaliseDates:
    """Tests converting a sheet's date columns before they reach a COPY."""

    def test_rewrites_every_date_column(self) -> None:
        """Snowflake rejects a whole COPY over one cell it cannot read,
        so a day-first date has to be converted rather than passed on."""
        frame = pd.DataFrame(
            {"ship_date": ["19-02-2026"], "del_date": ["2026-03-03"]}
        )
        out = _common._normalise_dates(frame, _LOGGER, "invoice.xlsx")
        assert out["ship_date"].iloc[0] == "2026-02-19"
        assert out["del_date"].iloc[0] == "2026-03-03"

    def test_nulls_a_date_that_cannot_exist(self) -> None:
        """One invoice bills a delivery on the 31st of June. Keeping the
        cell would fail the COPY and cost the whole invoice."""
        frame = pd.DataFrame({"del_date": ["06-31-2026"]})
        out = _common._normalise_dates(frame, _LOGGER, "invoice.xlsx")
        assert out["del_date"].iloc[0] is None

    def test_leaves_a_column_that_is_not_a_date(self) -> None:
        """`last_update` contains the word but is not a date column, and
        converting it would blank whatever it holds."""
        frame = pd.DataFrame({"last_update": ["by hand"]})
        out = _common._normalise_dates(frame, _LOGGER, "invoice.xlsx")
        assert out["last_update"].iloc[0] == "by hand"


class TestAlreadyLoadedGuard:
    """Tests the count the load asset decides on."""

    def test_reports_what_the_table_already_holds(self) -> None:
        """The table is append-only, so a second COPY of one invoice
        doubles it. This is what stops that."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(59,)]
        assert (
            _common._rows_already_loaded(
                client, _constants.UNITED_STATES, "SEK1.xls"
            )
            == 59
        )

    def test_reports_nothing_for_an_invoice_never_loaded(self) -> None:
        """The ordinary case, which must not be mistaken for a reload."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = []
        assert (
            _common._rows_already_loaded(
                client, _constants.UNITED_STATES, "SEK1.xls"
            )
            == 0
        )

    def test_asks_about_this_invoice_only(self) -> None:
        """Scoped to the file, because a correction invoice legitimately
        re-bills a shipment an earlier one already carried."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(0,)]
        _common._rows_already_loaded(
            client, _constants.CANADA, "INVOICE_-_001.xlsx"
        )
        _, mapping = client.execute_domain_script.call_args.args
        assert mapping["file_name"] == "INVOICE_-_001.xlsx"


class TestRowsLoaded:
    """Tests what the load asset does with the count it reads back."""

    def test_reports_the_rows_an_invoice_contributed(self) -> None:
        """The line a prod-support engineer reads."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(59,)]
        context = mock.MagicMock()
        _common._log_rows_loaded(
            context, client, _constants.UNITED_STATES, "SEK1.xls", 0
        )
        assert context.log.info.called

    def test_reports_only_what_this_copy_added(self) -> None:
        """A forced reload runs against a table that already holds the
        invoice. Reporting the table's total for that file would count
        rows that were there all along and read as success whether or
        not this COPY appended anything."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(80,)]
        context = mock.MagicMock()
        _common._log_rows_loaded(
            context, client, _constants.UNITED_STATES, "SEK1.xls", 59
        )
        assert context.log.info.call_args.args[1] == 21

    def test_fails_when_a_forced_reload_added_nothing(self) -> None:
        """The COPY carries no FORCE, so Snowflake skips an object whose
        ETag it has already loaded. Re-copying an unchanged invoice adds
        nothing -- which is also why deleting the rows by hand and
        re-running does not bring them back. The cumulative count would
        have reported the rows that were always there and passed."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(59,)]
        with pytest.raises(dagster.Failure, match="added no rows"):
            _common._log_rows_loaded(
                mock.MagicMock(),
                client,
                _constants.UNITED_STATES,
                "SEK1.xls",
                59,
            )

    def test_fails_when_the_copy_moved_nothing(self) -> None:
        """The guard above already returned for an invoice the table
        holds, so nothing loaded here means the COPY itself moved
        nothing -- Snowflake skipping an object whose ETag it has seen
        while the table no longer holds those rows, or a workbook with
        no shipment rows. Succeeding would report an invoice as landed
        when none of it did, and no table check can see it: zero load
        events reads exactly like never loaded."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(0,)]
        with pytest.raises(dagster.Failure):
            _common._log_rows_loaded(
                mock.MagicMock(),
                client,
                _constants.UNITED_STATES,
                "SEK1.xls",
                0,
            )


class TestExtractMember:
    """Tests reading one workbook out of a downloaded archive."""

    def _archive(self, tmp_path: pathlib.Path, member: str) -> pathlib.Path:
        """An archive holding one named member."""
        path = tmp_path / "Manifest-2026.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr(member, b"workbook bytes")
        return path

    def test_reads_a_member_from_a_folder(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Eight months of history arrived in month subfolders."""
        member = "Manifest-2026/Jul-2026/SEK202629.xls"
        archive = self._archive(tmp_path, member)
        out = _common._extract_member(archive, member, tmp_path, _LOGGER)
        assert out.read_bytes() == b"workbook bytes"

    def test_writes_under_the_basename_only(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A member name is chosen by whoever built the archive, so the
        folders in it must never steer where the file is written."""
        member = "../../escaped.xls"
        archive = self._archive(tmp_path, member)
        out = _common._extract_member(archive, member, tmp_path, _LOGGER)
        assert out.parent == tmp_path
        assert out.name == "escaped.xls"

    def test_refuses_a_member_that_unpacks_without_end(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Archive bytes come from outside.

        A zip states its own uncompressed sizes, so those headers cannot
        be the limit: a member claiming to be small and expanding
        without end would fill the worker's disk and take down every run
        sharing it. The ceiling is counted on the bytes actually
        written, and the part-written file is removed.
        """
        monkeypatch.setattr(_constants, "MAX_MEMBER_BYTES", 4096)
        archive = tmp_path / "bomb.zip"
        with zipfile.ZipFile(
            archive, "w", compression=zipfile.ZIP_DEFLATED
        ) as handle:
            # Compresses to almost nothing; expands past the ceiling.
            handle.writestr("big.xls", b"x" * (64 * 1024))
        with pytest.raises(dagster.Failure, match="unpacks past"):
            _common._extract_member(archive, "big.xls", tmp_path, _LOGGER)
        assert not (tmp_path / "big.xls").exists()

    def test_extracts_a_member_within_the_ceiling(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The real ones are a megabyte; the ceiling is sixty times
        that, so an ordinary invoice never meets it."""
        archive = tmp_path / "ordinary.zip"
        with zipfile.ZipFile(archive, "w") as handle:
            handle.writestr("SEK1.xls", b"x" * (2 * 1024 * 1024))
        out = _common._extract_member(archive, "SEK1.xls", tmp_path, _LOGGER)
        assert out.stat().st_size == 2 * 1024 * 1024

    def test_fails_on_an_archive_it_cannot_read(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A truncated download must not look like an empty archive."""
        broken = tmp_path / "broken.zip"
        broken.write_bytes(b"not a zip")
        with pytest.raises(dagster.Failure):
            _common._extract_member(broken, "x.xls", tmp_path, _LOGGER)


class TestNormaliseNumbers:
    """Tests converting a sheet's numeric columns before a COPY."""

    @staticmethod
    def _run(frame: pd.DataFrame) -> pd.DataFrame:
        """The frame as the US chain would normalise it."""
        return _common._normalise_numbers(
            frame, _constants.UNITED_STATES, _LOGGER, "invoice.xls"
        )

    def test_reads_a_charge_written_with_money_formatting(self) -> None:
        """A cell someone formatted as text arrives with its symbols
        attached. Handing that to Snowflake aborts the whole COPY."""
        out = self._run(pd.DataFrame({"freight": ["$1,234.56"]}))
        assert out["freight"].iloc[0] == 1234.56

    def test_reads_a_parenthesised_amount_as_a_credit(self) -> None:
        """Parentheses mean a negative amount, as on any invoice. Read
        as unreadable and dropped, the row would sum a hundred and
        twenty dollars too high and the reconciliation check would
        report it without saying why."""
        out = self._run(pd.DataFrame({"freight": ["(120.00)"]}))
        assert out["freight"].iloc[0] == -120.0

    def test_nulls_a_charge_it_cannot_read(self) -> None:
        """Something that is not a number at all still costs its own
        field rather than the whole COPY."""
        out = self._run(pd.DataFrame({"freight": ["see note"]}))
        assert out["freight"].iloc[0] is None

    def test_leaves_a_text_column_alone(self) -> None:
        """`pod_name` is not a number and converting it would blank
        whatever the carrier wrote there."""
        out = self._run(pd.DataFrame({"pod_name": ["J. SMITH"]}))
        assert out["pod_name"].iloc[0] == "J. SMITH"

    def test_leaves_a_date_column_alone(self) -> None:
        """Dates are already normalised by the time this runs, and
        reading one as a number would null every one of them."""
        out = self._run(pd.DataFrame({"ship_date": ["2026-02-19"]}))
        assert out["ship_date"].iloc[0] == "2026-02-19"

    def test_covers_a_charge_type_the_table_has_just_declared(
        self,
    ) -> None:
        """The column set is read from the DDL, so a charge added to the
        table is rescued from the moment it is declared rather than when
        someone remembers a second list."""
        declared = _common.numeric_columns("seko_us_shipment_invoice")
        assert "field_destroy" in declared
        out = self._run(pd.DataFrame({"field_destroy": ["$75.00"]}))
        assert out["field_destroy"].iloc[0] == 75.0

    def test_does_not_claim_a_column_of_another_region(self) -> None:
        """`fuel_surcharge` is Canadian and `fuel` is American; reading
        one table's DDL must not pick up the other's columns."""
        american = _common.numeric_columns("seko_us_shipment_invoice")
        canadian = _common.numeric_columns("seko_ca_shipment_invoice")
        assert "fuel" in american and "fuel" not in canadian
        assert "tax" in canadian and "tax" not in american


class TestRunRequestRetries:
    """Tests that a failed run can actually be retried."""

    def test_retries_from_the_beginning(self) -> None:
        """Dagster's default retries from the failed step, reloading the
        previous run's outputs. This chain passes local file paths
        between steps and a retry runs in a new container, where that
        path does not exist -- so the default would fail on every
        attempt and the retries would do nothing at all."""
        assert _constants.RUN_RETRY_STRATEGY == "ALL_STEPS"
