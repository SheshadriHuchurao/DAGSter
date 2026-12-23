"""Tests routing. An attachment loads when one feed claims it. It goes
to quarantine when no feed or more than one feed claims it."""

from typing import Final

import pytest

from sharkninja.vendor_email import _feeds, _graph, _matching
from tests.unit.vendor_email import _helpers

_INVENTORY_ALIAS: Final = "smarketing+inv@sharkninja.com"
_PICKSLIPS: Final = _helpers.feed()
_INVENTORY: Final = _helpers.feed(
    feed_id="acme_inventory",
    aliases=(_INVENTORY_ALIAS,),
    attachment_globs=("inventory_*.csv",),
    file_format="csv",
)
_FEEDS: Final = (_PICKSLIPS, _INVENTORY)


def _decide(
    message: _graph.Message,
    feeds: tuple[_feeds.Feed, ...] = _FEEDS,
) -> _matching.Decision:
    """The decision for the message's first attachment."""
    return _matching.decide(message, message.attachments[0], feeds)


class TestSenderGlobs:
    """Tests that a sender restriction on a name holds for every glob."""

    def test_an_overlapping_unrestricted_glob_does_not_lift_it(self) -> None:
        """`*.xlsx` also takes the name, but `pick slip_*` has a sender list."""
        feed = _PICKSLIPS._replace(
            attachment_globs=("*.xlsx", "pick slip_*.xlsx"),
            sender_globs=(("pick slip_*.xlsx", ("boss@acme.example",)),),
        )
        decision = _decide(_helpers.message(_helpers.attachment()), (feed,))
        assert decision.action == "quarantine"


class TestLoads:
    """Tests the one outcome that starts a load."""

    def test_a_report_sent_inline_is_routed_like_any_file(self) -> None:
        """A mail client can mark a report inline. The report still loads,
        and cleanup keeps its message until then."""
        report = _helpers.attachment(is_inline=True)
        decision = _decide(_helpers.message(report))
        assert (decision.action, decision.feed) == ("load", _PICKSLIPS)

    def test_a_spoofed_sender_is_quarantined_not_loaded(self) -> None:
        """The sender chooses the From address. Exchange's verdict tells a
        spoofed sender from the vendor."""
        decision = _decide(_helpers.message(authentication_failed=True))
        assert decision.action == "quarantine"
        assert "compauth=fail" in decision.reason
        assert decision.candidates == (_PICKSLIPS.feed_id,)

    def test_alias_sender_and_pattern_route_to_one_feed(self) -> None:
        """The ordinary case."""
        decision = _decide(_helpers.message())
        assert decision.action == "load"
        assert decision.feed == _PICKSLIPS
        assert decision.alias == _helpers.ALIAS

    def test_matching_ignores_case_everywhere(self) -> None:
        """Vendors and Exchange change case freely."""
        decision = _decide(
            _helpers.message(
                _helpers.attachment("PICK SLIP_X.XLSX"),
                sender="Reports@ACME.Example",
                recipients=("SMarketing+ACME@SharkNinja.com",),
            )
        )
        assert decision.feed == _PICKSLIPS

    def test_an_alias_among_other_recipients_still_routes(self) -> None:
        """To and Cc are one set, so an alias only copied counts."""
        decision = _decide(
            _helpers.message(recipients=("ops@acme.example", _helpers.ALIAS))
        )
        assert decision.feed == _PICKSLIPS

    def test_two_aliases_route_each_attachment_to_its_own_feed(self) -> None:
        """One message can carry two feeds' files."""
        message = _helpers.message(
            _helpers.attachment("Pick Slip_1.xlsx"),
            _helpers.attachment("Inventory_1.csv", identifier="att-2"),
            recipients=(_helpers.ALIAS, _INVENTORY_ALIAS),
        )
        feeds = [
            _matching.decide(message, attachment, _FEEDS).feed
            for attachment in message.attachments
        ]
        assert feeds == [_PICKSLIPS, _INVENTORY]


class TestQuarantines:
    """Tests what lands in quarantine rather than in a table."""

    def test_a_look_alike_domain_is_not_the_vendor(self) -> None:
        """An anchored suffix rejects a domain anyone can register."""
        for sender in (
            "reports@acme.example.evil",
            "reports@mail.acme.example",
        ):
            decision = _decide(_helpers.message(sender=sender))
            assert decision.action == "quarantine"
            assert "sender" in decision.reason

    def test_a_person_forwarding_by_hand_is_quarantined(self) -> None:
        """A SharkNinja address is not a vendor sender of the feed."""
        decision = _decide(_helpers.message(sender="jane@sharkninja.com"))
        assert decision.action == "quarantine"

    def test_an_alias_no_feed_uses_is_quarantined(self) -> None:
        """Mail to an alias that no feed uses is quarantined, not lost."""
        decision = _decide(
            _helpers.message(
                recipients=("smarketing+newvendor@sharkninja.com",)
            )
        )
        assert (decision.action, decision.alias) == (
            "quarantine",
            "smarketing+newvendor@sharkninja.com",
        )
        assert "no feed uses" in decision.reason

    def test_a_name_matching_no_pattern_is_quarantined(self) -> None:
        """A vendor renaming its report must not be dropped silently."""
        decision = _decide(
            _helpers.message(_helpers.attachment("Renamed report.xlsx"))
        )
        assert (decision.action, decision.candidates) == (
            "quarantine",
            ("acme_pickslip",),
        )
        assert "pattern" in decision.reason

    def test_two_matching_feeds_quarantine_naming_both(self) -> None:
        """A file that two feeds claim goes to quarantine, naming both."""
        twin = _PICKSLIPS._replace(
            feed_id="acme_twin", attachment_globs=("pick*.xlsx",)
        )
        decision = _decide(_helpers.message(), (_PICKSLIPS, twin))
        assert decision.action == "quarantine"
        assert decision.candidates == ("acme_pickslip", "acme_twin")

    def test_a_quarantine_names_the_feed_alias_not_another(self) -> None:
        """An unknown co-recipient alias that sorts first is not recorded."""
        item = _helpers.attachment(
            "Fwd.msg", odata_type="#microsoft.graph.itemAttachment"
        )
        recipients = ("smarketing+aaa@sharkninja.com", _helpers.ALIAS)
        for message in (
            _helpers.message(item, recipients=recipients),
            _helpers.message(
                _helpers.attachment("Renamed report.xlsx"),
                recipients=recipients,
            ),
            _helpers.message(
                recipients=recipients, authentication_failed=True
            ),
        ):
            decision = _decide(message)
            assert (decision.action, decision.alias) == (
                "quarantine",
                _helpers.ALIAS,
            )

    def test_the_alias_is_the_one_whose_sender_matches(self) -> None:
        """With two known aliases, the alias of the feed that the sender
        passes is recorded."""
        recipients = (_helpers.ALIAS, _INVENTORY_ALIAS)
        inventory_only = _INVENTORY._replace(senders=("x@inv.example",))
        decision = _decide(
            _helpers.message(
                _helpers.attachment("Renamed.xlsx"),
                sender="x@inv.example",
                recipients=recipients,
            ),
            (_PICKSLIPS, inventory_only),
        )
        assert (decision.alias, decision.candidates) == (
            _INVENTORY_ALIAS,
            ("acme_inventory",),
        )

    def test_an_inline_attached_message_is_quarantined(self) -> None:
        """An attached message is quarantined even when it is inline."""
        item = _helpers.attachment(
            "Fwd", odata_type="#microsoft.graph.itemAttachment", is_inline=True
        )
        assert _decide(_helpers.message(item)).action == "quarantine"

    def test_an_attached_message_is_quarantined(self) -> None:
        """A forwarded `.msg` is not opened. The feed it was sent to is
        named, for whoever relaunches it."""
        item = _helpers.attachment(
            "Fwd.msg", odata_type="#microsoft.graph.itemAttachment"
        )
        decision = _decide(_helpers.message(item))
        assert (decision.action, decision.candidates) == (
            "quarantine",
            ("acme_pickslip",),
        )


class TestIgnores:
    """Tests what is neither loaded nor quarantined."""

    def test_mail_without_an_alias_is_ignored(self) -> None:
        """The mailbox is mostly marketing mail."""
        decision = _decide(
            _helpers.message(recipients=("smarketing@sharkninja.com",))
        )
        assert (decision.action, decision.reason) == ("ignore", "no alias")

    def test_an_inline_file_named_like_no_report_is_ignored(self) -> None:
        """An embedded part that no feed's pattern takes is body, not a
        delivery."""
        part = _helpers.attachment("invite.ics", is_inline=True)
        assert _decide(_helpers.message(part)).action == "ignore"

    def test_inline_images_are_ignored_even_on_an_alias(self) -> None:
        """Signature logos must never raise a quarantine."""
        logo = _helpers.attachment(
            "image001.png", content_type="image/png", is_inline=True
        )
        assert _decide(_helpers.message(logo)).action == "ignore"

    def test_an_attached_image_matching_no_feed_is_ignored(self) -> None:
        """A mail client can attach a logo instead of inlining it."""
        logo = _helpers.attachment("logo.png", content_type="image/png")
        assert _decide(_helpers.message(logo)).action == "ignore"


_STOCK_SENDER: Final = "no-reply@acme.example"
_STOCK: Final = _helpers.feed(
    feed_id="acme_stock",
    aliases=(),
    senders=(_STOCK_SENDER,),
    attachment_globs=("stock_*.csv",),
    file_format="csv",
)
_WITH_STOCK: Final = (*_FEEDS, _STOCK)


def _from_stock(
    *attachments: _graph.Attachment,
    recipients: tuple[str, ...] = (),
    authentication_failed: bool = False,
) -> _graph.Message:
    """A message from the sender-routed feed's sender, by default with no
    listed recipient at all, as a BCC arrives."""
    return _helpers.message(
        *(attachments or (_helpers.attachment("Stock_20261007.csv"),)),
        sender=_STOCK_SENDER,
        recipients=recipients,
        authentication_failed=authentication_failed,
    )


class TestSenderRouted:
    """Tests feeds that no plus-alias reaches, routed by From address."""

    def test_the_sender_and_pattern_load_without_any_alias(self) -> None:
        """A BCC lists no recipient, so the sender has to route it."""
        decision = _decide(_from_stock(), _WITH_STOCK)
        assert (decision.action, decision.feed, decision.alias) == (
            "load",
            _STOCK,
            "",
        )

    def test_recipients_other_than_feed_aliases_are_irrelevant(
        self,
    ) -> None:
        """A plain address, or a plus-alias no feed knows, does not stop
        the sender from routing."""
        for recipients in (
            ("smarketing@sharkninja.com",),
            ("smarketing+unknown@sharkninja.com",),
        ):
            decision = _decide(_from_stock(recipients=recipients), _WITH_STOCK)
            assert decision.feed == _STOCK

    def test_the_sender_is_compared_as_a_whole_address(self) -> None:
        """The match ignores letter case. Another address on the domain
        is not the report platform of the vendor."""
        assert (
            _decide(
                _helpers.message(
                    _helpers.attachment("STOCK_1.CSV"),
                    sender="No-Reply@ACME.example",
                    recipients=(),
                ),
                _WITH_STOCK,
            ).feed
            == _STOCK
        )
        decision = _decide(
            _helpers.message(
                _helpers.attachment("Stock_1.csv"),
                sender="jane@acme.example",
                recipients=(),
            ),
            _WITH_STOCK,
        )
        assert (decision.action, decision.reason) == ("ignore", "no alias")

    def test_a_renamed_file_from_the_sender_is_quarantined(self) -> None:
        """A vendor renaming its report must not be dropped silently."""
        decision = _decide(
            _from_stock(_helpers.attachment("Stock levels.csv")), _WITH_STOCK
        )
        assert decision.action == "quarantine"
        assert decision.reason == "acme_stock: name does not match"
        assert decision.alias == ""

    def test_a_spoofed_sender_is_quarantined_not_loaded(self) -> None:
        """The From address is all that routes it, so Exchange's verdict
        matters most here."""
        decision = _decide(
            _from_stock(authentication_failed=True), _WITH_STOCK
        )
        assert decision.action == "quarantine"
        assert "compauth=fail" in decision.reason
        assert decision.candidates == ("acme_stock",)

    def test_two_sender_routed_feeds_matching_quarantine_naming_both(
        self,
    ) -> None:
        """Overlapping patterns are caught at run time, as for aliases."""
        twin = _STOCK._replace(
            feed_id="acme_twin", attachment_globs=("*.csv",)
        )
        decision = _decide(_from_stock(), (_STOCK, twin))
        assert decision.action == "quarantine"
        assert decision.candidates == ("acme_stock", "acme_twin")

    def test_an_attached_message_from_the_sender_is_quarantined(
        self,
    ) -> None:
        """The sender stands in for a feed alias, so a forwarded `.msg`
        is quarantined as it would be on one."""
        item = _helpers.attachment(
            "Fwd.msg", odata_type="#microsoft.graph.itemAttachment"
        )
        decision = _decide(_from_stock(item), _WITH_STOCK)
        assert (decision.action, decision.reason) == (
            "quarantine",
            "an attached message rather than a file",
        )

    def test_inline_parts_and_images_follow_the_alias_rules(self) -> None:
        """A logo is ignored. A report marked inline is still a report."""
        logo = _helpers.attachment(
            "image001.png", content_type="image/png", is_inline=True
        )
        attached_logo = _helpers.attachment(
            "logo.png", content_type="image/png"
        )
        report = _helpers.attachment("Stock_1.csv", is_inline=True)
        assert _decide(_from_stock(logo), _WITH_STOCK).action == "ignore"
        assert (
            _decide(_from_stock(attached_logo), _WITH_STOCK).action == "ignore"
        )
        assert _decide(_from_stock(report), _WITH_STOCK).feed == _STOCK

    def test_a_feed_alias_takes_precedence_over_the_sender(self) -> None:
        """On a message with a feed alias, alias routing decides. The
        sender-routed feed is not a candidate."""
        aliased = _from_stock(recipients=(_helpers.ALIAS,))
        decision = _decide(aliased, _WITH_STOCK)
        assert decision.action == "quarantine"
        assert "pattern" in decision.reason
        assert decision.alias == _helpers.ALIAS


_INVOICES: Final = _helpers.feed(ignored_globs=("* invoice *.pdf",))
_STOCK_WITH_PDFS: Final = _STOCK._replace(ignored_globs=("* pod.pdf",))


class TestFilesBesideTheReport:
    """Tests non-data files a vendor routinely sends with its report."""

    def test_the_vendors_own_pdf_beside_its_report_is_ignored(self) -> None:
        """The alias, the sender and the feed's ignored pattern."""
        pdf = _helpers.attachment(
            "092726 Shark MSH Invoice MF3102370.pdf",
            content_type="application/pdf",
        )
        decision = _decide(_helpers.message(pdf), (_INVOICES, _INVENTORY))
        assert (decision.action, decision.reason, decision.alias) == (
            "ignore",
            "a file acme_pickslip sends beside its report",
            _helpers.ALIAS,
        )
        assert _matching.ignored_beside_report(
            pdf, (_INVOICES,), (_INVOICES, _INVENTORY)
        )
        attached_message = pdf._replace(
            odata_type="#microsoft.graph.itemAttachment"
        )
        assert not _matching.ignored_beside_report(
            attached_message, (_INVOICES,), (_INVOICES, _INVENTORY)
        )

    def test_a_staff_forward_of_the_same_file_is_quarantined(self) -> None:
        """Only the vendor's own senders' files are routine."""
        pdf = _helpers.attachment("1 Shark MSH Invoice MF1.pdf")
        decision = _decide(
            _helpers.message(pdf, sender="someone@sharkninja.com"),
            (_INVOICES, _INVENTORY),
        )
        assert decision.action == "quarantine"

    def test_a_file_no_ignored_pattern_takes_is_quarantined(self) -> None:
        """Any other file beside the report is quarantined."""
        other = _helpers.attachment("1 Shark MSH Credit Note.pdf")
        decision = _decide(_helpers.message(other), (_INVOICES, _INVENTORY))
        assert decision.action == "quarantine"

    def test_the_ignoring_feeds_alias_is_recorded(self) -> None:
        """Both aliases take the sender. The alias is the ignoring feed's."""
        pdf = _helpers.attachment("1 Shark MSH Invoice MF1.pdf")
        inventory = _INVENTORY._replace(ignored_globs=("* invoice *.pdf",))
        message = _helpers.message(
            pdf, recipients=(_helpers.ALIAS, _INVENTORY_ALIAS)
        )
        decision = _decide(message, (_PICKSLIPS, inventory))
        assert (decision.action, decision.reason, decision.alias) == (
            "ignore",
            "a file acme_inventory sends beside its report",
            _INVENTORY_ALIAS,
        )

    def test_a_sender_routed_feeds_pdf_is_ignored(self) -> None:
        """The sender stands in for the alias."""
        pod = _helpers.attachment("TLLU4553058 POD.pdf")
        decision = _decide(_from_stock(pod), (*_FEEDS, _STOCK_WITH_PDFS))
        assert (decision.action, decision.reason, decision.alias) == (
            "ignore",
            "a file acme_stock sends beside its report",
            "",
        )


_DRAYAGE: Final = ("smarketing+drayagefiles@sharkninja.com",)
_TRINIUM: Final = "trinium@nfiindustries.com"
_DSV_CYCLE: Final = ("smarketing+dsvdailycycle@sharkninja.com",)
_NFI_CYCLE: Final = (
    "smarketing+nfiolicycle@sharkninja.com",
    "smarketing+nfiontariocycle@sharkninja.com",
)
_NFI_CYCLE_607: Final = (
    "Report view of WM-SHK-INV116 Cycle Count Detail Report(607- 1AMEST).xlsx"
)


_DELMAR: Final = ("smarketing+delmarmxlogis@sharkninja.com",)
_PARCEL: Final = ("smarketing+motivparcel@sharkninja.com",)
_UNIS_REPORT: Final = (
    "Pick Slip Status Report_20261007103000_2026-10-07_"
    "03300030515.446411580316255.xlsx"
)
_XPO: Final = ("smarketing+xpopick@sharkninja.com",)

# (sender, recipients, attachment name, outcome) cases from the census.
# A `load:` outcome names the feed.
_LIVE_ROUTES: Final = (
    # Athena mails no alias. Only its sender counts.
    (
        "no_reply@sharkninja.com",
        (),
        "Real Available Stock B2C.csv",
        "load:athena_stock",
    ),
    (
        "no_reply@sharkninja.com",
        ("someone@sharkninja.com",),
        "Real Available Stock B2C.csv",
        "load:athena_stock",
    ),
    (
        "no_reply@sharkninja.com",
        (),
        "Real Available Stock B2B.csv",
        "quarantine",
    ),
    ("someone@sharkninja.com", (), "Real Available Stock B2C.csv", "ignore"),
    # Delmar's name is typed by hand; every observed spelling loads.
    *(
        (
            "casillas.daniela@delmarcargo.com",
            _DELMAR,
            name,
            "load:delmar_container_report",
        )
        for name in (
            "Delmar Container Report.xlsx",
            "Delmar Container Report..xlsx",
            "Delmr Container Report..xlsx",
            "Container Report..xlsx",
            "Delmar Contaner Report.xlsx",
            "Delmar Report.xlsx",
            # `Delmar` can sit between `Container` and `Report`.
            "Container Delmar Report..xlsx",
            "Container Delmar Report.xlsx",
        )
    ),
    (
        "casillas.daniela@delmarcargo.com",
        _DELMAR,
        "Delmar Invoice.xlsx",
        "quarantine",
    ),
    # Any Delmar sender loads the report.
    (
        "resendiz.rosa@delmarcargo.com",
        _DELMAR,
        "Delmar Container Report..xlsx",
        "load:delmar_container_report",
    ),
    # NFI rewords the name, but the report code and site name one feed.
    # Another site's report does not load.
    *(
        ("sci2022@nfiindustries.com", (), name, "load:nfi_607_pickslip")
        for name in (
            "Report view of WM-SHK-OUT110 Pickslip Report(607-2 hour).csv",
            "Report view of WM-SHK-OUT110 Pickslip Report"
            "(shrk607-Eevery 2 hours).csv",
        )
    ),
    (
        "sci2022@nfiindustries.com",
        (),
        "Report view of WM-SHK-OUT110 Pickslip Report(SHRK220 - 2 hour).csv",
        "quarantine",
    ),
    # DSV's daily shipping logs beside the D2C pick lists are not data.
    *(
        (
            "warehouse.prdd@dsv.com",
            ("smarketing+dsvd2cpickslip@sharkninja.com",),
            f"CASHRKON_{site}_Dropship_Shipping_Log_09112026.csv",
            "ignore",
        )
        for site in ("AMACDS", "COSCDS")
    ),
    (
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvd2cpickslip@sharkninja.com",),
        "CASHRKON_D2C_Dropship_Pick_List_09112026_1105.xls",
        "load:dsv_pickslip_d2c",
    ),
    # One drayage alias carries every carrier. Sender and name split them.
    (
        "noreply@bigftransportllc.com",
        _DRAYAGE,
        "bigf_daily_report_20261008_120059_evt.csv",
        "load:drayage_bigf",
    ),
    (
        _TRINIUM,
        _DRAYAGE,
        "sn_pm_daily_report_20261008_121922_evt.csv",
        "load:drayage_cf",
    ),
    (
        _TRINIUM,
        _DRAYAGE,
        "sn1183dailyreport_20261008_120723_evt.csv",
        "load:drayage_nfi_cmi",
    ),
    (
        _TRINIUM,
        _DRAYAGE,
        "sn_1202_daily_report_20261008_120820_evt.csv",
        "load:drayage_nfi_newark",
    ),
    (
        "no-reply@item.com",
        _DRAYAGE,
        "UNIS_Drayage_20261008_192359_UNIS_TRANSPORTATION.csv",
        "load:drayage_unis_transportation",
    ),
    (
        "no-reply@item.com",
        _DRAYAGE,
        "UNIS_Drayage_20260723_060415_UNISTRANSPORTATION.csv",
        "load:drayage_unis_transportation",
    ),
    (
        "antonio.carlosbula@nfiindustries.com",
        _DRAYAGE,
        "SN DAILY REPORT 20261008_112007.csv",
        "load:drayage_nfi_ontario",
    ),
    (
        "anthony.villar@nfiindustries.com",
        _DRAYAGE,
        "SN DAILY REPORT 20260917_162401.csv",
        "load:drayage_nfi_ontario",
    ),
    # Carmel's mailer addresses no plus-alias.
    (
        "ccsadmin@compcareservices.com",
        (),
        "SharkNinjaCarmel20261008.csv",
        "load:drayage_carmel",
    ),
    # PDFs, hand-edited copies and a wrong sender never load. NFI
    # Ontario's own proofs of delivery are ignored.
    (
        "pnutkevitch@sharkninja.com",
        _DRAYAGE,
        "TLLU4553058 POD.pdf",
        "quarantine",
    ),
    (
        "pnutkevitch@sharkninja.com",
        _DRAYAGE,
        "SN DAILY REPORT 20261002_093335.csv",
        "quarantine",
    ),
    (
        "pnutkevitch@sharkninja.com",
        _DRAYAGE,
        "SN DAILY REPORT Priority as of 9.23.csv",
        "quarantine",
    ),
    (
        _TRINIUM,
        _DRAYAGE,
        "bigf_daily_report_20261008_120059_evt.csv",
        "quarantine",
    ),
    (
        "anthony.villar@nfiindustries.com",
        _DRAYAGE,
        "TLLU4553058 POD.pdf",
        "ignore",
    ),
    (
        "anthony.villar@nfiindustries.com",
        _DRAYAGE,
        "TIIU6005236  POD.pdf",
        "ignore",
    ),
    # DSV Ontario's reports, the cycle count's hand-made suffixes too.
    (
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvinventoryactivity@sharkninja.com",),
        "CASHRKON_CAMIL02_07102026_672shr0011_daily_inventory_activity.csv",
        "load:dsv_inventory_activity",
    ),
    (
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvadjustment@sharkninja.com",),
        "CASHRKON_CAMIL02_07102026_672shr0031_daily_IC_adjustment_report.csv",
        "load:dsv_ic_adjustment",
    ),
    (
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvinventorydetail@sharkninja.com",),
        "CASHRKON_WMS_INV_RPT_07102026.csv",
        "load:dsv_inventory_detail",
    ),
    (
        "amar.ramchandani@ca.dsv.com",
        _DSV_CYCLE,
        "CASHRKON_CAMIL02_09282026_Daily_Cycle_Count_Report.csv",
        "load:dsv_cycle_count",
    ),
    (
        "amar.ramchandani@ca.dsv.com",
        _DSV_CYCLE,
        "CASHRKON_CAMIL02_09282026_Daily_Cycle_Count_Report -Sept 30.csv",
        "load:dsv_cycle_count",
    ),
    (
        "pawanbir.kaur@dsv.com",
        _DSV_CYCLE,
        "CASHRKON_CAMIL02_09282026_Daily_Cycle_Count_Report (2) (1).csv",
        "load:dsv_cycle_count",
    ),
    # A person's forward, a planning workbook, a report DSV renamed.
    (
        "sam.ducker@sharkninja.com",
        _DSV_CYCLE,
        "CASHRKON_CAMIL02_09282026_Daily_Cycle_Count_Report (2).csv",
        "quarantine",
    ),
    (
        "mazdad.anklesaria@sharkninja.com",
        _DSV_CYCLE,
        "DSV A SKUs.xlsx",
        "quarantine",
    ),
    (
        "amar.ramchandani@ca.dsv.com",
        _DSV_CYCLE,
        "DSV Cycle Count.csv",
        "quarantine",
    ),
    # MX1 has sent both names, so both must load.
    (
        "score-noreply@dhl.com",
        ("smarketing+mx1b2binv@sharkninja.com",),
        "Snapshot+Inventory.xlsx",
        "load:mx1_inventory",
    ),
    (
        "score-noreply@dhl.com",
        ("smarketing+mx1b2binv@sharkninja.com",),
        "Snapshot+Inventory+2.xlsx",
        "load:mx1_inventory",
    ),
    (
        "score-noreply@dhl.com",
        ("smarketing+mx1b2binv@sharkninja.com",),
        "Inventory Snapshot.xlsx",
        "quarantine",
    ),
    # QuickBox's workbook loads. Its invoice PDFs are ignored, and any
    # other file is quarantined.
    (
        "gcastaneda@quickbox.com",
        _PARCEL,
        "260927 MFALS_Shark_Ninja_DPP_Invoice_vshare.xlsx",
        "load:motivational_small_parcel_invoice",
    ),
    (
        "bnissler@quickbox.com",
        _PARCEL,
        "260913 MFALS_Shark_Ninja_DPP_Invoice_vshare.xlsx",
        "load:motivational_small_parcel_invoice",
    ),
    (
        "gcastaneda@quickbox.com",
        _PARCEL,
        "251031 MFALS_Shark_Ninja_October_5_DPP_Invoice_vshare revised.xlsx",
        "load:motivational_small_parcel_invoice",
    ),
    (
        "gcastaneda@quickbox.com",
        _PARCEL,
        "092726 Shark MSH Invoice MF3102370.pdf",
        "ignore",
    ),
    (
        "gcastaneda@quickbox.com",
        _PARCEL,
        "260830 Shark MNTN DPP Invoice MF3101611.pdf",
        "ignore",
    ),
    (
        "gcastaneda@quickbox.com",
        _PARCEL,
        "Shark invoice summary.pdf",
        "quarantine",
    ),
    # NFI: the name says which building. A forward or a renamed count
    # never loads.
    (
        "sci2022@nfiindustries.com",
        ("smarketing+nfioliint@sharkninja.com",),
        "Report view of WM-SHK-INV119 Inventory by Location(607-1AM EST).xlsx",
        "load:nfi_607_inventory",
    ),
    (
        "sci2022@nfiindustries.com",
        ("smarketing+nficaint@sharkninja.com",),
        "Report view of WM-SHK-INV119 Inventory by Location (SHRK220 - 1AM EST).xlsx",
        "load:nfi_220_inventory",
    ),
    ("sam.ducker@sharkninja.com", _NFI_CYCLE, _NFI_CYCLE_607, "quarantine"),
    (
        "sci2022@nfiindustries.com",
        _NFI_CYCLE,
        "Cycle Count Detail Report.xlsx",
        "quarantine",
    ),
    # UNIS: only its WMS address. An alias that no feed uses is quarantined.
    (
        "reports@unisco.com",
        ("smarketing+unis@sharkninja.com",),
        _UNIS_REPORT,
        "quarantine",
    ),
    (
        "reports@other.example",
        ("smarketing+other@sharkninja.com",),
        "inventory.csv",
        "quarantine",
    ),
    # XPO: only its Power BI mailer's CSV.
    (
        "powerbi_trs-eu@xpo.com",
        _XPO,
        "Pick Slip 2026-10-07 1530.csv",
        "load:xpo_pickslip",
    ),
    ("powerbi_trs-eu@xpo.com", _XPO, "Pick Slip Report.xlsx", "quarantine"),
    (
        "someone@xpo.example",
        _XPO,
        "Pick Slip 2026-10-07 1530.csv",
        "quarantine",
    ),
    # Each Motivational site's two reports never cross aliases.
    (
        "reports@mfals.com",
        ("smarketing+retailmtn@sharkninja.com",),
        "142_pickslip_report_d2c.xlsx",
        "quarantine",
    ),
    (
        "reports@mfals.com",
        ("smarketing+motivchinodtcpick@sharkninja.com",),
        "142_pickslip_report_w_cancels_20261008.xlsx",
        "quarantine",
    ),
    # Great Bear mails from one person's address; nobody else there is.
    (
        "someone.else@greatbear.co.uk",
        ("smarketing+gbpick@sharkninja.com",),
        "Shark Order Status - Draft.csv",
        "quarantine",
    ),
    # Whistl is sender-routed on a whole address.
    (
        "someone@whistl.co.uk",
        (),
        "b2bPickslipReport_WELL_2026-10-08_20.csv",
        "ignore",
    ),
)


@pytest.mark.parametrize(
    ("sender", "recipients", "name", "outcome"), _LIVE_ROUTES
)
def test_live_routes(
    sender: str, recipients: tuple[str, ...], name: str, outcome: str
) -> None:
    """Each live vendor case loads into its one feed, or does not load."""
    decision = _helpers.decide(sender, recipients, name)
    feed_id = decision.feed.feed_id if decision.feed else ""
    assert f"{decision.action}:{feed_id}".rstrip(":") == outcome
