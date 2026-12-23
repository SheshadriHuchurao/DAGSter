"""Tests that the content check resolves only the vendor's own
authenticated file, not a forward, spoof, unknown alias or another
site's name."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

from sharkninja.vendor_email import _matching
from tests.unit.vendor_email import _helpers, test_matching

_decide = test_matching._decide
_from_stock = test_matching._from_stock
_STOCK = test_matching._STOCK
_WITH_STOCK = test_matching._WITH_STOCK


class TestResolvable:
    """Tests which quarantines the content check may resolve: only the
    vendor's own authenticated file whose name settled nothing."""

    def test_a_renamed_file_on_the_vendors_alias_is_resolvable(self) -> None:
        """Alias and sender match a feed; only the name failed."""
        decision = _decide(
            _helpers.message(_helpers.attachment("Renamed report.xlsx"))
        )
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_a_renamed_file_from_a_routing_sender_is_resolvable(self) -> None:
        """The sender stands in for the alias."""
        decision = _decide(
            _from_stock(_helpers.attachment("Stock levels.csv")), _WITH_STOCK
        )
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_two_claimants_are_resolvable(self) -> None:
        """The content may pick one of the feeds the name matched."""
        twin = _STOCK._replace(
            feed_id="acme_twin", attachment_globs=("*.csv",)
        )
        decision = _decide(_from_stock(), (_STOCK, twin))
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_spoofed_mail_is_never_resolvable(self) -> None:
        """The content of a spoofed file proves nothing."""
        renamed = _helpers.attachment("Stock levels.csv")
        for decision in (
            _decide(
                _from_stock(renamed, authentication_failed=True), _WITH_STOCK
            ),
            _decide(
                _helpers.message(
                    _helpers.attachment("Renamed report.xlsx"),
                    authentication_failed=True,
                )
            ),
            _decide(_helpers.message(authentication_failed=True)),
        ):
            assert (decision.action, decision.resolvable) == (
                "quarantine",
                False,
            )

    def test_a_forward_or_an_unknown_alias_is_not_resolvable(self) -> None:
        """A person's forward, or an alias no feed uses, has no vendor."""
        for message in (
            _helpers.message(sender="jane@sharkninja.com"),
            _helpers.message(recipients=("smarketing+other@sharkninja.com",)),
        ):
            decision = _decide(message)
            assert (decision.action, decision.resolvable) == (
                "quarantine",
                False,
            )

    def test_an_attached_message_is_not_resolvable(self) -> None:
        """A forwarded message is not a vendor file."""
        decision = _decide(
            _helpers.message(
                _helpers.attachment(
                    "Fwd.msg", odata_type="#microsoft.graph.itemAttachment"
                )
            )
        )
        assert (decision.action, decision.resolvable) == ("quarantine", False)

    def test_the_live_renamed_nfi_report_is_resolvable_before_the_fix(
        self,
    ) -> None:
        """Without the wider pattern, NFI's renamed report would now
        reach the content check instead of waiting for a person."""
        old = _helpers.feed(
            feed_id="nfi_607_pickslip",
            aliases=(),
            senders=("sci2022@nfiindustries.com",),
            attachment_globs=(
                "report view of wm-shk-out110 pickslip report(607*.csv",
            ),
            file_format="csv",
        )
        mail = _helpers.message(
            _helpers.attachment(
                "Report view of WM-SHK-OUT110 Pickslip Report"
                "(shrk607-Eevery 2 hours).csv"
            ),
            sender="sci2022@nfiindustries.com",
            recipients=(),
        )
        decision = _matching.decide(mail, mail.attachments[0], (old,))
        assert (decision.action, decision.resolvable, decision.candidates) == (
            "quarantine",
            True,
            ("nfi_607_pickslip",),
        )

    def test_an_unknown_alias_from_a_routing_sender_is_not_resolvable(
        self,
    ) -> None:
        """A typo alias goes to sender routing, but is a mistake to fix,
        not a route the content may trust."""
        decision = _decide(
            _from_stock(
                _helpers.attachment("Stock levels.csv"),
                recipients=("smarketing+typo@sharkninja.com",),
            ),
            _WITH_STOCK,
        )
        assert (decision.action, decision.resolvable) == ("quarantine", False)

    def test_another_sites_name_is_never_resolvable(self) -> None:
        """NFI still mails its closed site 220's reports; one renamed but
        still naming 220 must not load into a 607 table."""
        for name in (
            "Report view of WM-SHK-OUT110 Pickslip Report(SHRK220 - 2 hour).csv",
            "Report view of WM-SHK-INV119 Inventory (SHRK220).xlsx",
        ):
            recipients = (
                ()
                if name.endswith(".csv")
                else ("smarketing+nfioliint@sharkninja.com",)
            )
            decision = _helpers.decide(
                "sci2022@nfiindustries.com", recipients, name
            )
            assert (decision.action, decision.resolvable) == (
                "quarantine",
                False,
            ), name

    def test_another_sites_name_is_never_claimed(self) -> None:
        """A 607 pattern takes a 220 name that holds 607 in a date, but
        the foreign name stops the claim, so the file stays held."""
        decision = _helpers.decide(
            "sci2022@nfiindustries.com",
            (),
            "Report view of WM-SHK-OUT110 Pickslip Report(SHRK220) 20260607.csv",
        )
        assert (decision.action, decision.resolvable) == ("quarantine", False)

    def test_the_607_reports_renamed_are_resolvable(self) -> None:
        """The same reports without another site's name may be checked."""
        decision = _helpers.decide(
            "sci2022@nfiindustries.com",
            ("smarketing+nfioliint@sharkninja.com",),
            "Inventory export (607).xlsx",
        )
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_a_renamed_607_pick_slip_without_an_alias_is_resolvable(
        self,
    ) -> None:
        """The 220 inventory, a sibling candidate, calls `607` foreign.
        That must not hold the sender-routed 607 pick slip it names."""
        decision = _helpers.decide(
            "sci2022@nfiindustries.com",
            (),
            "Report view of WM-SHK-OUT110 Pick Slip Report(607-2 hour).csv",
        )
        assert "nfi_220_inventory" in decision.candidates
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_a_date_in_a_607_name_is_not_another_site(self) -> None:
        """Only the site token in the name marks site 220: a date or other
        digit run that holds 220 does not."""
        decision = _helpers.decide(
            "sci2022@nfiindustries.com",
            (),
            "Report view of WM-SHK-OUT110 Pickslip 20221105 (607).csv",
        )
        assert (decision.action, decision.resolvable) == ("quarantine", True)

    def test_a_sender_routed_file_may_resolve_into_a_sibling_alias_feed(
        self,
    ) -> None:
        """Mail with no alias meets the sender's alias feeds too, so a
        renamed D2C report sent bare can still reach the D2C feed."""
        decision = _helpers.decide(
            "donotreply@universalwarehouses.com", (), "Renamed D2C report.csv"
        )
        assert (decision.action, decision.resolvable) == ("quarantine", True)
        assert {"universal_pickslip", "universal_d2c_report"} <= set(
            decision.candidates
        )
