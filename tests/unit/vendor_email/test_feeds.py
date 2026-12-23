"""Tests the feed records and the rules that each record must meet at
import, before a delivery in production."""

import importlib
import pkgutil
from typing import Final

import pytest

from sharkninja.vendor_email import _feeds, catalog, records
from tests.unit.vendor_email import (
    _helpers,
    test_athena,
    test_delmar,
    test_drayage,
    test_dsv_inventory,
    test_motivational_parcel,
    test_mx1,
    test_nfi_inventory,
    test_pick_slip_feeds,
    test_unis_pickslip,
    test_xpo,
)

# One list, so that a feed with no live header row fails a test.
_LIVE_HEADERS: Final = (
    *test_athena.LIVE_HEADERS,
    *test_delmar.LIVE_HEADERS,
    *test_drayage.LIVE_HEADERS,
    *test_dsv_inventory.LIVE_HEADERS,
    *test_motivational_parcel.LIVE_HEADERS,
    *test_mx1.LIVE_HEADERS,
    *test_nfi_inventory.LIVE_HEADERS,
    *test_pick_slip_feeds.LIVE_HEADERS,
    *test_unis_pickslip.LIVE_HEADERS,
    *test_xpo.LIVE_HEADERS,
)


class TestHeaderKey:
    """Tests the reduction that maps a source header to a column."""

    @pytest.mark.parametrize(
        ("header", "key"),
        [
            ("Pick Slip", "pick_slip"),
            ("PRO#", "pro_"),
            ("PRO #", "pro_"),
            (" Name ", "_name_"),
            ("InYardTime", "inyardtime"),
            ("Ship-To  City", "ship_to_city"),
            ("15042026", "_15042026"),
            (" Item Type", "_item_type"),
            ("_ITEM_TYPE", "_item_type"),
        ],
    )
    def test_reduces_like_the_fivetran_connectors(
        self, header: str, key: str
    ) -> None:
        """Fivetran named the columns dbt reads, so the same reduction
        maps a vendor's header onto them."""
        assert _feeds.header_key(header) == key

    def test_is_idempotent(self) -> None:
        """Validation relies on a reduced header reducing to itself."""
        reduced = _feeds.header_key("Ship-To City")
        assert _feeds.header_key(reduced) == reduced


class TestValidate:
    """Tests the import-time checks on feed records."""

    def test_accepts_a_valid_feed(self) -> None:
        """The baseline record is valid."""
        _feeds.validate((_helpers.feed(),))

    def test_accepts_a_stopped_feed_with_no_staleness(self) -> None:
        """A vendor that stopped sending has no normal gap to check."""
        _feeds.validate((_helpers.feed(max_hours_stale=None),))

    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"feed_id": "Acme"}, "feed_id"),
            ({"feed_id": "quarantine"}, "feed_id"),
            ({"feed_id": "a"}, "feed_id"),
            ({"aliases": ("smarketing@sharkninja.com",)}, "alias"),
            ({"aliases": ("SMarketing+acme@sharkninja.com",)}, "alias"),
            ({"aliases": ("smarketing+@sharkninja.com",)}, "alias"),
            ({"aliases": ("smarketing+a b@sharkninja.com",)}, "alias"),
            ({"senders": ("a b@acme.example",)}, "sender"),
            ({"senders": ("@",)}, "sender"),
            ({"attachment_globs": ("",)}, "attachment_globs"),
            ({"senders": ("@sharkninja.com",)}, "sender"),
            ({"senders": ("acme.example",)}, "sender"),
            ({"attachment_globs": ("Pick*.xlsx",)}, "attachment_globs"),
            ({"sheets": ("Page1_1",)}, "sheet"),
            ({"delimiter": ""}, "delimiter"),
            ({"delimiter": ";;"}, "delimiter"),
            ({"columns": ()}, "no columns"),
            (
                {"columns": (_feeds.Column("a", optional=True),)},
                "every column is optional",
            ),
            (
                {
                    "columns": (
                        _feeds.Column("a"),
                        _feeds.Column("b", name="a"),
                    )
                },
                "duplicate columns",
            ),
            (
                {
                    "columns": (
                        _feeds.Column("a"),
                        _feeds.Column("a", name="b"),
                    )
                },
                "duplicate headers",
            ),
            (
                {"columns": (_feeds.Column("feed", name="_feed_id"),)},
                "usable identifier",
            ),
            ({"columns": (_feeds.Column("a", "TEXT"),)}, "type"),
            (
                {"columns": (_feeds.Column("Pick Slip", name="pickslip"),)},
                "header_key",
            ),
            ({"max_hours_stale": 0}, "max_hours_stale"),
            ({"max_hours_stale": -1}, "max_hours_stale"),
            ({"identity_column": "nope"}, "identity_column"),
            ({"ignored_globs": ("*.PDF",)}, "ignored_globs"),
            ({"ignored_globs": ("pick slip_*",)}, "ignored_globs"),
            ({"attachment_globs": ("pick slip_[0-9].xlsx",)}, "only"),
            ({"foreign_globs": ("*[2]20*",)}, "only"),
            ({"file_format": "zip"}, "member"),
            (
                {
                    "file_format": "zip",
                    "member_format": "csv",
                    "member_globs": ("Report_*.csv",),
                },
                "lower-case",
            ),
            (
                {"member_format": "csv", "member_globs": ("*.csv",)},
                "only a zip",
            ),
            (
                {
                    "sender_globs": (
                        ("other_*.xlsx", ("reports@acme.example",)),
                    )
                },
                "sender_globs",
            ),
            ({"sender_globs": (("pick slip_*.xlsx", ()),)}, "sender_globs"),
            (
                {
                    "senders": ("reports@acme.example",),
                    "sender_globs": (
                        ("pick slip_*.xlsx", ("other@acme.example",)),
                    ),
                },
                "not a feed sender",
            ),
        ],
    )
    def test_rejects_a_record_that_cannot_work(
        self, overrides: dict[str, object], message: str
    ) -> None:
        """Each of these would fail on the first delivery, not before."""
        with pytest.raises(ValueError, match=message):
            _feeds.validate((_helpers.feed(**overrides),))

    def test_accepts_a_sender_glob_for_a_feed_sender(self) -> None:
        """A `sender_globs` rule can name one of the feed's senders."""
        _feeds.validate(
            (
                _helpers.feed(
                    senders=("@acme.example", "a@sub.acme.example"),
                    sender_globs=(
                        ("pick slip_*.xlsx", ("a@sub.acme.example",)),
                    ),
                ),
            )
        )

    def test_accepts_a_zoned_timestamp_column(self) -> None:
        """Legacy tables declare TIMESTAMP_TZ data columns, and dbt
        hashes their text into keys, so the type is kept."""
        _feeds.validate(
            (
                _helpers.feed(
                    columns=(
                        _feeds.Column("pickslip"),
                        _feeds.Column("shipped_at", "TIMESTAMP_TZ"),
                    )
                ),
            )
        )

    def test_rejects_an_ignored_glob_overlapping_another_feeds_report(
        self,
    ) -> None:
        """A report one feed loads must never be another feed's ignored
        file: which one wins would depend on the rule order."""
        with pytest.raises(ValueError, match="ignored_globs"):
            _feeds.validate(
                (
                    _helpers.feed(),
                    _helpers.feed(
                        feed_id="acme_invoice",
                        attachment_globs=("invoice_*.xlsx",),
                        ignored_globs=("*.xlsx",),
                    ),
                )
            )

    def test_rejects_an_ignored_glob_that_meets_a_report_pattern(
        self,
    ) -> None:
        """`pick slip_2026.xlsx` matches both, so the test is not literal."""
        with pytest.raises(ValueError, match="ignored_globs"):
            _feeds.validate((_helpers.feed(ignored_globs=("*_2026.xlsx",)),))

    def test_accepts_ignored_globs_apart_from_every_report(self) -> None:
        """An invoice PDF beside the report is the usual case."""
        _feeds.validate((_helpers.feed(ignored_globs=("* invoice *.pdf",)),))

    def test_rejects_a_feed_declared_twice(self) -> None:
        """Two records with one id would share a job and a table."""
        with pytest.raises(ValueError, match="declared twice"):
            _feeds.validate((_helpers.feed(), _helpers.feed()))

    def test_rejects_two_feeds_claiming_one_alias_sender_and_pattern(
        self,
    ) -> None:
        """Every such attachment would be quarantined at run time."""
        with pytest.raises(ValueError, match="both claim"):
            _feeds.validate(
                (_helpers.feed(), _helpers.feed(feed_id="acme_copy"))
            )

    def test_rejects_an_address_inside_another_feeds_domain(self) -> None:
        """Mail from the address matches both sender rules."""
        with pytest.raises(ValueError, match="both claim"):
            _feeds.validate(
                (
                    _helpers.feed(),
                    _helpers.feed(
                        feed_id="acme_copy", senders=("reports@acme.example",)
                    ),
                )
            )

    def test_rejects_patterns_that_one_name_matches(self) -> None:
        """`pick slip_2026.xlsx` matches both patterns."""
        with pytest.raises(ValueError, match="both claim"):
            _feeds.validate(
                (
                    _helpers.feed(),
                    _helpers.feed(
                        feed_id="acme_copy", attachment_globs=("*_2026.xlsx",)
                    ),
                )
            )

    def test_accepts_patterns_that_no_name_matches_together(self) -> None:
        """One vendor can send two reports on one alias."""
        _feeds.validate(
            (
                _helpers.feed(),
                _helpers.feed(
                    feed_id="acme_stock", attachment_globs=("stock_*.xlsx",)
                ),
            )
        )

    def test_accepts_a_sender_routed_feed(self) -> None:
        """A feed that no alias reaches is routed by its whole From address.
        An internal report platform can be that address."""
        _feeds.validate(
            (_helpers.feed(aliases=(), senders=("no_reply@sharkninja.com",)),)
        )

    @pytest.mark.parametrize(
        ("senders", "globs", "message"),
        [
            ((), ("stock_*.csv",), "no sender"),
            (("@acme.example",), ("stock_*.csv",), "whole address"),
            (("no-reply@",), ("stock_*.csv",), "whole address"),
            (("@sharkninja.com",), ("stock_*.csv",), "sharkninja.com"),
            (("no-reply@acme.example",), (), "attachment_globs"),
        ],
    )
    def test_rejects_a_sender_routed_feed_that_could_take_too_much(
        self, senders: tuple[str, ...], globs: tuple[str, ...], message: str
    ) -> None:
        """With no alias the sender is the only gate, so it must name one
        mailbox, never a domain."""
        with pytest.raises(ValueError, match=message):
            _feeds.validate(
                (
                    _helpers.feed(
                        aliases=(), senders=senders, attachment_globs=globs
                    ),
                )
            )

    def test_rejects_two_sender_routed_feeds_claiming_one_sender_and_pattern(
        self,
    ) -> None:
        """Every such attachment would be quarantined at run time."""
        stock = _helpers.feed(aliases=(), senders=("no-reply@acme.example",))
        with pytest.raises(ValueError, match="both claim"):
            _feeds.validate((stock, stock._replace(feed_id="acme_copy")))

    def test_an_alias_feed_and_a_sender_routed_feed_may_share_a_sender(
        self,
    ) -> None:
        """Alias routing decides every message carrying a feed alias, so
        the two never compete for one attachment."""
        _feeds.validate(
            (
                _helpers.feed(senders=("no-reply@acme.example",)),
                _helpers.feed(
                    feed_id="acme_stock",
                    aliases=(),
                    senders=("no-reply@acme.example",),
                ),
            )
        )


class TestLayout:
    """Tests where a feed's objects and runs live."""

    def test_raw_and_parsed_objects_live_in_the_domain(self) -> None:
        """Both prefixes sit under the environment's vendor-email path."""
        feed = _helpers.feed()
        assert str(feed.data_set_def.path).endswith(
            "vendor-email/acme-pickslip"
        )
        assert str(feed.raw_data_set_def.path).endswith(
            "vendor-email/acme-pickslip-raw"
        )
        assert feed.table_pool == "vendor_email_acme_pickslip"


@pytest.mark.parametrize(
    ("first", "second", "meet"),
    [
        ("invoice_*.pdf", "*_2026.pdf", True),
        ("a?c", "abc", True),
        ("*", "", True),
        ("a*.csv", "b*.csv", False),
        ("*.csv", "*.xlsx", False),
        ("a?c", "abd", False),
    ],
)
def test_globs_meet_when_one_name_matches_both(
    first: str, second: str, meet: bool
) -> None:
    """The answer is the same in both orders."""
    assert _feeds.globs_meet(first, second) is meet
    assert _feeds.globs_meet(second, first) is meet


class TestDeclaredFeeds:
    """Tests the records that ship."""

    def test_every_record_module_is_in_the_catalog(self) -> None:
        """A record left out of `catalog.py` would never route or load."""
        declared = [
            feed
            for module in pkgutil.iter_modules(records.__path__)
            for feed in importlib.import_module(
                f"{records.__name__}.{module.name}"
            ).FEEDS
        ]
        assert sorted(feed.feed_id for feed in declared) == sorted(
            feed.feed_id for feed in catalog.FEEDS
        )


def test_the_table_is_the_records_columns_then_the_metadata() -> None:
    """The table has the columns that the loader writes.

    The SQL puts each column comment in quotes, its quotes and backslashes
    escaped."""
    feed = _helpers.feed(
        columns=(
            _feeds.Column("ship_to", comment="PII: a consumer's address \\"),
            _feeds.Column("units", "NUMBER(38,0)"),
        )
    )
    assert _feeds.create_table_sql(feed).endswith(
        "CREATE TABLE IF NOT EXISTS acme_pickslip (\n"
        "    ship_to VARCHAR COMMENT 'PII: a consumer''s address \\\\',\n"
        "    units NUMBER(38,0),\n"
        + "".join(f"    {name} {ddl},\n" for name, ddl in _feeds.METADATA_DDL)[
            :-2
        ]
        + "\n);\n"
    )


@pytest.mark.parametrize(
    ("feed_id", "name"),
    (
        ("motivational_mtn_pickslip_d2c", "tracking_numbers"),
        ("motivational_msh_pickslip_d2c", "tracking_numbers"),
        ("universal_d2c_report", "tracking_numbers"),
        ("dsv_pickslip_d2c", "tracking_numbers"),
        ("gxo_pickslip_d2c", "small_parcel_tracking"),
        ("motivational_small_parcel_invoice", "tracking_number"),
        ("motivational_small_parcel_invoice", "po_num"),
        ("motivational_small_parcel_invoice", "reference_num"),
        ("barrett_orders_d2c", "trackingno_pro_"),
        ("barrett_orders_d2c", "po"),
        ("barrett_orders_d2c", "reference"),
        ("barrett_orders_d2c", "barrett_order_id"),
    ),
)
def test_d2c_tracking_and_order_numbers_are_marked_pii(
    feed_id: str, name: str
) -> None:
    """A consumer's parcel or order number leads to their address."""
    (feed,) = (feed for feed in catalog.FEEDS if feed.feed_id == feed_id)
    (column,) = (column for column in feed.columns if column.name == name)
    assert column.comment.startswith("PII: ")


@pytest.mark.parametrize(
    ("feed", "headers"),
    _LIVE_HEADERS,
    ids=[feed.feed_id for feed, _ in _LIVE_HEADERS],
)
def test_every_column_reads_from_a_live_header(
    feed: _feeds.Feed, headers: tuple[str, ...]
) -> None:
    """A required header that the live file lacks fails every delivery. A
    live header that no column takes never loads."""
    live = {_feeds.header_key(header) for header in headers}
    required = {c.header for c in feed.columns if not c.optional}
    assert required <= live <= {c.header for c in feed.columns}


def test_every_feed_has_a_live_header() -> None:
    """A feed without one would go unchecked."""
    assert {feed.feed_id for feed, _ in _LIVE_HEADERS} == {
        feed.feed_id for feed in catalog.FEEDS
    }
