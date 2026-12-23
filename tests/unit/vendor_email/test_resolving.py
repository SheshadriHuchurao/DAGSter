"""Tests the content check: a file loads only into a candidate that it
alone fits across the catalog. Any other file stays held."""

import pathlib
import zipfile
from collections.abc import Mapping, Sequence
from typing import Final

import pytest

from sharkninja.vendor_email import _feeds, _resolving, catalog
from sharkninja.vendor_email.records import (
    drayage,
    gxo,
    nfi_inventory,
    universal,
)
from tests.unit.vendor_email import _helpers, test_header_map

_CSV: Final = _helpers.feed(
    attachment_globs=("pick slip_*.csv",), file_format="csv"
)
_TWIN: Final = _CSV._replace(
    feed_id="acme_twin", aliases=("x@sharkninja.com",)
)
_NFI_DRAYAGE: Final = (drayage.CF, drayage.NFI_NEWARK, drayage.NFI_CMI)
_HISTORIES: Final = {
    "drayage_cf": frozenset({"SHAR1501", "MOTI1578", "?"}),
    "drayage_nfi_newark": frozenset({"BARR152U", "FUSI64AV"}),
    "drayage_nfi_cmi": frozenset({"MSHD1660", "NFI6550P"}),
    "universal_pickslip": frozenset({"WALMART", "TARGET"}),
    "universal_d2c_report": frozenset({"D2C"}),
}


def _as_csv(feed: _feeds.Feed) -> _feeds.Feed:
    """The feed read from a plain CSV, so one test file fits any feed."""
    return feed._replace(
        file_format="csv",
        member_format=None,
        member_globs=(),
        sheets=(),
        header_row=0,
        delimiter=",",
    )


_CATALOG: Final = tuple(_as_csv(feed) for feed in catalog.FEEDS)
_BY_ID: Final = {feed.feed_id: feed for feed in _CATALOG}


def _write(tmp_path: pathlib.Path, header: str, *rows: str) -> pathlib.Path:
    """A CSV file with this header line and rows."""
    path = tmp_path / "renamed.csv"
    path.write_text("\n".join((header, *rows)) + "\n", encoding="utf-8")
    return path


def _report(
    tmp_path: pathlib.Path, feed: _feeds.Feed, **values: str
) -> pathlib.Path:
    """A one-row file with every column of `feed`, and these values."""
    headers = [column.header for column in feed.columns]
    row = [values.get(column.name, "1") for column in feed.columns]
    return _write(tmp_path, ",".join(headers), ",".join(row))


def _resolve(
    path: pathlib.Path,
    candidates: Sequence[_feeds.Feed],
    feeds: Sequence[_feeds.Feed] | None = None,
    histories: Mapping[str, frozenset[str]] | None = None,
) -> _resolving.Resolution:
    """The resolution of `path` among `candidates`, against `feeds`."""
    known = histories or {}
    return _resolving.resolve(
        path,
        "Renamed report.csv",
        candidates,
        feeds if feeds is not None else candidates,
        lambda fs: {f.feed_id: known[f.feed_id] for f in fs},
    )


def _drayage(tmp_path: pathlib.Path, *dests: str) -> pathlib.Path:
    """A drayage report whose rows go to these final destinations."""
    headers = [column.header for column in drayage.CF.columns]
    rows = [
        ",".join(dest if h == "final_dest" else "x" for h in headers)
        for dest in dests
    ]
    return _write(tmp_path, ",".join(headers), *rows)


class TestColumns:
    """Level 3: the columns pick the feed when only one fits."""

    def test_a_file_fitting_one_feed_resolves(
        self, tmp_path: pathlib.Path
    ) -> None:
        """NFI's renamed pick slip report has the feed's columns."""
        path = _write(tmp_path, "pickslip,units", "P1,3")
        resolution = _resolve(path, [_CSV])
        assert resolution.feed == _CSV
        assert "fit acme_pickslip" in resolution.reason

    def test_an_undeclared_header_is_another_report(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A D2C report on a B2B route carries headers B2B never sends."""
        path = _write(tmp_path, "pickslip,units,tracking", "P1,3,T")
        assert _resolve(path, [_CSV]).feed is None

    def test_a_missing_required_header_does_not_fit(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The parser's own refusal counts as no fit."""
        path = _write(tmp_path, "pickslip", "P1")
        assert _resolve(path, [_CSV]).feed is None

    def test_a_file_of_headers_alone_never_fits(
        self, tmp_path: pathlib.Path
    ) -> None:
        """NFI's closed site 220 mails its empty cycle count with the 607
        columns; with no rows, nothing tells the sites apart."""
        feed = _as_csv(nfi_inventory.CYCLE_COUNT_607)
        header = ",".join(column.header for column in feed.columns)
        assert _resolve(_write(tmp_path, header), [feed]).feed is None

    def test_a_twin_on_another_route_keeps_the_file_held(
        self, tmp_path: pathlib.Path
    ) -> None:
        """MSH and MTN differ only by alias: a renamed file on one alias
        fits the other's columns too, so it waits for a person."""
        path = _write(tmp_path, "pickslip,units", "P1,3")
        resolution = _resolve(path, [_CSV], feeds=[_CSV, _TWIN])
        assert resolution.feed is None
        assert "share no identity column" in resolution.reason

    def test_a_file_fitting_only_an_unreachable_feed_stays_held(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A report mailed to the wrong vendor's alias is not loaded."""
        path = _write(tmp_path, "pickslip,units", "P1,3")
        resolution = _resolve(path, [_TWIN], feeds=[_CSV])
        assert resolution.feed is None
        assert "cannot reach" in resolution.reason

    def test_a_candidate_never_takes_a_name_it_calls_foreign(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A sibling candidate's foreign names are not checked at routing,
        so the resolver keeps another site's file out of it."""
        path = _write(tmp_path, "pickslip,units", "P1,3")
        foreign = _CSV._replace(foreign_globs=("renamed *",))
        resolution = _resolve(path, [foreign], feeds=[foreign])
        assert resolution.feed is None
        assert "cannot reach" in resolution.reason


class TestIdentity:
    """Level 4: the identity values pick among feeds the columns fit."""

    def test_values_known_to_one_feed_alone_resolve(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A renamed CF report: all three NFI reports fit its columns,
        and only CF has sent its final destinations."""
        path = _drayage(tmp_path, "SHAR1501", "MOTI1578")
        resolution = _resolve(path, _NFI_DRAYAGE, histories=_HISTORIES)
        assert resolution.feed == drayage.CF
        assert "values fit only drayage_cf" in resolution.reason

    def test_each_nfi_report_resolves_to_its_own_table(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Newark's and CMI's renamed files find their own tables."""
        for dest, feed in (
            ("BARR152U", drayage.NFI_NEWARK),
            ("MSHD1660", drayage.NFI_CMI),
        ):
            path = _drayage(tmp_path, dest)
            resolution = _resolve(path, _NFI_DRAYAGE, histories=_HISTORIES)
            assert resolution.feed == feed

    @pytest.mark.parametrize(
        "dests",
        [("SHAR1501", "NEW00001"), ("SHAR1501", "BARR152U"), ("", " ")],
        ids=["unseen value", "two sites' values", "blank values"],
    )
    def test_values_that_single_out_no_feed_stay_held(
        self, tmp_path: pathlib.Path, dests: tuple[str, ...]
    ) -> None:
        """A new destination could be any site's; rows of two sites belong
        to neither alone; blanks identify nothing."""
        path = _drayage(tmp_path, *dests)
        assert _resolve(path, _NFI_DRAYAGE, histories=_HISTORIES).feed is None

    def test_a_value_two_feeds_hold_stays_held(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A shared value proves nothing."""
        shared = {
            **_HISTORIES,
            "drayage_nfi_newark": _HISTORIES["drayage_nfi_newark"]
            | {"SHAR1501"},
        }
        path = _drayage(tmp_path, "SHAR1501")
        assert _resolve(path, _NFI_DRAYAGE, histories=shared).feed is None

    def test_universal_d2c_without_its_alias_loads_as_d2c(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Mailed without its alias, the D2C report meets the pick slip feed
        too. A `D2C` customer picks the D2C table; an unknown one is held."""
        pair = [_BY_ID["universal_pickslip"], _BY_ID["universal_d2c_report"]]
        member = _BY_ID["universal_d2c_report"]
        d2c = _resolve(
            _report(tmp_path, member, customer="D2C"),
            pair,
            feeds=_CATALOG,
            histories=_HISTORIES,
        )
        assert d2c.feed is not None
        assert d2c.feed.feed_id == "universal_d2c_report"
        unknown = _resolve(
            _report(tmp_path, member, customer="NEWCO"),
            pair,
            feeds=_CATALOG,
            histories=_HISTORIES,
        )
        assert unknown.feed is None


def test_universal_reports_in_their_real_formats_resolve_by_columns(
    tmp_path: pathlib.Path,
) -> None:
    """With the real records, the pick slip zip refuses the D2C CSV, so each
    report fits its own feed alone, whatever its customer values."""
    pair = [universal.PICKSLIP, universal.D2C]
    d2c = _report(tmp_path, universal.D2C, customer="NEWCO")
    assert _resolve(d2c, pair, feeds=catalog.FEEDS).feed == universal.D2C
    member = _report(tmp_path, universal.PICKSLIP, customer="NEWCO")
    archive = tmp_path / "renamed.zip"
    with zipfile.ZipFile(archive, "w") as zipped:
        zipped.write(member, "uw_sn_pickslipreport_1.csv")
    resolution = _resolve(archive, pair, feeds=catalog.FEEDS)
    assert resolution.feed == universal.PICKSLIP, resolution.reason


@pytest.mark.parametrize("feed", _CATALOG, ids=lambda feed: feed.feed_id)
def test_a_file_never_loads_into_a_feed_it_was_not_made_for(
    tmp_path: pathlib.Path, feed: _feeds.Feed
) -> None:
    """Each feed's file, with all other feeds as candidates, loads nowhere:
    its values are made up, so no history can prove them."""
    others = [other for other in _CATALOG if other is not feed]
    histories = {other.feed_id: frozenset[str]() for other in _CATALOG}
    resolution = _resolve(
        _report(tmp_path, feed), others, feeds=_CATALOG, histories=histories
    )
    assert resolution.feed is None, resolution.reason


def test_the_new_607_workbook_fits_its_mapped_feed_alone(
    tmp_path: pathlib.Path,
) -> None:
    """The header map makes the new layout fit the 607 feed and no other."""
    headers = test_header_map.NEW_HEADERS
    path = _write(tmp_path, ",".join(headers), ",".join("1" * len(headers)))
    feed = _BY_ID["nfi_607_pickslip"]
    resolution = _resolve(path, [feed], feeds=_CATALOG)
    assert resolution.feed == feed, resolution.reason


def test_twins_one_mail_can_reach_share_an_identity_column() -> None:
    """Twins on one route resolve by one shared column."""
    carriers = (*_NFI_DRAYAGE, drayage.BIGF, drayage.CARMEL)
    for group in (carriers, (gxo.D2C, gxo.B2B)):
        assert len({feed.identity_column for feed in group}) == 1
        assert group[0].identity_column
