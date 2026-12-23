"""Tests the header map config, and parsing through a map."""

import pathlib
from typing import Any, Final

import pytest

import dagster
from sharkninja.vendor_email import _feeds, _parsing, catalog
from sharkninja.vendor_email.records import nfi_inventory
from tests.unit.vendor_email import (
    _helpers,
    _parsing_helpers,
    test_nfi_inventory,
)

# The workbook layout: three headers renamed, and its own
# `shipment_create_date` kept beside the one that feeds the column.
NEW_HEADERS: Final = (
    *(
        {
            "Appointment_Note": "Appointment Number",
            "routing_received_date": "2nd Flag Received Date and Time",
        }.get(header, header)
        for header in test_nfi_inventory.PICKSLIP_607_HEADERS
    ),
    "1st Flag Received Date and Time",
)
_NEW_NAME: Final = "WM-SHK-OUT110_Pickslip_Report_11-11-2026_0600.xlsx"


def mapped(feed_id: str = "nfi_607_pickslip") -> _feeds.Feed:
    """The catalog's feed, with its map from `header_maps.yml`."""
    return next(f for f in catalog.FEEDS if f.feed_id == feed_id)


def _new_report(tmp_path: pathlib.Path, **cells: object) -> pathlib.Path:
    """A workbook of the new layout with one row of these cells."""
    row = [cells.get(header, "") for header in NEW_HEADERS]
    return _parsing_helpers.workbook(
        tmp_path, "Pickslip Report", [list(NEW_HEADERS), row]
    )


def test_the_config_maps_the_three_renamed_headers_and_drops_one() -> None:
    """Each entry uses the reduced source header as its key."""
    entries = dict(mapped().header_map)
    assert entries["_2nd_flag_received_date_and_time"] == (
        "routing_received_date"
    )
    assert entries["appointment_number"] == "appointment_note"
    assert (
        entries["_1st_flag_received_date_and_time"] == "shipment_create_date"
    )
    assert entries["shipment_create_date"] == ""


def test_the_config_names_known_feeds_and_declared_columns() -> None:
    """A typo must stop the load, not drop a header silently."""
    feeds = (nfi_inventory.PICKSLIP_607,)
    with pytest.raises(ValueError, match="unknown feeds"):
        catalog.with_header_maps(feeds, {"no_such_feed": {"A": "x"}})
    with pytest.raises(ValueError, match="does not declare"):
        catalog.with_header_maps(
            feeds, {feeds[0].feed_id: {"A": "no_such_column"}}
        )
    feed = catalog.with_header_maps(
        feeds, {feeds[0].feed_id: {"A b": "ship_to_address_1", "C": ""}}
    )[0]
    assert feed.header_map == (("a_b", "ship_to_address1"), ("c", ""))


def test_a_header_mapped_twice_fails() -> None:
    """Two spellings of one reduced header leave its column unclear."""
    feeds = (nfi_inventory.PICKSLIP_607,)
    with pytest.raises(ValueError, match="twice"):
        catalog.with_header_maps(
            feeds, {feeds[0].feed_id: {"A b": "", "a-b": ""}}
        )


@pytest.mark.parametrize("text", ["", "# only a comment\n"])
def test_an_empty_file_has_no_maps(tmp_path: pathlib.Path, text: str) -> None:
    """YAML reads an empty file as None, which is no maps."""
    assert not _load(tmp_path, text)


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("- a\n- b\n", "must map feed ids"),
        ("a: [\n", "header_maps.yml is not valid"),
        ("a:\n  X: ''\n  X: ''\n", r"repeats the keys \['X'\]"),
        ("a:\n  X: ''\na:\n  Y: ''\n", r"repeats the keys \['a'\]"),
    ],
)
def test_a_bad_file_fails_with_a_clear_error(
    tmp_path: pathlib.Path, text: str, match: str
) -> None:
    """Syntax errors, a wrong top level and repeated keys stop the load."""
    with pytest.raises(ValueError, match=match):
        _load(tmp_path, text)


def test_a_feed_value_must_be_a_mapping() -> None:
    """A feed with no entries, or a list, is a mistake."""
    feeds = (nfi_inventory.PICKSLIP_607,)
    for value in (None, ["A"], "A"):
        with pytest.raises(ValueError, match="must map headers"):
            catalog.with_header_maps(feeds, {feeds[0].feed_id: value})  # type: ignore[dict-item]


@pytest.mark.parametrize(
    "entry", [{"A": None}, {"A": False}, {"A": 7}, {False: ""}, {7: ""}]
)
def test_headers_and_columns_must_be_strings(entry: Any) -> None:
    """`A:` with no value, `no` and `007` are not text."""
    feeds = (nfi_inventory.PICKSLIP_607,)
    with pytest.raises(ValueError, match="nfi_607_pickslip maps .* quote"):
        catalog.with_header_maps(feeds, {feeds[0].feed_id: entry})


def test_two_headers_can_fill_one_column(tmp_path: pathlib.Path) -> None:
    """A file with either header loads. A file with both fails to parse."""
    base = test_nfi_inventory.PICKSLIP_607_HEADERS
    entries = dict.fromkeys(
        ("Appointment Number", "Appt No"), "appointment_note"
    )
    feed = catalog.with_header_maps(
        (nfi_inventory.PICKSLIP_607,), {"nfi_607_pickslip": entries}
    )[0]

    def parse(headers: list[object], row: list[object]) -> _parsing.Parsed:
        path = _parsing_helpers.workbook(
            tmp_path, "Pickslip Report", [headers, row]
        )
        return _parsing.parse_file(
            path, _NEW_NAME, feed, _parsing_helpers.LOGGER
        )

    for name in ("Appointment Number", "Appt No"):
        headers: list[object] = [
            name if h == "Appointment_Note" else h for h in base
        ]
        parsed = parse(headers, ["A-1" if h == name else "1" for h in headers])
        assert parsed.frame.to_dict("records")[0]["appointment_note"] == "A-1"
    both: list[object] = [
        "Appointment Number" if h == "Appointment_Note" else h for h in base
    ]
    both.append("Appt No")
    with pytest.raises(dagster.Failure, match="appointment_note"):
        parse(both, ["1"] * len(both))


def test_unknown_feeds_are_listed_in_order() -> None:
    """The message is the same on every run."""
    with pytest.raises(ValueError, match=r"\['a_feed', 'b_feed'\]"):
        catalog.with_header_maps((), {"b_feed": {}, "a_feed": {}})


def test_a_record_cannot_set_its_own_map() -> None:
    """The file is the only source, so a map in a record has no effect."""
    feed = nfi_inventory.PICKSLIP_607._replace(header_map=(("a", ""),))
    with pytest.raises(ValueError, match="sets header_map in its record"):
        catalog.with_header_maps((feed,), {})


def test_the_new_workbook_loads_from_the_mapped_headers(
    tmp_path: pathlib.Path,
) -> None:
    """The flag dates and the appointment fill their columns. The map
    drops the report's own `shipment_create_date`, so nothing loads it."""
    path = _new_report(
        tmp_path,
        pickslip="80797332",
        **{
            "1st Flag Received Date and Time": "2026-11-10 06:08:33",
            "2nd Flag Received Date and Time": "2026-11-10 07:00:00",
            "Appointment Number": "A-77",
            "shipment_create_date": "2026-01-01 00:00:00",
        },
    )
    parsed = _parsing.parse_file(
        path, _NEW_NAME, mapped(), _parsing_helpers.LOGGER
    )
    (record,) = parsed.frame.to_dict("records")
    assert record["shipment_create_date"] == "2026-11-10 06:08:33.000000"
    assert record["routing_received_date"] == "2026-11-10 07:00:00.000000"
    assert record["appointment_note"] == "A-77"
    assert parsed.undeclared == ()


def test_the_old_csv_layout_still_loads_under_the_map(
    tmp_path: pathlib.Path,
) -> None:
    """With no flag header to take its column, the old file's own
    `shipment_create_date` loads."""
    row = dict.fromkeys(test_nfi_inventory.PICKSLIP_607_HEADERS, "")
    row |= {"shipment_create_date": "2026-08-25 06:08:33", "pickslip": "1"}
    text = "\t".join(row) + "\r\n" + "\t".join(row.values()) + "\r\n"
    path = _parsing_helpers.write(tmp_path, "a", text.encode("utf-16"))
    parsed = _parsing.parse_file(
        path, "report.csv", mapped(), _parsing_helpers.LOGGER
    )
    (record,) = parsed.frame.to_dict("records")
    assert record["shipment_create_date"] == "2026-08-25 06:08:33.000000"
    assert parsed.undeclared == ()


def test_a_mapped_header_beside_its_real_header_fails(
    tmp_path: pathlib.Path,
) -> None:
    """With no row dropping the real header, neither header wins."""
    feed = mapped()
    feed = feed._replace(header_map=tuple(p for p in feed.header_map if p[1]))
    with pytest.raises(dagster.Failure, match="shipment_create_date"):
        _parsing.parse_file(
            _new_report(tmp_path), _NEW_NAME, feed, _parsing_helpers.LOGGER
        )


def test_with_no_map_the_new_layout_lacks_required_headers(
    tmp_path: pathlib.Path,
) -> None:
    """An empty map is the parser as it was."""
    path, feed = _new_report(tmp_path), nfi_inventory.PICKSLIP_607
    with pytest.raises(dagster.Failure, match="lacks 2 required"):
        _parsing.parse_file(path, _NEW_NAME, feed, _parsing_helpers.LOGGER)


def test_a_feed_with_an_extra_format_reads_either_but_no_other(
    tmp_path: pathlib.Path,
) -> None:
    """The bytes choose the reader among the declared formats."""
    feed = _parsing_helpers.CSV_FEED._replace(extra_formats=("xlsx",))
    book = _parsing_helpers.workbook(tmp_path, "s", [["Pick Slip"], ["P1"]])
    csv_file = _parsing_helpers.write(tmp_path, "a.csv", b"Pick Slip\nP2\n")
    for path in (book, csv_file):
        parsed = _parsing.parse_file(
            path, path.name, feed, _parsing_helpers.LOGGER
        )
        assert len(parsed.frame) == 1
    with pytest.raises(dagster.Failure, match="declared csv but"):
        _parsing.read_rows(book, book.name, _parsing_helpers.CSV_FEED)


@pytest.mark.parametrize("extra", ["csv", "zip"])
def test_extra_formats_must_be_other_file_formats(extra: Any) -> None:
    """A repeat or a zip in extra_formats is a record mistake."""
    feed = _parsing_helpers.CSV_FEED._replace(extra_formats=(extra,))
    with pytest.raises(ValueError, match="extra_formats"):
        _feeds.validate((feed,))


def test_the_new_sender_and_name_route_to_the_607_pick_slip() -> None:
    """The workbook comes to the bare mailbox from a second address."""
    decision = _helpers.decide(
        "soulaymane.bah@nfiindustries.com", (), _NEW_NAME
    )
    assert decision.feed == mapped()


def _load(tmp_path: pathlib.Path, text: str) -> Any:
    """The maps in a YAML file of this text."""
    path = tmp_path / "header_maps.yml"
    path.write_text(text, encoding="utf-8")
    return catalog.load_header_maps(path)
