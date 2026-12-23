"""Tests that the module docs name what an operator needs to find."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import pathlib
import re
from typing import Final

from sharkninja.vendor_email import _constants, _manifest, cleanup, definitions
from sharkninja.vendor_email.assets import quarantine

_DOC: Final = pathlib.Path(_constants.__file__).parent / "vendor_email.md"
_FEEDS_SECTION: Final = re.compile(r"^### Feeds\n(.*?)^### ", re.M | re.S)


def test_the_doc_names_every_entry_point() -> None:
    """Each name comes from the code, so a rename fails until the doc
    has the new name."""
    text = _DOC.read_text(encoding="utf-8")
    names = [
        _constants.SENSOR_NAME,
        _constants.FRESHNESS_SENSOR_NAME,
        _constants.CLEANUP_SCHEDULE_NAME,
        cleanup.JOB_NAME,
        f"{_constants.DOMAIN}_{_constants.QUARANTINE_FEED_ID}",
        quarantine.ASSET_NAME,
        _constants.CONTENT_CHECK_ASSET_NAME,
        f"DATA_LAKE.{str(_constants.DOMAIN).upper()}."
        f"{str(_manifest.DATA_SET.data_set_name).upper()}",
    ]
    assert [name for name in names if f"`{name}`" not in text] == []


def test_the_feeds_table_lists_exactly_the_catalog() -> None:
    """The test fails on a stale row, an extra row or a missing row."""
    section = _FEEDS_SECTION.search(_DOC.read_text(encoding="utf-8"))
    assert section
    rows = [
        tuple(cell.strip().strip("`") for cell in line.split("|")[1:3])
        for line in section.group(1).splitlines()
        if line.startswith("| `")
    ]
    assert sorted(rows) == sorted(
        (feed_id, job.name) for feed_id, job in definitions._FEED_JOBS.items()
    )
