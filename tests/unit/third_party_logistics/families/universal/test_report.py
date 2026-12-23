"""In this module are tests for reading a Universal report."""

import pathlib
from unittest import mock

import pandas as pd

from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    report,
)

_INVENTORY_HEADER = (
    "EPItemNo,GTIN,UPCCode,EPDateCode,Warehouse,SubModel,UWItemNo,"
    "Description,TotalUnits,Available,Damaged,Defective,Hold,ReworkStaged,"
    "Rework,ReworkFinal,Staged,FullPallets,TotalCases"
)
_CYCLECOUNT_HEADER = (
    "MBIItem, ItemNo, ItemDescription, Velocity, Location, CountedDateTime, "
    "CreatedDateTime, Whs, CountedQuantity, SystemQuantity, "
    "VarianceQuantity, ReportingCost, Variance$, Accuracy, "
    "PreviousCountDate, TotalCountsYTD"
)


def _read(
    tmp_path: pathlib.Path,
    config: universal_constants.UniversalReportConfig,
    content: bytes,
) -> pd.DataFrame:
    """The frame `read_report` makes of a file with this content."""
    file_path = tmp_path / "report.csv"
    file_path.write_bytes(content)
    return report.read_report(mock.Mock(), file_path, config)


def test_the_real_headers_normalize_to_the_declared_columns(
    tmp_path: pathlib.Path,
) -> None:
    """Covers the acronym renames and the cycle count's leading spaces."""
    for config, header in (
        (universal_constants.INVENTORY_CONFIG, _INVENTORY_HEADER),
        (universal_constants.CYCLECOUNT_CONFIG, _CYCLECOUNT_HEADER),
    ):
        frame = _read(tmp_path, config, f"{header}\n".encode())

        assert list(frame.columns) == list(config.columns)
        assert frame.empty


def test_blank_and_na_values_become_null_and_values_are_stripped(
    tmp_path: pathlib.Path,
) -> None:
    """As the deprecated pandas read and `TRIM_SPACE` load leave them."""
    config = universal_constants.INVENTORY_CONFIG
    row = '159JP700,"","622356609791"," ",KC,,NA,"TRAY ",1' + ",0" * 10
    frame = _read(tmp_path, config, f"{_INVENTORY_HEADER}\n{row}\n".encode())
    record = frame.iloc[0]

    assert pd.isna(record["gtin"])
    assert pd.isna(record["ep_date_code"])
    assert pd.isna(record["sub_model"])
    assert pd.isna(record["uw_item_no"])
    assert record["description"] == "TRAY"
    assert record["upc_code"] == "622356609791"


def test_a_file_that_is_not_utf8_is_read_as_cp1252(
    tmp_path: pathlib.Path,
) -> None:
    """The deprecated pipeline retries the same way."""
    config = universal_constants.INVENTORY_CONFIG
    row = "159JP700,,,,KC,,,Caf\xe9" + ",0" * 11
    frame = _read(
        tmp_path, config, f"{_INVENTORY_HEADER}\n{row}\n".encode("cp1252")
    )

    assert frame.iloc[0]["description"] == "Café"
