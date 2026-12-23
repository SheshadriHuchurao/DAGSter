"""In this module are the Metro report configs."""

import dataclasses
from typing import Final

import dagster


@dataclasses.dataclass(frozen=True)
class Header:
    """Where a report's header is and what it may hold.

    Attributes:
        first_column: The header's first cell, lowercased; found, as the
          rows above it vary.
        shapes: The column sets a delivery may carry, as table columns.
        renames: Delivered header, lowercased, to table column.
    """

    first_column: str
    shapes: tuple[tuple[str, ...], ...]
    renames: dict[str, str] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class MetroReportConfig:
    """One Metro report.

    Attributes:
        identifier: Names every asset and the Snowflake table.
        remote_directory: Where the 3PL delivers.
        archive_directory: Where a collected delivery is moved to.
        name_pattern: A delivered name, before any archive suffix; matched
          ignoring case.
        date_pattern: Captures `year`, `month` and `day` from a name.
        header: Where the header is and what it may hold.
    """

    identifier: str
    remote_directory: str
    archive_directory: str
    name_pattern: str
    date_pattern: str
    header: Header

    @property
    def columns(self) -> tuple[str, ...]:
        """Every shape's columns, in the order they first appear."""
        return tuple(
            dict.fromkeys(
                column for shape in self.header.shapes for column in shape
            )
        )

    def shape_of(self, delivered: list[str]) -> tuple[str, ...]:
        """The declared shape a delivery carries, else every column."""
        return next(
            (
                shape
                for shape in self.header.shapes
                if set(shape) == set(delivered)
            ),
            self.columns,
        )


EXTENSION: Final = ".csv"

REMOTE_ROOT: Final = "/metro"
ARCHIVE_ROOT: Final = "/archive/Metro_Archive"

# The warehouse's prefix for a rejected file, e.g. `Bad_`, `BadYear_`.
REJECTED_PREFIX: Final = "bad"

# Archiving appends the collection time, e.g. `...#44-20250131072950.csv`.
ARCHIVE_SUFFIX_PATTERN: Final = r"-\d{14}(?=\.csv$)"

# Each file's object sits under a directory named for the delivered file,
# so the `COPY` can read `_file_name` back from the object's path.
OBJECT_STEM: Final = "delivery"

# The materialization metadata recording which files a partition loaded.
LOADED_FILES: Final = "loaded_files"

# Early enough to reach the deprecated tables' history by backfill.
PARTITION_START_DATE: Final = "2024-10-01"

_CYCLECOUNT_DIRECTORY: Final = f"{REMOTE_ROOT}/CycleCount"
_CYCLECOUNT_DATE_PATTERN: Final = (
    r"(?P<month>\d{2})-(?P<day>\d{2})-(?P<year>\d{4})"
)
_D2C_COLUMNS: Final = (
    "item",
    "whs",
    "date",
    "book_qty",
    "count",
    "discrepancy",
    "mbi_qty",
    "mbi_disc",
    "unit_dollars",
    "discrepancy_dollars",
)
# `Discrepancy $` would otherwise normalize to `discrepancy`, as
# `Discrepancy` does, and `Unit $` to a bare `unit`.
_CYCLECOUNT_RENAMES: Final = {
    "unit $": "unit_dollars",
    "discrepancy $": "discrepancy_dollars",
}
# A title and a banner come before the header.
_CYCLECOUNT_FIRST_COLUMN: Final = "item #"

D2C_CYCLECOUNT_CONFIG: Final = MetroReportConfig(
    identifier="metro_d2c_cyclecount_migrated",
    remote_directory=_CYCLECOUNT_DIRECTORY,
    # The D2C files misfiled in the retail archive all predate the
    # partitions, so only this archive is searched.
    archive_directory=f"{ARCHIVE_ROOT}/D2C/CycleCount",
    # e.g. `CYCLE COUNT D2C- 01-30-2025  JANUARY  COUNTS  #44.csv`
    name_pattern=r"^.*D2C.*\.csv$",
    date_pattern=_CYCLECOUNT_DATE_PATTERN,
    header=Header(
        first_column=_CYCLECOUNT_FIRST_COLUMN,
        shapes=(_D2C_COLUMNS,),
        renames=_CYCLECOUNT_RENAMES,
    ),
)

RTL_CYCLECOUNT_CONFIG: Final = MetroReportConfig(
    identifier="metro_rtl_cyclecount_migrated",
    remote_directory=_CYCLECOUNT_DIRECTORY,
    archive_directory=f"{ARCHIVE_ROOT}/RTL/CycleCount",
    # e.g. `CYCLE COUNT METRO AND HYMUS (RETAIL)- 06-12-2026  ...  B#5.csv`.
    # The archive also holds misfiled D2C files, which this excludes.
    name_pattern=r"^.*RETAIL.*\.csv$",
    date_pattern=_CYCLECOUNT_DATE_PATTERN,
    header=Header(
        first_column=_CYCLECOUNT_FIRST_COLUMN,
        shapes=((_D2C_COLUMNS[0], "location", *_D2C_COLUMNS[1:]),),
        renames=_CYCLECOUNT_RENAMES,
    ),
)

INVENTORY_CONFIG: Final = MetroReportConfig(
    identifier="metro_inventory_migrated",
    remote_directory=f"{REMOTE_ROOT}/Inventory",
    archive_directory=f"{ARCHIVE_ROOT}/Inventory",
    # Excludes the archive's `SNJE_Inventory_*` and renamed resends.
    name_pattern=r"^Metro_SharkNinja_Inventory_\d{4}-\d{2}-\d{2}\.csv$",
    date_pattern=r"(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})",
    header=Header(
        first_column="code",
        # The report was reshaped in February 2025.
        shapes=(
            (
                "code",
                "customer_name",
                "invt_lev_1",
                "velocity_a_b_c",
                "invt_lev_2",
                "item_des_1",
                "on_hand_qty",
                "on_rcpt_qty",
                "on_ord_qty",
                "avail_qty",
                "hold_code",
                "hold_non_ship_qty",
                "item_upc",
                "loc_code",
                "receipt_date",
                "lot_code",
                "expiry_date",
            ),
            (
                "code",
                "customer_name",
                "facility",
                "item",
                "velocity_a_b_c",
                "date_code",
                "item_des_1",
                "on_hand_qty",
                "avail_qty",
                "hold_code",
                "item_upc",
                "loc_code",
                "receipt_date",
                "lot_code",
                "expiry_date",
                "cartons",
                "pallets",
                "gtin",
            ),
        ),
    ),
)

CONFIGS: Final[tuple[MetroReportConfig, ...]] = (
    D2C_CYCLECOUNT_CONFIG,
    RTL_CYCLECOUNT_CONFIG,
    INVENTORY_CONFIG,
)

# Seconds a file must be unchanged before it is read.
MINIMUM_AGE: Final = 300

SENSOR_LOOKBACK_DAYS: Final = 7

# Metro has stopped delivering, so its automation is off everywhere until
# turned on.
DEFAULT_SENSOR_STATUS: Final = dagster.DefaultSensorStatus.STOPPED
DEFAULT_SCHEDULE_STATUS: Final = dagster.DefaultScheduleStatus.STOPPED

D2C_CYCLECOUNT_SCHEDULE_CRON: Final = "0 17 * * *"
RTL_CYCLECOUNT_SCHEDULE_CRON: Final = "30 17 * * *"
INVENTORY_SCHEDULE_CRON: Final = "0 18 * * *"
