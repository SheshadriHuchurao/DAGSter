"""In this module are the Motivational report configs."""

import dataclasses
import datetime
import string
from typing import Final


@dataclasses.dataclass(frozen=True)
class MerchantPolicy:
    """Which merchants a report loads, and where their files are archived.

    Attributes:
        accepted: The merchants loaded; the merchant partition dimension.
        excluded: Merchants that deliver but are deliberately not loaded,
          so they are not reported as undeclared.
        archives: Per merchant, where a collected delivery is moved to.
    """

    accepted: tuple[str, ...]
    excluded: tuple[str, ...] = ()
    archives: dict[str, str] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class MotivationalReportConfig:
    """One Motivational report.

    Attributes:
        identifier: Names every asset and the Snowflake table.
        remote_directory: Where the 3PL delivers.
        stem_template: The start of a delivered name, per merchant.
        merchants: Which merchants are loaded, and their archives.
        date_pattern: Captures the year, month and day from a name.
        columns: The table's columns, in the report's order.
        header_renames: Applied after normalization, source to target.
    """

    identifier: str
    remote_directory: str
    stem_template: string.Template
    merchants: MerchantPolicy
    date_pattern: str
    columns: tuple[str, ...]
    header_renames: dict[str, str] = dataclasses.field(default_factory=dict)

    def glob(self, merchant_id: str) -> str:
        """The glob one merchant's delivery of this report matches."""
        stem = self.stem_template.substitute(merchant_id=merchant_id)
        return f"{stem}*{EXTENSION}"

    def date_prefix(self, merchant_id: str, date: datetime.date) -> str:
        """How every name a merchant delivers for a date starts."""
        stem = self.stem_template.substitute(merchant_id=merchant_id)
        return f"{stem}{date.strftime(DATE_FORMAT)}"


# `/motivational/Inventory` also holds a `.txt` pallet report with the same
# stem, loaded by `assets/motivational_inventory.py`.
EXTENSION: Final = ".csv"

# How every report spells the date after its stem, the year, month and day
# its `date_pattern` captures.
DATE_FORMAT: Final = "%Y%m%d"

REMOTE_ROOT: Final = "/motivational"
ARCHIVE_ROOT: Final = "/archive/Motivational_Archive"

# The first date the deprecated tables hold.
PARTITION_START_DATE: Final = "2024-05-30"

# The date and time an archived name carries after the delivered one, e.g.
# the `-20260928073004` of `735_cycle_counts_20260925-20260928073004.csv`.
ARCHIVE_SUFFIX: Final = r"-\d{14}(?=\.csv$)"

DATE: Final = "date"
MERCHANT_ID: Final = "merchant_id"

CYCLECOUNT_CONFIG: Final = MotivationalReportConfig(
    identifier="motivational_cyclecount_migrated",
    remote_directory=f"{REMOTE_ROOT}/CycleCount",
    # e.g. `142_cycle_counts_20260909_1109.csv`
    stem_template=string.Template("${merchant_id}_cycle_counts_"),
    # Same merchants as the deprecated pipeline, so the tables compare.
    merchants=MerchantPolicy(
        accepted=("735", "2502"),
        excluded=("142",),
        archives={
            "735": f"{ARCHIVE_ROOT}/D2C/CycleCount",
            "2502": f"{ARCHIVE_ROOT}/RTL/CycleCount",
        },
    ),
    date_pattern=r"^\d+_cycle_counts_(\d{4})(\d{2})(\d{2})",
    columns=(
        "count_day",
        "sku",
        "velocity",
        "location_name",
        "system_count",
        "user_count",
        "count_variance",
        "user_name",
        "timezone",
    ),
)

INVENTORY_CONFIG: Final = MotivationalReportConfig(
    identifier="motivational_inventory_migrated",
    remote_directory=f"{REMOTE_ROOT}/Inventory",
    # e.g. `142-ClientInventory-20260909.csv`
    stem_template=string.Template("${merchant_id}-ClientInventory-"),
    # Same merchants as the deprecated pipeline. No archive: nothing moves
    # these files.
    merchants=MerchantPolicy(accepted=("142", "2502")),
    date_pattern=r"^\d+-ClientInventory-(\d{4})(\d{2})(\d{2})",
    # `WMS System AH` is delivered but left out, as in the deprecated table.
    columns=(
        "sku",
        "sku_group",
        "sku_desc",
        "wms_system_av",
        "wms_system_oh",
        "wms_system_dm",
        "committed",
        "total",
    ),
    # `group` is a reserved word in Snowflake.
    header_renames={"group": "sku_group"},
)

CONFIGS: Final[tuple[MotivationalReportConfig, ...]] = (
    CYCLECOUNT_CONFIG,
    INVENTORY_CONFIG,
)

# A file is named for the day it covers and lands the next morning.
DELIVERY_LAGS_ITS_DATE_BY_DAYS: Final = 1

# Seconds a file must be unchanged before it is read.
MINIMUM_AGE: Final = 300

SENSOR_LOOKBACK_DAYS: Final = 7

CYCLECOUNT_SCHEDULE_CRON: Final = "0 16 * * *"
INVENTORY_SCHEDULE_CRON: Final = "30 16 * * *"
