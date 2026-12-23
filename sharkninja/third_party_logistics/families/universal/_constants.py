"""In this module are the Universal report configs."""

import dataclasses
import datetime
import re
from typing import Final

REMOTE_ROOT: Final = "/Universal"
ARCHIVE_ROOT: Final = "/archive/Universal_Archive"


@dataclasses.dataclass(frozen=True)
class UniversalReportConfig:
    """One Universal report.

    Attributes:
        identifier: Names every asset and the Snowflake table.
        subdirectory: The report's folder under the inbox and the archive.
        glob: Matches this report's files and nothing else.
        date_pattern: Captures the delivery date from a name.
        date_format: How `date_pattern`'s capture is spelled.
        columns: The table's columns, in the report's order.
        header_renames: Applied after normalization, source to target.
    """

    identifier: str
    subdirectory: str
    glob: str
    date_pattern: str
    date_format: str
    columns: tuple[str, ...]
    header_renames: dict[str, str] = dataclasses.field(default_factory=dict)

    def date_prefix(self, date: datetime.date) -> str:
        """How every name delivered for a date starts, for a report whose
        name opens with the date `date_pattern` reads."""
        return f"{self.glob.split('*')[0]}{date.strftime(self.date_format)}"

    @property
    def remote_directory(self) -> str:
        """Where the 3PL delivers."""
        return f"{REMOTE_ROOT}{self.subdirectory}"

    @property
    def archive_directory(self) -> str:
        """Where a collected delivery is moved to."""
        return f"{ARCHIVE_ROOT}{self.subdirectory}"

    def delivery_date(self, file_name: str) -> datetime.date | None:
        """The date a file's name carries, or `None` for a malformed name."""
        match = re.search(self.date_pattern, file_name)
        if not match:
            return None
        try:
            return datetime.datetime.strptime(
                match.group(1), self.date_format
            ).date()
        except ValueError:
            return None


# The earliest date the deprecated tables' rows carry, a cycle count's count
# date; the archive holds inventory from 2016 and cycle count from 2022.
PARTITION_START_DATE: Final = "2024-10-11"

INVENTORY_CONFIG: Final = UniversalReportConfig(
    identifier="universal_inventory_migrated",
    subdirectory="",
    # e.g. `EPAutoReport_20260928030005.csv`
    glob="EPAutoReport_*.csv",
    date_pattern=r"^EPAutoReport_(\d{8})\d{6}\.csv$",
    date_format="%Y%m%d",
    columns=(
        "ep_item_no",
        "gtin",
        "upc_code",
        "ep_date_code",
        "warehouse",
        "sub_model",
        "uw_item_no",
        "description",
        "total_units",
        "available",
        "damaged",
        "defective",
        "hold",
        "rework_staged",
        "rework",
        "rework_final",
        "staged",
        "full_pallets",
        "total_cases",
    ),
    # `utils.to_snake_case` splits these acronyms in the wrong place.
    header_renames={
        "epi_tem_no": "ep_item_no",
        "upcc_ode": "upc_code",
        "epd_ate_code": "ep_date_code",
        "uwi_tem_no": "uw_item_no",
    },
)

CYCLECOUNT_CONFIG: Final = UniversalReportConfig(
    identifier="universal_cyclecount_migrated",
    subdirectory="/CycleCount",
    # e.g. `SN Cycle counts 09.28.2026-09.28.2026-16-56.csv`
    glob="SN Cycle counts *.csv",
    # The second date, as the deprecated pipeline reads it.
    date_pattern=r"^SN Cycle counts \d{2}\.\d{2}\.\d{4}-(\d{2}\.\d{2}\.\d{4})-",
    date_format="%m.%d.%Y",
    columns=(
        "mbi_item",
        "item_no",
        "item_description",
        "velocity",
        "location",
        "counted_date_time",
        "created_date_time",
        "whs",
        "counted_quantity",
        "system_quantity",
        "variance_quantity",
        "reporting_cost",
        "variance",
        "accuracy",
        "previous_count_date",
        "total_counts_ytd",
    ),
    # `utils.to_snake_case` splits this acronym in the wrong place.
    header_renames={"mbii_tem": "mbi_item"},
)

CONFIGS: Final[tuple[UniversalReportConfig, ...]] = (
    INVENTORY_CONFIG,
    CYCLECOUNT_CONFIG,
)

# Reports delivered once a day, so a date's later file is a resend of the
# earlier and only the latest loads, replacing the whole date. Cycle count
# can hold two different batches a date, so a load replaces only its files.
LATEST_DELIVERY_ONLY: Final = frozenset({INVENTORY_CONFIG.identifier})

# Seconds a file must be unchanged before it is read, so a file still
# uploading is never read.
MINIMUM_AGE: Final = 300

# Covers a weekend and a failed day while bounding the scan of an archive
# reaching back to 2016; a window is today plus the 7 days before it.
SENSOR_LOOKBACK_DAYS: Final = 7

# Recorded on each load, so the backstop can tell a date whose files have
# changed since from one already loaded as delivered.
FILES_DIGEST: Final = "files_digest"

# After Metro's 18:00, since both read the caftp account.
INVENTORY_SCHEDULE_CRON: Final = "30 18 * * *"
# After the weekday delivery at about 22:00, so a failed load is retried
# the same night.
CYCLECOUNT_SCHEDULE_CRON: Final = "30 23 * * *"
