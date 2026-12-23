"""In this module are constants shared within this package."""

import dataclasses
from typing import Final

import dagster
from sharkninja.common import constants, division
from sharkninja.common.asset_config import SFTPConfig

THIRD_PARTY_LOGISTICS: Final = division.DomainName("third_party_logistics")

# The skip message every sensor in this domain uses when a listing turns
# up nothing for the date it is looking at. Shared, so a test can assert on
# one string rather than on each sensor's own copy.
NO_FILE_FOUND: Final = "No desired file found"


UNIS_CONFIGS = [
    SFTPConfig(
        remote_directory="CycleCount",
        pattern="*.xlsx",
        header_line=0,
        identifier="unis_cyclecount_dlt",
    )
]

# ---------------------------------------------------------------------------
# UNIS, rebuilt as `_migrated` tables
# ---------------------------------------------------------------------------
# The deprecated pipeline in SN-DATA/DAGSTER loads both of these reports
# through one generic pair of assets shared by every 3PL, told apart by a
# partition key. These configs replace that with one asset chain per report,
# as `_gxo_family` does for the GXO sites.


@dataclasses.dataclass(frozen=True)
class UNISFileDates:
    """How a UNIS report's file names carry their date, and the first date
    the report loads.

    Attributes:
        pattern: Extracts the delivery date from the file name. The two
          reports spell it differently, and one of them appends a timestamp.
        prefix: The start every name of one date shares, as a `strftime`
          format, for the SQL that finds a partition's rows.
        first_partition: The report's first partition.
    """

    pattern: str
    prefix: str
    first_partition: str


@dataclasses.dataclass(frozen=True)
class UNISReportConfig:
    """One UNIS report: where it lands, what it is called, what it holds.

    A domain local config rather than `asset_config.SFTPConfig`, which
    carries a remote directory, a glob and a header line and none of the
    four things these reports need: the archive they are moved to, the
    workbook sheet, the shape of the date in the file name, and the column
    list the table declares.

    Attributes:
        identifier: Names every asset and the Snowflake table.
        remote_directory: Where the 3PL delivers.
        archive_directory: Where the delivery is moved to once read, and so
          where a backfill of a past date finds it.
        pattern: The glob a delivery's name matches. Anchored on the report's
          own stem, which is what keeps the `Error_`, `Bad_` and `badname-`
          files in the cycle count archive out of the listing.
        sheet_name: The workbook sheet the rows are on.
        file_dates: How the file names carry their date.
        columns: Every column the table declares, in the report's order,
          under the names `_unis_family.normalize_column_name` produces.
    """

    identifier: str
    remote_directory: str
    archive_directory: str
    pattern: str
    sheet_name: str
    file_dates: UNISFileDates
    columns: tuple[str, ...]


UNIS_MIGRATED_CONFIGS: Final[tuple[UNISReportConfig, ...]] = (
    UNISReportConfig(
        identifier="unis_cyclecount_migrated",
        remote_directory="CycleCount",
        archive_directory="Archive/CycleCount",
        # Anchored on the stem, so `Error_comparisonReport_...`,
        # `Bad_comparisonReport_...` and `badname-comparisonReport_...` - 26
        # files in the archive - are not listed at all.
        pattern="comparisonReport_*.xlsx",
        sheet_name="Sheet1",
        # Matches both delivered shapes,
        # `comparisonReport_2026_09_01.xlsx` and
        # `comparisonReport_2026_09_01-20260901154207.xlsx`, anchoring on
        # the stem and ignoring any trailing timestamp.
        file_dates=UNISFileDates(
            pattern=r"^comparisonReport_(\d{4})_(\d{2})_(\d{2})",
            prefix="comparisonReport_%Y_%m_%d",
            # The first file in the current 22-column layout.
            first_partition="2025-06-24",
        ),
        # The workbook's own columns, not the deprecated
        # `UNIS_CYCLECOUNT`'s, whose names match no header the workbook
        # sends - which is why 94% of its rows are NULL in every column. See
        # `sql/create_table_unis_cyclecount_migrated.sql`.
        columns=(
            "task",
            "ticket",
            "location",
            "status",
            "count_type",
            "type",
            "adjustment_id",
            "item",
            "item_desc",
            "count_qty",
            "count_uom",
            "system_qty",
            "system_uom",
            "item_diff_base_qty",
            "item_diff_qty",
            "item_diff_uom",
            "is_empty_location",
            "lp",
            "title",
            "goods_type",
            "wh_title",
            "created_time",
        ),
    ),
    UNISReportConfig(
        identifier="unis_inventory_migrated",
        remote_directory="Inventory",
        archive_directory="Archive/Inventory",
        pattern="shark_ninja_daily_inventory_report_*.xlsx",
        sheet_name="data",
        # `shark_ninja_daily_inventory_report_2026-09-07_.xlsx` - hyphens
        # here where the cycle count report uses underscores.
        file_dates=UNISFileDates(
            pattern=(
                r"^shark_ninja_daily_inventory_report_"
                r"(\d{4})-(\d{2})-(\d{2})"
            ),
            prefix="shark_ninja_daily_inventory_report_%Y-%m-%d",
            # The first date the archive holds.
            first_partition="2025-01-29",
        ),
        # These do mirror `UNIS_INVENTORY` column for column, which is what
        # makes the parallel run a row for row comparison for this report.
        columns=(
            "facility",
            "customer",
            "item",
            "item_description",
            "sn",
            "lot_no",
            "expiration_date",
            "mfg_date",
            "shelf_life_days",
            "qty",
            "unit",
            "original_base_qty",
            "conversion_qty",
            "conversion_unit",
            "total_weight",
            "weight_unit",
            "total_cft",
            "status",
            "good_type",
            "item_status",
            "lp",
            "location",
            "location_type",
            "capacity_type",
            "lpconfiguration",
            "stack",
            "title",
            "receive_id",
            "order_id",
            "po_no",
            "container_no",
            "pallet_no",
            "receive_date",
            "pallets",
        ),
    ),
)


def unis_config(identifier: str) -> UNISReportConfig:
    """One UNIS report's config, by the name of its table.

    A lookup rather than a dict keyed on the identifier, so that the
    identifier lives in exactly one place - the config itself - and cannot
    disagree with a key beside it.

    Args:
        identifier: The table's name.

    Returns:
        That report's config.

    Raises:
        KeyError: When no UNIS report has that identifier. Raised rather
          than returning `None`, so a typo fails at import instead of
          reaching a sensor that then quietly requests nothing.
    """
    for config in UNIS_MIGRATED_CONFIGS:
        if config.identifier == identifier:
            return config
    raise KeyError(f"No UNIS report is called `{identifier}`")


def unis_columns(identifier: str) -> tuple[str, ...]:
    """The columns one UNIS `_migrated` table declares.

    Args:
        identifier: The table's name.

    Returns:
        The declared columns, in the report's own order.
    """
    return unis_config(identifier).columns


# How long a delivery must sit unmodified before it is read, measured from
# its last write, so a workbook the 3PL is still uploading is never read.
UNIS_MINIMUM_AGE: Final = 300

# The UNIS account refuses a second session, and the deprecated
# `unis_inventory` and `unis_assets` pipelines in SN-DATA/DAGSTER still read
# it, so a download can be refused while one of them holds the account.
# Fifteen minutes clears their read of the ~9.5MB inventory workbook.
UNIS_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2,
    delay=constants.FIVE_MINUTES * 3,
)

# The concurrency pool both reports' downloads take, so a limit configured
# on the deployment serializes every read of the one UNIS account. Like
# `frontrow_ingestion`'s pools, it enforces nothing until that limit is
# set.
UNIS_SFTP_POOL: Final = "unis_sftp"

# How many days back a sensor tick looks. The archive has to be read at all,
# because the deprecated pipelines empty the inbox within minutes of a
# delivery landing, and it reaches back to 2021 - so an unbounded sensor
# would request a partition for every file in it. Seven days survives a
# weekend and a failed run. The window is inclusive at both ends, so a tick
# considers eight dates rather than seven.
UNIS_SENSOR_LOOKBACK_DAYS: Final = 7

# Offset from each other, and clear of the 13:00 the older UNIS and Universal
# schedules share and Barrett's 13:30, so four partners do not write into the
# one schema at the same moment. Both reports read the one UNIS account.
UNIS_CYCLECOUNT_SCHEDULE_CRON: Final = "0 15 * * *"
UNIS_INVENTORY_SCHEDULE_CRON: Final = "30 15 * * *"


# `utils.to_snake_case` splits a run of capitals in the wrong place, so
# `WHTitle` becomes `wht_itle` and `LPConfiguration` becomes
# `lpc_onfiguration`. Both are mapped onto the name the table declares
# rather than carrying a typo into production; `lpconfiguration` is one word
# because the deprecated `UNIS_INVENTORY` spells it that way. A test pins
# these keys to what `normalize_column_name` produces, so correcting
# `to_snake_case` fails that test and points here.
UNIS_HEADER_RENAMES: Final[dict[str, dict[str, str]]] = {
    "unis_cyclecount_migrated": {"wht_itle": "wh_title"},
    "unis_inventory_migrated": {"lpc_onfiguration": "lpconfiguration"},
}


# GXO and MEMGXO are the same warehouse operator delivering two sites'
# reports into one directory on one account, and their eight files differ
# only by the prefix in the name. Generating both partners' configs from a
# single factory is what stops the two from drifting apart as reports are
# added or a pattern is corrected - GDPM-10665 asks for exactly that.
GXO_REMOTE_DIRECTORY: Final = "Received"

# The stem each delivered file carries, keyed by the report name used in the
# Snowflake table. Transcribed from the deprecated pipeline's
# `sftp_configs.py` in SN-DATA/DAGSTER, and since verified against the live
# account, which is the only record of what this 3PL actually names its
# files.
# Report name, the stem the 3PL puts in the file name, and the folder the
# delivery is eventually moved to under `/Archive`. The three cannot be
# derived from one another - `cyclecount` is `Cycle_Count` in a file name but
# `CycleCount` in a folder - so all three are declared together and every
# other GXO constant is generated from this one tuple.
_GXO_REPORTS: Final = (
    ("inventory", "Inventory_Availability", "Inventory"),
    ("cyclecount", "Cycle_Count", "CycleCount"),
    ("adjustment", "Inventory_Adjustment_Report", "Adjustment"),
    ("activity", "Inventory_Activity_Prior_Day", "Activity"),
)


# The delivered names end `-en_<date>T<time>.csv`, e.g.
# `GXO_CCC_Cycle_Count-en_2026-09-03T080014995Z.csv`. The date is what ties
# a delivery to a Dagster partition, so each report's asset selects the file
# whose name carries its own partition key rather than deriving the whole
# name the way `unis_inventory` can - the time part is not predictable.
# Verified against the live account: the time is nine digits and a `Z`, not
# the six the deprecated pipeline's `date_pattern` assumed.
GXO_FILE_DATE_SEPARATOR: Final = "-en_"


def _gxo_family_configs(
    table_prefix: str, file_prefix: str
) -> list[SFTPConfig]:
    """The four report configs for one partner in the GXO family.

    Args:
        table_prefix: Leading segment of the Snowflake table names, e.g.
          `gxo`.
        file_prefix: Leading segment of the delivered file names, e.g.
          `GXO_CCC`, which is the only thing separating this partner's
          files from the other's in the shared directory.

    Returns:
        One `SFTPConfig` per report, in `_GXO_REPORTS` order.
    """
    return [
        SFTPConfig(
            remote_directory=GXO_REMOTE_DIRECTORY,
            # Every stem is followed by `-en_` and a timestamp, so the four
            # globs cannot match each other's files even though three of
            # the stems begin with `Inventory`.
            pattern=f"{file_prefix}_{stem}{GXO_FILE_DATE_SEPARATOR}*.csv",
            header_line=0,
            # `_migrated` is required by GDPM-10665, not decoration: the
            # deprecated pipeline still writes `gxo_inventory` and its
            # siblings, so these tables have to sit beside the originals
            # until that pipeline is switched off. This is also the data
            # set name, and so the S3 key and the DDL script's name.
            identifier=f"{table_prefix}_{report}_migrated",
        )
        for report, stem, _ in _GXO_REPORTS
    ]


# The two sites of the one warehouse operator, in the order their jobs and
# schedules run. Named here because more than the config list keys off them:
# both sites' jobs read the one SFTP account, so each site's sensor and
# schedule has to know the other's job name to serialize against it.
GXO_FAMILY_SITES: Final[tuple[str, ...]] = ("gxo", "memgxo")

GXO_CONFIGS = _gxo_family_configs("gxo", "GXO_CCC")
MEMGXO_CONFIGS = _gxo_family_configs("memgxo", "GXO_HLM")

# Where a delivery goes once it leaves `/Received`, keyed by table name.
# Something outside both repos does the moving, so these are read-only to us
# and nothing here ever writes to them.
#
# Measured on the live account 2026-09-03: the two sites' trees are
# symmetric, GXO's four folders sitting directly under `/Archive` and
# MEMGXO's four under `/Archive/MEMGXO`, and between them they hold roughly
# 3.4 years of deliveries (GXO's oldest is 2023-04-03). That is what makes
# the backstop schedules work at all - by the time they fire at 14:00 and
# 14:30 UTC the day's batch has already left `/Received` - and it is also
# what makes a Dagster backfill over past partitions possible.
_GXO_ARCHIVE_ROOT: Final = "Archive"

GXO_ARCHIVE_DIRECTORIES: Final[dict[str, str]] = {
    f"{table_prefix}_{report}_migrated": "/".join(
        part
        for part in (_GXO_ARCHIVE_ROOT, site_folder, archive_folder)
        if part
    )
    for table_prefix, site_folder in (("gxo", ""), ("memgxo", "MEMGXO"))
    for report, _, archive_folder in _GXO_REPORTS
}

# Each site's first partition, keyed by the `GXO_FAMILY_SITES` name. A
# start date only has to be early enough to cover what the site's tables
# are for, and late enough that a backfill cannot ask for a delivery the
# SFTP account no longer holds.
#
# The two sites need different answers, which is why this is a mapping
# rather than one date shared by all eight reports. GXO starts at the
# earliest delivery date the deprecated tables' rows carry (the day after an
# activity, adjustment or count, or an inventory's as-of date), so their
# whole history can be replayed from the archive.
#
# MEMGXO is a dead source: measured on the live account, its last delivery
# of any report was 2025-02-17. No sensor tick can fire for a site that
# delivers nothing, so its tables only fill by backfill, and it starts at the
# first date its archive holds all four of its reports: measured 2026-09-08,
# 514 of the 521 dates from 2023-09-16 to 2025-02-17 have the full set.
GXO_FAMILY_PARTITION_START_DATES: Final[dict[str, str]] = {
    "gxo": "2024-10-11",
    "memgxo": "2023-09-16",
}

# How many days back a GXO-family sensor tick looks; older dates are a
# backfill's.
GXO_SENSOR_LOOKBACK_DAYS: Final = 7

# How still a file must be before a sensor will fire for it, so a workbook
# mid-upload is never read. Replaces the blind `time.sleep` the dlt
# pipelines use. The batch lands at 08:53 UTC, so 300 seconds makes it
# eligible at ~08:58:45 and a five-minute sensor catches it by ~09:00.
GXO_MINIMUM_AGE: Final = 300

# The columns each report delivers, in the report's order, named as
# `sql/create_table_<table>.sql` declares them. Copied from the deprecated
# tables, which is what these are compared against.
#
# Deliberately duplicated from the SQL: the asset check needs them without a
# Snowflake round trip, and a unit test parses all eight scripts and asserts
# the two copies stay equal. This is also the shape MEMGXO still sends, since
# it stopped delivering before either `GXO_HEADER_RENAMES` rename.
_GXO_REPORT_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "inventory": (
        "warehouse",
        "item_id",
        "description",
        "qty",
        "uom",
        "status",
        "mbi_status",
        "as_of_date",
        "allocated",
        "gtin",
        "net_available",
        "velocity",
        "retail_vs_club",
        "upc",
        "case_quantity",
        "pallet_quantity",
        "cases_onhand",
        "pallets_onhand",
        "cases_available",
        "pallets_available",
    ),
    "cyclecount": (
        "company",
        "location_id",
        "item_id",
        "create_date_time",
        "counted_date_time",
        "count_quantity",
        "system_quantity",
    ),
    "adjustment": (
        "activity_date_time",
        "reference_type",
        "reason_code_id",
        "adjustment_reason_description",
        "item",
        "bin_location",
        "net_change_qty",
        "pix_entry_reference_text",
        "pix_entry_secondary_reference_text",
        "note1",
    ),
    "activity": (
        "sort_key",
        "transaction_date",
        "mbi_transaction_type",
        "mbi_description",
        "item",
        "item_description",
        "supplier_code",
        "supplier_name",
        "qty_cartons",
        "quantity",
        "asn",
        "bol_num_alpha",
        "container_id",
        "pro_num_alpha",
        "seal",
        "customer_po",
        "load_num",
        "route",
        "warehouse",
        "inventory_sts",
        "mbi_inventory_sts",
        "description",
        "quantity_um",
        "club",
        "customer_name",
        "warehouse_channel",
    ),
}

# Columns GXO has renamed since the deprecated tables were created, source
# name to the name the table declares. Found by `_gxo_family`'s
# `columns_are_declared` check on its first live run and then dated by reading
# the headers of every file in the archive:
#
#   `gxo_adjustment_migrated`  `Adjustment Description`
#                              -> `adjustment_reason_description`  2025-07-24
#   `gxo_activity_migrated`    `PO #` -> `container_id`            2026-03-27
#
# Both are a rename in place: same column count, same position, every other
# column identical. The direction is deliberate and it is the opposite of
# what this module did before. These tables mirror the deprecated ones
# column for column so that their history can be loaded straight across with
# SQL, so the table keeps the *old* name and the incoming header is mapped
# onto it - rather than the table following the source and diverging.
#
# What this must not do is repeat the deprecated pipeline's mistake. That
# pipeline loads with `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` and no
# reconciliation, so since those dates it has written NULL into the old
# column and **silently discarded the new one** - about thirteen months of
# `Adjustment Description` and five of `PO #`. Mapping the header onto the
# declared name keeps the same schema while still landing the value.
#
# This does assert that the two names mean the same field, which the earlier
# revision of this module refused to. Mapping them together is what makes a
# SQL backfill from `GXO_ACTIVITY.CONTAINER_ID` continuous with the rows
# loaded here, and that continuity is the point of the mirroring.
#
# MEMGXO needs no entry. Its newest file is from 2025-02-17 and carries
# `Container_id` and `Adjustment Reason Description` already, matching both
# its own deprecated tables and these.
GXO_HEADER_RENAMES: Final[dict[str, dict[str, str]]] = {
    "gxo_adjustment_migrated": {
        "adjustment_description": "adjustment_reason_description"
    },
    "gxo_activity_migrated": {"po": "container_id"},
}


def _gxo_source_columns() -> dict[str, tuple[str, ...]]:
    """The four report shapes keyed by table name, for both sites.

    These are the names the tables declare and the names a row carries by
    the time `_gxo_family.read_report` has finished with it, which for two
    GXO tables is not what the CSV header says - `GXO_HEADER_RENAMES` maps
    those onto the declared name before the check ever sees them. Both sites
    therefore have identical shapes here, exactly as their deprecated
    counterparts do.

    Returns:
        One entry per table, in the report's own column order.
    """
    return {
        f"{table_prefix}_{report}_migrated": columns
        for table_prefix in ("gxo", "memgxo")
        for report, columns in _GXO_REPORT_COLUMNS.items()
    }


GXO_SOURCE_COLUMNS: Final[dict[str, tuple[str, ...]]] = _gxo_source_columns()

# Columns the loader adds to the CSV on top of the source columns. There
# are none: these tables mirror the deprecated ones, which carry no row
# number, so nothing is added. `_loaded_at` and `file_name` are not in
# the CSV either - `snowflake.Client.copy_file_into_table` stamps those.
GXO_LOADER_COLUMNS: Final[tuple[str, ...]] = ()

# Names the Dagster concurrency pool both sites' downloads take, so a limit
# of 1 configured on the deployment serializes every read of the one SFTP
# account they share. See the comment on the `_local` asset in `_gxo_family`.
GXO_SFTP_POOL: Final = "gxo_sftp"

# The pool Metro's and Motivational's `_migrated` downloads from the caftp
# account take; it enforces nothing until the deployment sets a limit.
CAFTP_SFTP_POOL: Final = "caftp_sftp"

# Several 3PLs' jobs read the caftp account, so a session refused while
# another holds it is expected; fifteen minutes outlasts any download.
CAFTP_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2,
    delay=constants.FIFTEEN_MINUTES,
)

# One name for the caftp account, so every family on it registers under
# it and each family's guard sees the others' jobs.
CAFTP_ACCOUNT: Final = "caftp"

# Both GXO-family jobs read one SFTP account, and a parse that holds it can
# refuse every other session on it - that is what cost the deprecated
# pipeline four red runs on 2026-08-27. The download is therefore worth
# retrying rather than failing the partition, and fifteen minutes is long
# enough for the other job's download to have finished. `unis_inventory`
# carries the same policy for the same reason.
GXO_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2,
    delay=constants.FIFTEEN_MINUTES,
)

# Deliberately offset from the 13:00 slot UNIS and Universal share, from
# Barrett's 13:30, and from each other, so four partners' loads do not write
# into the `third_party_logistics` schema at one moment. The two GXO-family
# partners additionally share one SFTP account, where concurrent reads
# contend with each other.
GXO_SCHEDULE_CRON: Final = "0 14 * * *"
MEMGXO_SCHEDULE_CRON: Final = "30 14 * * *"

UNIVERSAL_CONFIGS = [
    SFTPConfig(
        remote_directory="Universal",
        pattern="*.csv",
        header_line=0,
        identifier="universal_inventory_dlt",
    ),
    SFTPConfig(
        remote_directory="Universal/CycleCount",
        pattern="*.csv",
        header_line=0,
        identifier="universal_cyclecount_dlt",
    ),
]

# Conforming Barrett workbooks are identified by their sheet name, not by
# their file name: the 31 usable files in this folder span six unrelated
# naming schemes, while four legacy workbooks use a `Sheet1` layout with a
# different, 10-column header. Requiring this sheet skips those four, and
# the `.xlsx` glob below skips a fifth file that is not valid xlsx at all.
BARRETT_CYCLECOUNT_SHEET_NAME: Final = "CC Report"

# The 3PL browses this folder by hand and nothing here may move, rename or
# delete a file in it, so the folder is loaded as a whole on every run
# rather than incrementally - see `barrett_cyclecount`'s module docstring.
BARRETT_CYCLECOUNT_REMOTE_DIRECTORY: Final = "barrett/CycleCount"
BARRETT_CYCLECOUNT_FILE_PATTERN: Final = "*.xlsx"
BARRETT_CYCLECOUNT_HEADER_LINE: Final = 0

# Minimum age (in seconds) a file's `st_mtime` must have before it is
# considered, by either the sensor or the loader: excludes a file that is
# still being uploaded, so neither fires a run against, nor reads, a
# truncated workbook. A file skipped for being too young is picked up whole
# by the next run, since every run reloads the entire folder.
BARRETT_CYCLECOUNT_MINIMUM_AGE: Final = 120

# Deliberately offset from the shared "0 13 * * *" slot the UNIS and
# Universal schedules share - see the cron's use site in `definitions.py`.
BARRETT_CYCLECOUNT_SCHEDULE_CRON: Final = "30 13 * * *"

# The sensor does not come back for a failed run - its cursor advanced when
# the run was requested - so a transient Snowflake failure otherwise leaves
# the table on the previous run's snapshot until the next day's schedule.
# Retrying keeps that staleness seconds long instead of hours. The whole
# asset is idempotent (see `overwrite_barrett_cyclecount.sql`), so a retry
# re-running the DDL, the copy and the overwrite is harmless.
BARRETT_CYCLECOUNT_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=2, delay=60
)

# The `CC Report` columns `sql/create_table_barrett_cyclecount.sql` declares,
# in its order and snake cased as `utils.read_excel_sheets` writes them into
# the CSV. Duplicated from that file on purpose, so
# `barrett_cyclecount_columns_are_declared` can compare a run's own CSV
# against them without a Snowflake round trip; a unit test parses the SQL and
# asserts the two stay equal, so they cannot drift apart.
BARRETT_CYCLECOUNT_SOURCE_COLUMNS: Final = (
    "counted_date",
    "wms_item",
    "oracle_item",
    "item_long_description",
    "velocity",
    "location",
    "inventory_organization",
    "quantity_counted",
    "quantity_system",
    "quantity_variance",
    "reporting_cost",
    "accuracy",
    "amount_variance",
)

# The two columns `utils.read_excel_sheets` adds to every row, which are in
# the CSV but come from the loader rather than the sheet. `_loaded_at` is not
# here: `copy_file_into_table` stamps it in Snowflake, so it never appears in
# the CSV.
BARRETT_CYCLECOUNT_LOADER_COLUMNS: Final = ("_raw_filename", "_row_number")
