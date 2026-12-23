"""Constants for the New Horizons SFTP pipeline.

Four New Horizons Oracle exports are delivered daily to an SFTP site. Each is
pulled into memory, written to S3 as a CSV, and loaded (truncate + replace)
into its typed Snowflake table in the ``NEW_HORIZONS_SFTP`` schema (the
database comes from the injected ``snowflake`` resource) via a stage created
over the run's S3 prefix. No local disk is used.
"""

import dataclasses
from typing import Final, Optional

from sharkninja.common import division

# Domain drives naming/tags; must be a valid lowercase Snowflake identifier.
# Deliberately distinct ("nh_sftp") so the job name and the domain tag in this
# SharkNinja code location cannot collide with a standalone New Horizon Daily
# code location.
DOMAIN: Final = division.DomainName("nh_sftp")
# Display group in the Dagster UI; kept as the upstream system name.
GROUP_NAME: Final = "Oracle"
COMPUTE_KIND: Final = "Oracle"

# Snowflake target. Names are schema-qualified only; the database is whatever
# the injected ``snowflake`` resource points at (SNOWFLAKE_DATABASE), never
# hardcoded here (mirrors the haus convention). The schema, its CSV file
# format, and the stage are all created by this module.
SCHEMA: Final = "NEW_HORIZONS_SFTP"
# CSV (PARSE_HEADER) file format created in the schema; used by COPY.
FILE_FORMAT: Final = f"{SCHEMA}.NEW_HORIZONS_SFTP_CSV_FORMAT"
# Module-owned external stage, created/replaced each run over the run's prefix.
STAGE: Final = f"{SCHEMA}.NEW_HORIZONS_SFTP_STAGE"

# S3 staging prefix (under DAGSTER_AWS_BUCKET). Each run writes a subfolder
# keyed by run id so loads are isolated.
S3_PREFIX: Final = "new_horizons_sftp"

# Metadata columns stamped on every row (kept from the legacy pipeline).
INGEST_TIMESTAMP_COLUMN: Final = "INGEST_TIMESTAMP"
INGEST_JOB_COLUMN: Final = "INGEST_JOB"
INGEST_JOB_VALUE: Final = "Dagster"
# Repo-standard load-audit column (TIMESTAMP_TZ NOT NULL, mirrors haus and the
# wider lake): the UTC time each run stamps the row on ingest.
LOADED_AT_COLUMN: Final = "_loaded_at"

# Daily sources: at :55 hourly from 18:00-23:00 every day (legacy cadence).
CRON: Final = "55 18,19,20,21,22,23 * * *"
# Weeks of Supply: once daily in the last hour of the business day (Eastern).
LAST_HOUR_OF_DAY_CRON: Final = "0 23 * * *"
WEEKS_OF_SUPPLY_TIMEZONE: Final = "US/Eastern"
TIMEZONE: Final = "UTC"

# SFTP resource key (defined in this module's Definitions) and env-var NAMES.
SFTP_RESOURCE_KEY: Final = "nh_sftp_resource"
SFTP_HOST: Final = "usftp.sharkninja.com"
SFTP_USER_ENV_VAR: Final = "SN_SFTP_NH_USER"
SFTP_PASSWORD_ENV_VAR: Final = "SN_SFTP_NH_PW"

SFTP_DOWNLOAD_ATTEMPTS: Final = 3
SFTP_RETRY_DELAY_SECONDS: Final = 30


@dataclasses.dataclass(frozen=True)
# pylint: disable-next=too-many-instance-attributes
class SourceSpec:
    """One New Horizons export: where to read it and where it lands.

    Attributes:
        key: Short identifier used in asset names, S3 file names, and logs.
        sftp_path: Absolute path of the drop on the SFTP server.
        target_table: Unqualified Snowflake table name in DATABASE.SCHEMA.
        delimiter: Field delimiter of the source file (tab or comma).
        is_zip: Whether ``sftp_path`` is a ZIP whose member holds the data.
        zip_member: Name of the CSV member inside the ZIP (when ``is_zip``).
        columns: Fixed upper-cased column projection to keep; ``None`` keeps
            every column in the source file.
        clean_leading_digits: Prefix an underscore to columns whose name starts
            with a digit and replace spaces with underscores (PO_DETAILS).
        clean_special_chars: Replace spaces with underscores and strip
            ``-``, ``.``, ``$``, ``(`` and ``)`` from header names before the
            fixed projection (WEEKS_OF_SUPPLY, whose headers carry them).
    """

    key: str
    sftp_path: str
    target_table: str
    delimiter: str = "\t"
    is_zip: bool = False
    zip_member: Optional[str] = None
    columns: Optional[tuple[str, ...]] = None
    clean_leading_digits: bool = False
    clean_special_chars: bool = False

    @property
    def s3_object_name(self) -> str:
        """The CSV file name written to S3 for this source."""
        return f"{self.key.upper()}.csv"

    def qualified_table(self) -> str:
        """The ``SCHEMA.TABLE`` name (database comes from the connection)."""
        return f"{SCHEMA}.{self.target_table}"


_OPEN_PO_COLUMNS: Final = (
    "ITEM_CODE",
    "ORG_CODE",
    "ETA_DATE",
    "TRANS_NUMBER",
    "INV_COMMENT",
    "SOURCE",
    "CUSTOMER_SUPPLIER_CONF_NO",
    "FORECAST_STATUS",
    "SUPPLY_CHAIN_DESIGNATION",
    "CLUB_SKU",
    "COST_SOURCE",
    "INCOMING_UNITS",
    "OUTGOING_UNITS",
    "INCOMING_AMT",
    "OUTGOING_AMT",
    "ETD_DATE",
    "TIME_SIG",
    "ORIGINAL_ETA_DATE",
    "ORG_CODE_ORIGINAL",
    "ORIGINAL_SOURCE",
    "RAW_DATA_SOURCE",
    "DESTINATION_TYPE_CODE",
    "CHANNEL_INFORMATION",
    "LINE_NUMBER",
)

OPEN_PO: Final = SourceSpec(
    key="open_po",
    sftp_path=(
        "/NewHorizons/NewHorizons/Export_from_NH/nh_exp_open_po_eta.txt"
    ),
    target_table="OPEN_PO",
    delimiter="\t",
    columns=_OPEN_PO_COLUMNS,
)

PO_DETAILS: Final = SourceSpec(
    key="po_details",
    sftp_path="/NewHorizons/NewHorizons/Export_from_NH/nh_005_PO_details.csv",
    target_table="NEW_HORIZON_PO_DETAILS_EXPORT",
    delimiter=",",
    clean_leading_digits=True,
)

THIRTEEN_WEEK_PLAN: Final = SourceSpec(
    key="thirteen_week_plan",
    sftp_path="/NewHorizons/NewHorizons/Export_from_NH/nh_exp_eta_etd.zip",
    target_table="THIRTEEN_WEEK_PLAN",
    delimiter="\t",
    is_zip=True,
    zip_member="nh_exp_eta_etd.csv",
)

_WEEKS_OF_SUPPLY_COLUMNS: Final = (
    "CUSTOMER_ACCOUNT_CODE",
    "CUSTOMER_ACCOUNT_DESC",
    "CUSTOMER_ACCOUNT_ID",
    "DC_CODE",
    "DC_DESC",
    "H300A_QTY_ON_HAND",
    "H300A1_HISTORICAL_SHIPMENT_DURING_THE_WEEK",
    "H300B_TOTAL_DEMAND",
    "H300B1_DEMAND_NET_SO_KITTING_TTL_REV",
    "H300S_TOTAL_DEMAND_S",
    "H301_JIT_PLAN_ORDER_QTY",
    "H301_VENDOR_EXP_CAL",
    "H302_PO_SUGGESTED_ISSUE_DATE_BASED_ON_FINAL_QTY",
    "H303_PO_SUGGESTED",
    "H303A_PO_SUGGESTED_ETD",
    "H303A_PO_SUGGESTED_QTY_OVERRIDE",
    "H303B_PO_SUGGESTED_FINAL",
    "H303C_FINAL_SUPPLY_PLAN_ETD",
    "H303D_CUMU_FINAL_SUPPLY_PLAN_ETD",
    "H303D_FINAL_SUPPLY_PLAN_ETA",
    "H303D1_CUMU_TOTAL_SUGGESTED_ETD",
    "H303S_PO_SUGGESTED_ETD_S",
    "H303S_PO_SUGGESTED_S",
    "H304E1_CUMU_FINAL_SUPPLY_PLAN_GAP",
    "H305A_PROJ_AVAILABLE_WOS_WITH_SUGGESTED_POS",
    "H305A_WOS",
    "H305B_AVERAGE_FCST_IN_LEAD_TIME",
    "H306A_PROP_EVENT_SUGGESTED_PO_ETD_DELTA_SC1",
    "H306B_OFFLINE_SUGGESTED_PO_ETD_DELTA_SC2",
    "H307A_IR_ADJ",
    "H307B_OPEN_IR_LOADED",
    "H307D_PAPER_TRANS",
    "H308_INCOMING_SUPPLY",
    "H308A_INCOMING_SUPPLY_REV",
    "H309A_PO_IN_TRANSIT",
    "H309B_PO_OPEN",
    "H309B_PO_OPEN_ETD_LOADED",
    "H309B_PROMO_EVENT",
    "H309C_PO_PLANNED_QTY_LAST_WEEK",
    "H309C_PO_SUGGESTED_ETD_LAST_WEEK",
    "H309E_PO_ETD_PLUS_OPEN_PO_ETD",
    "H309F_PO_SUGGESTED_WO_13_WK_PLAN",
    "H309F_PO_SUGGESTED_WO_13_WK_PLAN_ETD",
    "H310_PROJ_ON_HAND_WITH_SUGGESTED_POS_UNITS",
    "H310C_PROJ_AVAIL_BALANCE_WITH_ADJUSTMENT",
    "H310C_PROJ_ON_HAND_WITH_SUGGESTED_POS_",
    "H310D_INVENTORY_VS_TARGET_SS",
    "H310D_INVENTORY_VS_TARGET_SS_SC1",
    "H310X_D_AND_S_13_WEEK_EXCEPTION",
    "H311_PROJ_ON_HAND_WO_SUGGESTED_POS_UNITS",
    "H311D_SALES_LOSS_UNITS",
    "H313A_BASELINE_FORECAST",
    "H313B_CONFIRMED_EVENT",
    "H313B_NET_FORECAST",
    "H313B_NET_FORECAST_PLUS_OPEN_CUST_ORDERS",
    "H313C_PROPOSED_EVENT_ORIGINAL",
    "H313C_PROPOSED_EVENT_TO_INCLUDE",
    "H313D_APPROVED_SHIPMENT_FORECAST",
    "H313D_APPROVED_SHIPMENT_FORECAST_LAG1",
    "H313E_DEMAND_FROM_KITTING",
    "H315B_TARGET_SAFETY_STOCK",
    "H315C_TARGET_SAFETY_STOCK_",
    "H316_OPEN_CUST_ORDERS",
    "H340A_FORECAST_OVERRIDE",
    "H401_TARGET_WOS",
    "H606_ON_HAND_ACTUAL",
    "ITEM_CODE",
    "ITEM_DESC",
    "ITEM_TYPE_CODE",
    "ITEM_TYPE_DESC",
    "MODEL_FAMILY_CODE",
    "MODEL_FAMILY_DESC",
    "PLANNING_DC_GROUP_CODE",
    "PLANNING_DC_GROUP_DESC",
    "SALES_DATE",
    "SUB_CATEGORY_CODE",
    "SUB_CATEGORY_DESC",
    "SUPER_VENDOR_CODE",
    "SUPER_VENDOR_DESC",
    "SUPPLY_CHAIN_DESIGNATION_CODE",
    "SUPPLY_CHAIN_DESIGNATION_DESC",
    "VENDOR_CODE",
    "VENDOR_DESC",
)

WEEKS_OF_SUPPLY: Final = SourceSpec(
    key="weeks_of_supply",
    sftp_path=(
        "/NewHorizons/NewHorizons/Export_from_NH/nh_exp_worksheet_27.zip"
    ),
    target_table="WEEKS_OF_SUPPLY",
    delimiter="\t",
    is_zip=True,
    zip_member="nh_exp_worksheet_27.csv",
    columns=_WEEKS_OF_SUPPLY_COLUMNS,
    clean_special_chars=True,
)

SOURCES: Final = (OPEN_PO, PO_DETAILS, THIRTEEN_WEEK_PLAN, WEEKS_OF_SUPPLY)
