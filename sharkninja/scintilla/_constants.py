"""Constants for Walmart Cloud Feeds, shared through Delta Sharing."""

import dataclasses
import re
from typing import Final, Optional

from sharkninja.common import division

DOMAIN: Final = division.DomainName("scintilla")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "SCINTILLA"

# The profile JSON. A staging client id works only on the staging endpoints.
PROFILE_ENV_VAR: Final = "WALMART_CLOUD_FEEDS_PROFILE"
PROFILE_VERSION: Final = 2
PROFILE_TYPE: Final = "oauth_client_credentials"

# Walmart rejects other values with HTTP 400 AUTHORIZATION_FAILURE.
# That error hides the real cause.
CAPABILITIES_HEADER: Final = "delta-sharing-capabilities"
CAPABILITIES_VALUE: Final = (
    "responseformat=delta;readerfeatures=deletionvectors,columnmapping"
)
TABLE_VERSION_HEADER: Final = "Delta-Table-Version"

# Walmart writes these columns into the data files. The load removes them.
CHANGE_TYPE_COLUMN: Final = "_change_type"
IS_CDC_COLUMN: Final = "__is_cdc"

S3_PREFIX: Final = "scintilla"
PARQUET_SUFFIX: Final = ".parquet"

MAX_RETRIES: Final = 5
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_RETRY_WAIT_SECONDS: Final = 300
# Tokens last 30 minutes and file links 60. The client renews both early.
EXPIRY_MARGIN_SECONDS: Final = 300
# Walmart's lifetime, for a token response without expires_in.
DEFAULT_TOKEN_SECONDS: Final = 1800
LIST_PAGE_SIZE: Final = 500
DOWNLOAD_CHUNK_BYTES: Final = 1024 * 1024
# The files are small, so round trips take most of the time.
STAGE_WORKERS: Final = 8

SCHEDULE_TIMEZONE: Final = "America/Los_Angeles"
# Walmart writes the previous day's files at approximately 04:30-06:00 Pacific.
SCHEDULE_HOUR: Final = 6
SCHEDULE_MINUTE: Final = 30

_SNOWFLAKE_TABLE_PATTERN: Final = re.compile("[A-Z][A-Z0-9_]*")
_COLUMN_PATTERN: Final = re.compile("[a-z][a-z0-9_]*")
_NAME_PREFIX_PATTERN: Final = re.compile("([a-z][a-z0-9]*_)?")


@dataclasses.dataclass(frozen=True)
class Feed:
    """One country share with its profile and destinations.

    US names have no country prefix. Other feeds use ``name_prefix`` after
    the domain.
    """

    code: str
    schema_name: str
    s3_prefix: str
    profile_env_var: str
    # Walmart names each share after its country, so a profile for the wrong
    # country fails before it loads into the wrong schema.
    share_prefix: str
    name_prefix: str = ""

    def __post_init__(self) -> None:
        """An error if a name is not plain. Names go into SQL and S3 keys."""
        if not _SNOWFLAKE_TABLE_PATTERN.fullmatch(self.schema_name):
            raise ValueError(
                f"Schema name {self.schema_name!r} must be upper case letters, "
                f"digits and underscores, starting with a letter."
            )
        if not _COLUMN_PATTERN.fullmatch(self.s3_prefix):
            raise ValueError(
                f"S3 prefix {self.s3_prefix!r} must be lower case letters, "
                f"digits and underscores, starting with a letter."
            )
        if not _NAME_PREFIX_PATTERN.fullmatch(self.name_prefix):
            raise ValueError(
                f"Name prefix {self.name_prefix!r} must be empty or lower case "
                f"letters and digits that end with an underscore."
            )

    @property
    def versions_table(self) -> str:
        """The table that records the last loaded version of each table."""
        return f"{self.schema_name}.LOADED_VERSIONS"


# The asset tag that names an asset's feed, for jobs and UI filters.
FEED_TAG: Final = "feed"

US_FEED: Final = Feed(
    code="us",
    schema_name=SCHEMA_NAME,
    s3_prefix=S3_PREFIX,
    profile_env_var=PROFILE_ENV_VAR,
    share_prefix="us_",
)
# Each country has its own schema, because each feed's replace DELETE and its
# versions table do not filter by country.
CA_FEED: Final = Feed(
    code="ca",
    schema_name="SCINTILLA_CA",
    s3_prefix="scintilla_ca",
    profile_env_var="WALMART_CLOUD_FEEDS_PROFILE_CA",
    share_prefix="ca_",
    name_prefix="ca_",
)
MX_FEED: Final = Feed(
    code="mx",
    schema_name="SCINTILLA_MX",
    s3_prefix="scintilla_mx",
    profile_env_var="WALMART_CLOUD_FEEDS_PROFILE_MX",
    share_prefix="mx_",
    name_prefix="mx_",
)


@dataclasses.dataclass(frozen=True)
class SharedTable:
    """A Walmart table and its load settings.

    ``replace_by`` enables incremental loads. Full reloads ignore
    ``recent_values``.
    """

    table: str
    snowflake_table: str
    replace_by: Optional[str] = None
    recent_values: Optional[int] = None
    keep_raw: bool = True
    # Only then can an empty Walmart snapshot empty the Snowflake table.
    may_be_empty: bool = False
    feed: Feed = US_FEED

    def __post_init__(self) -> None:
        """An error if a name is not a plain identifier. Names go into SQL."""
        if not _SNOWFLAKE_TABLE_PATTERN.fullmatch(self.snowflake_table):
            raise ValueError(
                f"Snowflake table name {self.snowflake_table!r} must be upper "
                f"case letters, digits and underscores, starting with a letter."
            )
        if self.replace_by is not None and not _COLUMN_PATTERN.fullmatch(
            self.replace_by
        ):
            raise ValueError(
                f"Column name {self.replace_by!r} must be lower case letters, "
                f"digits and underscores, starting with a letter."
            )
        if self.recent_values is not None and (
            self.replace_by is None or self.recent_values < 1
        ):
            raise ValueError(
                f"{self.table}: recent_values needs a replace_by column and a "
                f"value of at least 1."
            )

    @property
    def asset_prefix(self) -> str:
        """The prefix of this table's asset names."""
        return (
            f"{DOMAIN}_{self.feed.name_prefix}{self.snowflake_table.lower()}"
        )

    @property
    def job_suffix(self) -> str:
        """The part of a job name after the domain, for this table."""
        return f"{self.feed.name_prefix}{self.snowflake_table.lower()}"

    @property
    def snowflake_qualified_table(self) -> str:
        """The destination as ``SCHEMA.TABLE``."""
        return f"{self.feed.schema_name}.{self.snowflake_table}"

    @property
    def stage(self) -> str:
        """A stage for this table only. The common helper replaces stages."""
        return f"{self.feed.schema_name}.{self.snowflake_table}_STAGE"

    @property
    def s3_prefix(self) -> str:
        """The S3 prefix below the environment segment."""
        return f"{self.feed.s3_prefix}/{self.snowflake_table.lower()}"


# Walmart rewrites all 156 upc_sales weeks each Monday.
UPC_SALES_RECENT_WEEKS: Final = 8

# Monthly full reload of recent_values tables, three hours after the daily run.
FULL_RELOAD_DAY_OF_MONTH: Final = 1
FULL_RELOAD_HOUR: Final = 9

# Incremental tables keep values that leave the share (sales: rolling 3 years).
SHARED_TABLES: Final[tuple[SharedTable, ...]] = (
    SharedTable("omni_item_dim", "OMNI_ITEM_DIM"),
    SharedTable("omni_sales", "OMNI_SALES", replace_by="bus_dt"),
    SharedTable("store_sales", "STORE_SALES", replace_by="bus_dt"),
    SharedTable("upc_attr", "UPC_ATTR"),
    # SharkNinja has no custom attributes in Walmart today.
    SharedTable("upc_custom_attr", "UPC_CUSTOM_ATTR", may_be_empty=True),
    SharedTable("item_affinity", "ITEM_AFFINITY", replace_by="wm_yr_wk_nbr"),
    SharedTable("calendar_dim", "CALENDAR_DIM"),
    # Only 11 plain columns, so RAW_DATA would add size and no information.
    SharedTable(
        "upc_sales",
        "UPC_SALES",
        replace_by="wm_yr_wk_nbr",
        recent_values=UPC_SALES_RECENT_WEEKS,
        keep_raw=False,
    ),
    SharedTable("store_dim", "STORE_DIM"),
    SharedTable("dc_dim", "DC_DIM"),
    SharedTable("dc_invt", "DC_INVT", replace_by="invt_dt"),
    # About 726 million plain rows, so RAW_DATA would add size only.
    SharedTable(
        "store_invt", "STORE_INVT", replace_by="bus_dt", keep_raw=False
    ),
    SharedTable("ecom_invt", "ECOM_INVT", replace_by="rpt_dt"),
    SharedTable("ecom_instock_pct", "ECOM_INSTOCK_PCT", replace_by="rpt_dt"),
    SharedTable(
        "fc_ecom_instock_pct", "FC_ECOM_INSTOCK_PCT", replace_by="rpt_dt"
    ),
    SharedTable("store_fulfillment", "STORE_FULFILLMENT", replace_by="bus_dt"),
    SharedTable("ecom_returns", "ECOM_RETURNS", replace_by="bus_dt"),
    SharedTable("ecom_prod_cntnt_score", "ECOM_PRODUCT_CONTENT_SCORE"),
    SharedTable("store_returns", "STORE_RETURNS", replace_by="rtn_dt"),
    # About 164 million plain rows, so RAW_DATA would add size only.
    SharedTable(
        "digital_transactability",
        "DIGITAL_TRANSACTABILITY",
        replace_by="rpt_dt",
        keep_raw=False,
    ),
    SharedTable("dc_alignment", "DC_ALIGNMENT"),
    SharedTable(
        "bkrm_adj",
        "BKRM_ADJ",
        replace_by="invt_adj_dt",
    ),
    SharedTable(
        "oos_root_cause",
        "OOS_ROOT_CAUSE",
        replace_by="bus_dt",
    ),
)

# CA tables use the US load settings so that both feeds stay compatible for a union.
_CA_TABLES: Final = frozenset(
    {
        "omni_item_dim",
        "omni_sales",
        "store_sales",
        "upc_attr",
        "item_affinity",
        "calendar_dim",
        "upc_sales",
        "store_dim",
        "dc_dim",
        "dc_invt",
        "store_invt",
        "store_fulfillment",
        "ecom_returns",
        "ecom_prod_cntnt_score",
        "store_returns",
        "dc_alignment",
        "bkrm_adj",
    }
)
# CA-only tables have no loaded US counterpart.
# Keep invt_adj disabled because no report uses it.
_CA_ONLY_TABLES: Final[tuple[SharedTable, ...]] = (
    # The US share has no import DC alignment.
    SharedTable("import_dc_algn", "IMPORT_DC_ALGN", feed=CA_FEED),
    # SharedTable("invt_adj", "INVT_ADJ", replace_by="adj_dt", feed=CA_FEED),
)
CA_SHARED_TABLES: Final[tuple[SharedTable, ...]] = (
    tuple(
        dataclasses.replace(shared_table, feed=CA_FEED)
        for shared_table in SHARED_TABLES
        if shared_table.table in _CA_TABLES
    )
    + _CA_ONLY_TABLES
)
# The MX share has the same US tables as the CA share.
_MX_TABLES: Final = _CA_TABLES
# MX store sales use visit date for partitions because the share has no
# bus_dt column.
_MX_REPLACE_BY: Final[dict[str, str]] = {"store_sales": "visit_local_dt"}
MX_SHARED_TABLES: Final[tuple[SharedTable, ...]] = tuple(
    dataclasses.replace(
        shared_table,
        feed=MX_FEED,
        replace_by=_MX_REPLACE_BY.get(
            shared_table.table, shared_table.replace_by
        ),
    )
    for shared_table in SHARED_TABLES
    if shared_table.table in _MX_TABLES
)
ALL_SHARED_TABLES: Final[tuple[SharedTable, ...]] = (
    SHARED_TABLES + CA_SHARED_TABLES + MX_SHARED_TABLES
)
FEEDS: Final[tuple[Feed, ...]] = (US_FEED, CA_FEED, MX_FEED)
