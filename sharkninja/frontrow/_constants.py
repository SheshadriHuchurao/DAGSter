"""Constants for the frontrow module.

FrontRow sends five datasets for each of two zones. See frontrow.md.
"""

from typing import Final, NamedTuple

from sharkninja.common import constants, division

GROUP_NAME: Final = "frontrow"
JOB_NAME_END: Final = "ingest"
SCHEDULE_NAME: Final = "frontrow_daily_schedule"

# FrontRow exports both zones overnight -- EU lands around 01:00 and NA around
# 05:00 America/New_York -- so 05:30 clears the later of the two by about half
# an hour. The timezone anchor keeps that offset stable across the EST/EDT
# shift.
SCHEDULE_CRON: Final = "30 5 * * *"
SCHEDULE_TIMEZONE: Final = "America/New_York"

# FrontRow writes every feed daily, products included -- the S3 object versions
# show one rewrite per day, at the same time as the dated feeds. So two clear
# days with no new or restated file means the prefix has gone quiet: the
# failure which let the previous implementation run green for seven weeks.
MAX_DAYS_STALE: Final = 3

# How far back the freshness check reads Snowflake's COPY history. Its
# information_schema retention is 14 days and this stays a day inside it:
# start_time is computed from the session clock, so asking the table function
# for its own boundary is asking it to raise. The slack costs nothing against
# a 3-day threshold.
COPY_HISTORY_LOOKBACK_DAYS: Final = 13

# How long a batch may sit in a landing table before the age prune removes it.
# Only reachable by a run which died between its COPY and its load; a healthy
# run clears its own rows.
LANDING_RETENTION_DAYS: Final = 7
DOMAIN: Final = division.DomainName(GROUP_NAME)
FRONTROW_SCHEMA: Final = "FRONTROW"
BUCKET: Final = constants.SFTP_S3_BUCKET
FILE_FORMAT_NAME: Final = f"{FRONTROW_SCHEMA}.parquet_format"

# The vendor's test artefacts live in a sibling ``one-off-test`` folder and
# hold different data, so a stage must point at an exact dataset directory,
# never a zone root. No trailing slash -- create_or_replace_stage appends one.
_PREFIX_TEMPLATE: Final = (
    "frontrow-prod/{zone}/daily-media-and-sales/{dataset}"
)

_EU_ZONE: Final = "shark_ninja"
_NA_ZONE: Final = "shark_ninja_na"


class KeyColumn(NamedTuple):
    """A business-key column materialised alongside the raw VARIANT.

    Attributes:
        name: The column name in Snowflake.
        sql_type: The Snowflake type of the column.
        source: The expression selecting the value out of the Parquet row
            during ``COPY INTO``.
    """

    name: str
    sql_type: str
    source: str


REPORT_DATE: Final = KeyColumn("report_date", "DATE", "$1:DataDate::date")
# ASINMP joins the ASIN to its marketplace. Do not use it for ASIN below,
# which holds a bare ASIN. The two columns are not interchangeable.
ASIN_MARKETPLACE: Final = KeyColumn(
    "asin_marketplace", "VARCHAR", "$1:ASINMP::varchar"
)
CAMPAIGN_TYPE: Final = KeyColumn(
    "campaign_type", "VARCHAR", '$1:"Campaign Type"::varchar'
)
CURRENCY_PAIR: Final = KeyColumn(
    "currency_pair", "VARCHAR", "$1:currency_pair::varchar"
)
# These ids are 18-digit int64 values. A float would round them.
ORDER_ID: Final = KeyColumn("order_id", "NUMBER", "$1:orderId::number")
LINE_ITEM_ID: Final = KeyColumn(
    "line_item_id", "NUMBER", "$1:lineItemId::number"
)
# A bare ASIN, with no marketplace. See ASIN_MARKETPLACE above. It holds
# 'Unallocated' when the vendor cannot attribute the spend to a product.
ASIN: Final = KeyColumn("asin", "VARCHAR", "$1:asin::varchar")
CONVERSION_TYPE: Final = KeyColumn(
    "conversion_type", "VARCHAR", "$1:conversionType::varchar"
)


class Feed(NamedTuple):
    """One FrontRow dataset in one zone.

    Attributes:
        name: The Snowflake table name and the suffix of the asset name.
        prefix: The S3 prefix of the dataset directory, without a trailing
            slash.
        key: The columns forming the feed's unique business key.
        tiebreak: An optional extra ``ORDER BY`` term applied after
            ``_source_modified_at DESC`` when two rows share a key.
        description: Prose for the Dagster asset.
        snapshot: Whether the vendor restates every row of this feed
            rather than sending a dated increment. A snapshot feed
            replaces its target outright.
        strict_key: Whether a duplicate on the business key fails the run
            rather than warning. See frontrow.md for the feeds which set
            it.
    """

    name: str
    prefix: str
    key: tuple[KeyColumn, ...]
    tiebreak: str
    description: str
    snapshot: bool = False
    strict_key: bool = False

    @property
    def landing_table(self) -> str:
        """The table which ``COPY INTO`` writes newly arrived files into."""
        return f"{self.name}_landing"

    @property
    def stage(self) -> str:
        """The external stage over the feed's S3 prefix."""
        return f"s3_frontrow_{self.name}_stage"


def _prefix(zone: str, dataset: str) -> str:
    return _PREFIX_TEMPLATE.format(zone=zone, dataset=dataset)


# The NA sales export carries duplicate rows -- 450 across 137 of its 192
# files -- including a genuine collision on 2026-03-18 where one row holds
# zeroed metrics and its twin NULLs across every measure. Prefer the more
# populated row, counting all eight metrics rather than probing one, since a
# collision the other way round would resolve to the emptier row. EU sales is
# clean, so this is inert there.
_SALES_METRICS: Final = (
    "customerReturns_manu",
    "shippedUnits_manu",
    "orderedUnits",
    "orderedRevenue_amount",
    "orderedRevenue_EUR",
    "shippedCogs_manu_EUR",
    "shippedRevenue_manu_EUR",
    "glanceViews",
)
_SALES_TIEBREAK: Final = (
    " + ".join(
        f"iff(raw_data:{metric} is null, 0, 1)" for metric in _SALES_METRICS
    )
    + " desc"
)

_MEDIA_KEY: Final = (REPORT_DATE, ASIN_MARKETPLACE, CAMPAIGN_TYPE)
_SALES_KEY: Final = (REPORT_DATE, ASIN_MARKETPLACE)
_CURRENCY_KEY: Final = (REPORT_DATE, CURRENCY_PAIR)
_PRODUCTS_KEY: Final = (ASIN_MARKETPLACE,)
# This grain has no duplicate rows. A grain of date, advertiser, ASIN and
# country leaves 730,537 duplicates in NA, which the MERGE would discard.
_DSP_ASIN_PERF_KEY: Final = (
    REPORT_DATE,
    ORDER_ID,
    LINE_ITEM_ID,
    ASIN,
    CONVERSION_TYPE,
)

_MEDIA_DESCRIPTION: Final = (
    "DSP and Sponsored Ads performance per ASIN, marketplace and campaign "
    "type per day. FrontRow's DSP view briefly emitted duplicate rows which "
    "split spend across them; they fixed it at source and re-exported the "
    "history on 2026-08-11, and the key holds on all 780 files since."
)
_SALES_DESCRIPTION: Final = (
    "Retail / Manufacturer performance per ASIN and marketplace per day -- "
    "ordered and shipped units, revenue and glance views."
)
_CURRENCY_DESCRIPTION: Final = (
    "Daily EUR-to-local exchange rates, used to convert the _EUR values in "
    "the media and sales feeds back to their original currency. FrontRow "
    "ships an identical copy in each zone."
)
_PRODUCTS_DESCRIPTION: Final = (
    "Product dimension mapping ASIN to SKU per marketplace, with brand and "
    "category attributes. Delivered as a full snapshot with no history, and "
    "loaded as one: the table is the snapshot the vendor last sent, so an "
    "ASIN they drop is dropped here too rather than lingering forever."
)

_DSP_ASIN_PERF_DESCRIPTION: Final = (
    "Amazon DSP performance for each report date, order, line item, ASIN "
    "and conversion type. See frontrow.md for how to sum allocatedCost."
)


class _Dataset(NamedTuple):
    """One FrontRow dataset, before it is bound to a zone.

    Attributes:
        suffix: The part of the feed name after the zone prefix.
        directory: The dataset directory under the zone's S3 prefix, which
            differs from the suffix where the vendor's folder name and the
            table name do not agree.
        key: The columns forming the feed's unique business key.
        tiebreak: An optional extra ``ORDER BY`` term.
        description: Prose for the Dagster asset.
        snapshot: Whether the vendor delivers a complete restatement.
        strict_key: Whether a duplicate key fails the run rather than warning.
    """

    suffix: str
    directory: str
    key: tuple[KeyColumn, ...]
    tiebreak: str
    description: str
    snapshot: bool = False
    strict_key: bool = False


# The vendor's folder structure is identical in both zones, so a dataset is
# described once and bound to each. Longhand said nothing the zone prefix does
# not, and let the two halves of a pair drift.
_DATASETS: Final = (
    _Dataset("media", "media", _MEDIA_KEY, "", _MEDIA_DESCRIPTION),
    _Dataset(
        "sales", "sales", _SALES_KEY, _SALES_TIEBREAK, _SALES_DESCRIPTION
    ),
    _Dataset(
        "currency_rates",
        "currency-rates",
        _CURRENCY_KEY,
        "",
        _CURRENCY_DESCRIPTION,
    ),
    _Dataset(
        "dsp_asin_perf",
        "dsp-asin-perf",
        _DSP_ASIN_PERF_KEY,
        "",
        _DSP_ASIN_PERF_DESCRIPTION,
        strict_key=True,
    ),
    _Dataset(
        "asin_sku",
        "products",
        _PRODUCTS_KEY,
        "",
        _PRODUCTS_DESCRIPTION,
        snapshot=True,
    ),
)

_ZONES: Final = (("eu", _EU_ZONE), ("na", _NA_ZONE))

FEEDS: Final[tuple[Feed, ...]] = tuple(
    Feed(
        name=f"{zone_prefix}_{dataset.suffix}",
        prefix=_prefix(zone, dataset.directory),
        key=dataset.key,
        tiebreak=dataset.tiebreak,
        description=dataset.description,
        snapshot=dataset.snapshot,
        strict_key=dataset.strict_key,
    )
    for zone_prefix, zone in _ZONES
    for dataset in _DATASETS
)
