"""Per-market Dagster assets for the Nubimetrics pipeline.

Each market gets its own chain, built by ``build_assets_for_site``:

    <site>_categories -> <site>_categories_file_s3 -> <site>_categories_snowflake
    <site>_sales_listings_file_s3 -> <site>_sales_listings_snowflake

The listings chain has two assets, not three: the fetch and the S3 write are
one asset so records stream rather than crossing an IO manager boundary as a
whole market-month. There is no <site>_sales_listings asset.

One chain per market rather than one shared fan-out, because the vendor issues
a separate seller id, token and subscription key per site and registers source
IPs per credential. A market whose credentials or allowlist entry lapse
therefore fails alone, leaving the other four to load, and the failing market
is named in the Dagster UI rather than buried in a log line.

See nubimetrics.md for scope, cost and failure modes.
"""

import dataclasses
import datetime
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import timestamp_utils

from .. import _api, _client, _constants, _snowflake
from . import _upload

# The most months one run may cover when a range is given. The largest market
# measured 350 API calls for a single month, so six months is ~2,100 against
# the 2,500 MAX_CALLS_PER_LISTINGS_RUN allows. A longer range would exhaust
# the budget partway through and leave the remaining months unloaded, so it is
# refused at launch rather than discovered an hour in.
_MAX_RANGE_MONTHS: Final = 6


class SalesListingsConfig(dagster.Config):
    """The months one listings run covers.

    Both values are a month, written as its first day (2025-01-01). The range
    includes both ends. Left empty - the default, and what the daily schedule
    runs with - the months come from the clock instead: see
    ``_api.months_to_fetch``.

    Set both to reload history while the vendor's 24-month window is open.
    The load is keyed by month, so re-running a range MERGEs over what is
    already there rather than duplicating it.

    Attributes:
        start_month: Oldest month to pull, inclusive.
        end_month: Newest month to pull, inclusive.
    """

    start_month: str = ""
    end_month: str = ""


# eq=False keeps the generated __eq__/__hash__ away: frozen dataclasses hash
# their fields, and hashing the headers dict would raise TypeError.
@dataclasses.dataclass(frozen=True, repr=False, eq=False)
class SiteCredentials:
    """One market's resolved credentials.

    Held together so the assets pass one object around instead of three
    values.

    Attributes:
        seller_id: The market's seller id, sent as a query parameter.
        headers: The two auth headers every call carries.
    """

    seller_id: str
    headers: dict[str, str]

    def __repr__(self) -> str:
        """A representation with the credentials withheld.

        The generated one would render the headers dict, putting the token and
        the subscription key into any log line, f-string or traceback that
        happens to touch this object. Dagster run logs are retained and widely
        readable, so this is redacted at the source rather than by convention.
        """
        return "SiteCredentials(seller_id=<redacted>, headers=<redacted>)"


def resolve_credentials(site: _constants.SiteConfig) -> SiteCredentials:
    """The market's credentials, or a raised error naming the variable.

    An unset variable reads as None through Dagster's EnvVar rather than
    raising, so each is checked here: without this the seller id would reach
    the request as the string "None" and the vendor would answer 400, which
    is a much longer way round to the same conclusion.
    """
    values: dict[str, str] = {}
    for env_var in (
        site.seller_id_env_var,
        site.x_token_env_var,
        site.subscription_key_env_var,
    ):
        value = dagster.EnvVar(env_var).get_value()
        if not value:
            raise RuntimeError(
                f"{env_var} environment variable must be set and non-empty "
                f"to pull Nubimetrics data for {site.site_id} "
                f"({site.country}). The vendor issues a separate seller id, "
                f"token and subscription key per market; all three are "
                f"needed. They are provided by the Nubimetrics User Admin "
                f"for the account."
            )
        values[env_var] = value

    return SiteCredentials(
        seller_id=values[site.seller_id_env_var],
        headers=_client.build_headers(
            x_token=values[site.x_token_env_var],
            subscription_key=values[site.subscription_key_env_var],
        ),
    )


def resolve_months(
    config: SalesListingsConfig, logger: Any
) -> tuple[str, ...]:
    """The months a run covers: the configured range, or the clock's.

    Validated here rather than trusted, because a range is typed by hand at
    launch. A month the vendor does not serve answers 500, which counts
    against the error-rate allowance the account is held to, so a range that
    cannot work is refused before it is spent.
    """
    if not config.start_month and not config.end_month:
        return _api.months_to_fetch()
    if not config.start_month or not config.end_month:
        raise RuntimeError(
            f"Both start_month and end_month are needed to pull a range, or "
            f"neither to take the months from the clock. Got "
            f"start_month={config.start_month!r}, "
            f"end_month={config.end_month!r}."
        )

    try:
        start = _api.month_start(config.start_month)
        end = _api.month_start(config.end_month)
    except ValueError as error:
        raise RuntimeError(
            f"start_month and end_month must be ISO dates, normally the "
            f"first of the month (2025-01-01). Got "
            f"start_month={config.start_month!r}, "
            f"end_month={config.end_month!r}: {error}"
        ) from error

    if start > end:
        raise RuntimeError(
            f"start_month {start} is after end_month {end}; the range is "
            f"inclusive of both ends and runs oldest to newest."
        )

    months = _month_range(start, end)
    if len(months) > _MAX_RANGE_MONTHS:
        raise RuntimeError(
            f"{start} to {end} is {len(months)} months, above the "
            f"{_MAX_RANGE_MONTHS} one run can pull. The largest market needs "
            f"about 350 API calls a month against the "
            f"{_constants.MAX_CALLS_PER_LISTINGS_RUN} a run is allowed, so a "
            f"longer range would run out of budget partway and leave the rest "
            f"of the months unloaded. Split it into several runs; each month "
            f"is MERGEd on its own key, so the blocks do not interfere."
        )
    logger.info(
        f"Pulling the configured range {start} to {end} "
        f"({len(months)} months) instead of the clock's months."
    )
    return months


def _month_range(start: str, end: str) -> tuple[str, ...]:
    """Every month from ``start`` to ``end``, inclusive, newest first.

    Newest first to match ``_api.months_to_fetch``, so both paths hand the
    fan-out its months in the same order.
    """
    months = []
    cursor = datetime.date.fromisoformat(start)
    last = datetime.date.fromisoformat(end)
    while cursor <= last:
        months.append(cursor.strftime(_constants.DATE_FORMAT))
        # A month's first day plus 31 days always lands inside the next month,
        # whatever its length, so no month is skipped.
        cursor = (cursor + datetime.timedelta(days=31)).replace(day=1)
    return tuple(reversed(months))


def check_month_counts(
    site: _constants.SiteConfig,
    tallies: list[_api.MonthTally],
    calls_made: int,
    logger: Any,
) -> None:
    """Raises when a month that should hold data produced none.

    Judged per month, because the months a run covers are not equivalent: the
    current month can legitimately be empty in its first days, since the
    vendor publishes the previous day's figures each afternoon. A month that
    has already closed returning nothing across every entitled category is not
    a credible result - the likelier cause is that the response envelope key is
    not one of the names ``_client.extract_page`` recognizes, and without this
    the chain would report success while the table stayed empty.

    A month outside the clock's window warns instead of raising. Those months
    only arrive from a hand-entered range, where an empty one is a plausible
    answer for an old month and the operator is watching the run; failing the
    whole market for it would discard the other five months the run loaded.
    The unattended daily path keeps the raise.
    """
    today = timestamp_utils.get_current_time_utc().date()
    open_month = _api.month_start(today.isoformat())
    within_grace = today.day <= _constants.OPEN_MONTH_GRACE_DAYS
    clock_months = _api.months_to_fetch(today)
    for tally in tallies:
        if tally.kept:
            continue
        # An empty open month is only credible while the vendor may not have
        # published yet. Past the grace period it is treated like a closed one,
        # so a changed envelope cannot go unnoticed for the rest of the month.
        if tally.report_month == open_month and within_grace:
            logger.warning(
                f"{site.site_id}: no listings for {tally.report_month} on day "
                f"{today.day}. The month is open and the vendor publishes the "
                f"previous day's figures, so this is expected within the first "
                f"{_constants.OPEN_MONTH_GRACE_DAYS} days. It will fail after "
                f"that; if it persists, check RECORD_LIST_KEYS in _client.py."
            )
            continue
        if tally.report_month not in clock_months:
            logger.warning(
                f"{site.site_id}: no listings at all for "
                f"{tally.report_month}, a month pulled from a configured "
                f"range. An old month can genuinely be empty, so the run "
                f"continues - but check a raw response before trusting the "
                f"zero, and compare it against the other markets."
            )
            continue
        raise RuntimeError(
            f"Nubimetrics returned no listings at all for {site.site_id} for "
            f"{tally.report_month} across every entitled category. The "
            f"vendor should be serving that month in full by now - it is "
            f"either closed, or open past its "
            f"{_constants.OPEN_MONTH_GRACE_DAYS}-day publication window - so "
            f"treat this as a parsing failure rather than an empty month: "
            f"inspect a raw response and check RECORD_LIST_KEYS in _client.py. "
            f"{calls_made} API call(s) were made."
        )


def build_assets_for_site(
    site: _constants.SiteConfig,
) -> list[dagster.AssetsDefinition]:
    """Every asset for one market: the entitlement chain then the listings."""
    return [
        *_build_categories_assets(site),
        *_build_sales_listings_assets(site),
    ]


def _build_categories_assets(
    site: _constants.SiteConfig,
) -> list[dagster.AssetsDefinition]:
    """The three-asset entitlement chain for one market."""
    prefix = f"{_constants.DOMAIN}_{site.asset_prefix}"

    @dagster.asset(
        name=f"{prefix}_categories",
        group_name=_constants.GROUP_NAME,
    )
    def categories(
        context: dagster.AssetExecutionContext,
    ) -> list[dict[str, Any]]:
        """The categories this market's token is entitled to reach.

        Cheap - one call - and it decides what the listings chain pulls, so
        the listings assets take their category list from here rather than
        from the configured constant. Drift against the configured list is
        reported as metadata and a warning.

        A snapshot of now, with no month attached: entitlements are a current
        fact, not a monthly one, which is why this asset is unpartitioned and
        the table is append-only keyed by _retrieved_at.
        """
        credentials = resolve_credentials(site)
        budget = _client.RunBudget(
            max_calls=_constants.MAX_CALLS_PER_CATEGORIES_RUN
        )
        request = _api.SiteRequest(
            site=site,
            seller_id=credentials.seller_id,
            headers=credentials.headers,
            budget=budget,
            logger=context.log,
        )
        live = _api.fetch_categories(request)
        drift = _api.check_category_drift(request, _api.category_ids(live))
        context.log.info(
            f"{site.site_id}: {drift.live_count} live categories against "
            f"{len(site.expected_category_ids)} configured, "
            f"{budget.calls_made} API call(s)."
        )
        context.add_output_metadata(
            {
                "site_id": site.site_id,
                "country": site.country,
                "category_count": drift.live_count,
                "expected_category_count": len(site.expected_category_ids),
                "entitlement_drift": drift.summary(),
                "api_calls_made": budget.calls_made,
            }
        )
        return _api.to_category_records(site, live)

    @dagster.asset(
        name=f"{prefix}_categories_file_s3",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.S3,
        ins={"records": dagster.AssetIn(key=f"{prefix}_categories")},
    )
    def categories_file_s3(
        context: dagster.AssetExecutionContext,
        records: list[dict[str, Any]],
        new_s3_resource: s3.S3Resource,
    ) -> str:
        """The entitlement snapshot written to S3 as a single JSON file."""
        return _upload.stage_json_array(
            context,
            records,
            _upload.Destination(
                s3_resource=new_s3_resource,
                s3_prefix=_upload.env_scoped_prefix(
                    _constants.S3_PREFIX_CATEGORIES
                ),
                file_name=_constants.CATEGORIES_FILE_NAME,
                scope=site.site_id,
            ),
        )

    @dagster.asset(
        name=f"{prefix}_categories_snowflake",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "staged_file": dagster.AssetIn(key=f"{prefix}_categories_file_s3")
        },
    )
    def categories_snowflake(
        context: dagster.AssetExecutionContext,
        staged_file: str,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """The snapshot appended to NUBIMETRICS.CATEGORIES.

        Append-only, so the table carries the history of what each market was
        entitled to over time.
        """
        with snowflake.get_connection() as conn:
            client = _snowflake.Client(context.log, conn)
            client.create_tables(context.run_id)
            # Per-market: the helper issues CREATE OR REPLACE STAGE, so a
            # shared name lets one market drop another's mid-COPY.
            stage = _constants.categories_stage(site.site_id)
            # The env-scoped prefix the upload used.
            client.create_stage_from_env_vars(
                _upload.env_scoped_prefix(_constants.S3_PREFIX_CATEGORIES),
                stage,
            )
            client.copy_categories_into_table(stage, staged_file)
        context.log.info(
            f"{site.site_id}: appended {staged_file} into "
            f"{_constants.CATEGORIES_TABLE} via stage {stage}."
        )
        return dagster.MaterializeResult(
            metadata={"staged_file": staged_file, "site_id": site.site_id}
        )

    return [categories, categories_file_s3, categories_snowflake]


def _build_sales_listings_assets(
    site: _constants.SiteConfig,
) -> list[dagster.AssetsDefinition]:
    """The two-asset listings chain for one market.

    Two rather than three: the fetch and the S3 write are one asset so the
    records can be streamed. Splitting them would mean returning the whole
    market-month through the IO manager, holding it in the producing step, the
    pickle, the consuming step and the serialized body at once - which the
    vendor's page and continuation caps permit to be far larger than a step
    can hold.
    """
    prefix = f"{_constants.DOMAIN}_{site.asset_prefix}"

    @dagster.asset(
        name=f"{prefix}_sales_listings_file_s3",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.S3,
        ins={"category_records": dagster.AssetIn(key=f"{prefix}_categories")},
    )
    def sales_listings_file_s3(
        context: dagster.AssetExecutionContext,
        config: SalesListingsConfig,
        category_records: list[dict[str, Any]],
        new_s3_resource: s3.S3Resource,
    ) -> str:
        """The configured months of listing sales for this market, staged to S3.

        Grain: one record per (category, month, listing). Daily figures are
        nested in each listing's period array rather than spread across
        records, because that is how the endpoint returns them.

        The months come from the clock unless a range is configured, not from
        a partition key - see SalesListingsConfig and _api.months_to_fetch. A
        month the vendor has since finalized is corrected by the next daily
        run, which re-pulls the previous month for the first LOOKBACK_DAYS of
        a month and MERGEs over what is there.
        """
        credentials = resolve_credentials(site)
        # Through category_ids, not a bare comprehension: it is what drops a
        # repeated id, and a repeat would be fetched twice - double the pages
        # and budget, two workers writing one MERGE key with independently
        # restarting ordinals, and the tiebreak choosing arbitrarily between
        # them. The drift check upstream already deduped; this path must too.
        live_ids = _api.category_ids(
            [
                {"categoryId": record[_constants.CATEGORY_ID_COLUMN]}
                for record in category_records
                if record.get(_constants.CATEGORY_ID_COLUMN)
            ]
        )
        if not live_ids:
            raise RuntimeError(
                f"The upstream {prefix}_categories asset produced no category "
                f"ids for {site.site_id}, so there is nothing to pull. "
                f"Materialize it first and check its entitlement_drift "
                f"metadata."
            )

        # The months this run covers: a configured range if one was given,
        # otherwise the clock's - the current month always, plus the previous
        # one for the first LOOKBACK_DAYS of a month so it gets one more pass
        # before the vendor freezes it. They all land in one file - every
        # record carries its own report_month, and the MERGE keys on it, so
        # one COPY and one MERGE replace each month's rows separately.
        report_months = resolve_months(config, context.log)
        budget = _client.RunBudget(
            max_calls=_constants.MAX_CALLS_PER_LISTINGS_RUN
        )
        tallies: list[_api.MonthTally] = []
        staged_file, record_count = _upload.stage_ndjson(
            context,
            _api.iter_sales_listings(
                _api.SiteRequest(
                    site=site,
                    seller_id=credentials.seller_id,
                    headers=credentials.headers,
                    budget=budget,
                    logger=context.log,
                ),
                live_ids,
                report_months,
                tallies_out=tallies,
            ),
            _upload.Destination(
                s3_resource=new_s3_resource,
                s3_prefix=_upload.env_scoped_prefix(
                    _constants.S3_PREFIX_SALES_LISTINGS
                ),
                file_name=_constants.SALES_LISTINGS_FILE_NAME,
                scope=site.site_id,
            ),
        )
        # Logged as well as attached. add_output_metadata is only flushed when
        # the output is actually yielded, so a raise from check_month_counts
        # below would discard it - and that is precisely the run whose call
        # counts an operator needs. The log line survives a step failure.
        context.log.info(
            f"{site.site_id}: {record_count} records over "
            f"{len(live_ids)} categories and months "
            f"{', '.join(report_months)}, {budget.calls_made} API calls "
            f"({budget.requests_made} requests settled, "
            f"{budget.error_responses} errors), "
            f"{budget.remaining} calls left in this run's budget"
        )
        context.add_output_metadata(
            {
                "site_id": site.site_id,
                "country": site.country,
                "record_count": record_count,
                "categories_pulled": len(live_ids),
                "months_pulled": ", ".join(report_months),
                "rows_per_month": ", ".join(
                    f"{tally.report_month}={tally.kept}" for tally in tallies
                ),
                "staged_file": staged_file,
                "api_calls_made": budget.calls_made,
                "api_requests_settled": budget.requests_made,
                "api_calls_remaining_in_run": budget.remaining,
                "error_responses": budget.error_responses,
            }
        )
        check_month_counts(
            site=site,
            tallies=tallies,
            calls_made=budget.calls_made,
            logger=context.log,
        )
        return staged_file

    @dagster.asset(
        name=f"{prefix}_sales_listings_snowflake",
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
        ins={
            "staged_file": dagster.AssetIn(
                key=f"{prefix}_sales_listings_file_s3"
            )
        },
    )
    def sales_listings_snowflake(
        context: dagster.AssetExecutionContext,
        staged_file: str,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.MaterializeResult:
        """The month's listings merged into NUBIMETRICS.SALES_LISTINGS.

        Grain and MERGE key: (site_id, category_id, report_month,
        listing_id). Re-running a month replaces that month's rows for this
        market rather than adding duplicates.

        The months merged are whatever the staged file holds; this asset does
        not name them. Re-deriving them from the clock would disagree with the
        upstream on any run that crossed a day boundary - the upstream reports
        months_pulled and rows_per_month, which is the honest record.
        """
        with snowflake.get_connection() as conn:
            client = _snowflake.Client(context.log, conn)
            client.create_tables(context.run_id)
            # Per-market, for the CREATE OR REPLACE STAGE reason above.
            stage = _constants.sales_listings_stage(site.site_id)
            # Same env-scoped prefix the upload used.
            client.create_stage_from_env_vars(
                _upload.env_scoped_prefix(_constants.S3_PREFIX_SALES_LISTINGS),
                stage,
            )
            client.merge_sales_listings_into_table(
                stage, staged_file, site.site_id
            )
        context.log.info(
            f"{site.site_id}: merged {staged_file} into "
            f"{_constants.SALES_LISTINGS_TABLE} via stage {stage}."
        )
        return dagster.MaterializeResult(
            metadata={
                "staged_file": staged_file,
                "site_id": site.site_id,
            }
        )

    return [sales_listings_file_s3, sales_listings_snowflake]


# Bound at module level so utils.AssetLoader can discover them: it delegates to
# dagster.load_assets_from_modules, which inspects a module's attributes. Built
# from _constants.SITES by the factory above rather than listed by hand, so a
# market or an asset added there cannot be omitted here.
#
# Last in the file because evaluating it needs every builder above to be defined.
ASSETS = [
    asset for site in _constants.SITES for asset in build_assets_for_site(site)
]
