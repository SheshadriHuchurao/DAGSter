"""Dagster assets for OpenAI Ads ad-level daily insights.

A factory builds the same asset for each ad account.
"""

import datetime
import gzip
import io
import json
import logging
import types
import zoneinfo
from typing import Any, NamedTuple, Optional, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, timestamp_utils, utils

from .. import _api, _constants, _snowflake


class FetchedInsights(NamedTuple):
    """One read of an account's insights: account, window, rows, start time."""

    ad_account: dict[str, Any]
    since: datetime.date
    until: datetime.date
    records: list[dict[str, Any]]
    retrieved_at: datetime.datetime


class StagedFile(NamedTuple):
    """One run's insights file in S3, as a path relative to the stage."""

    path: str
    record_count: int
    retrieved_at: datetime.datetime


def build_account_asset(
    account: _constants.AdAccount,
) -> dagster.AssetsDefinition:
    """Builds the asset that loads one ad account's insights into Snowflake."""

    @dagster.asset(
        name=account.asset_name,
        group_name=_constants.GROUP_NAME,
        compute_kind=common_constants.SNOWFLAKE,
    )
    def ad_insights(
        context: dagster.AssetExecutionContext,
        snowflake: dagster_snowflake.SnowflakeResource,
        new_s3_resource: s3.S3Resource,
    ) -> dagster.MaterializeResult:
        """Ad-level daily delivery, cost and conversion metrics for one account.

        One row per ad per day, in the timezone and currency of the account.
        """
        # One asset, not a chain: the IO manager shares an unpartitioned
        # output key across runs, so a chain could mix overlapping runs.
        fetched = fetch_insights(account, snowflake, context.log)
        staged = stage_in_s3(
            account, fetched, context.run.run_id, new_s3_resource, context.log
        )
        inserted, updated = merge_into_snowflake(
            account, staged, snowflake, context.log
        )
        return dagster.MaterializeResult(
            metadata={
                "ad_account_id": fetched.ad_account["id"],
                "ad_account_name": fetched.ad_account.get("name"),
                "currency_code": fetched.ad_account.get("currency_code"),
                "window_start": fetched.since.isoformat(),
                "window_end": fetched.until.isoformat(),
                "retrieved_at": fetched.retrieved_at.isoformat(),
                "record_count": staged.record_count,
                "rows_inserted": inserted,
                "rows_updated": updated,
                "rows_kept_newer": staged.record_count - inserted - updated,
            }
        )

    return ad_insights


def fetch_insights(
    account: _constants.AdAccount,
    snowflake: dagster_snowflake.SnowflakeResource,
    logger: logging.Logger,
) -> FetchedInsights:
    """Reads the account's report window from the Ads API.

    The key checks run before the first insights request.
    """
    api_key = dagster.EnvVar(account.api_key_env_var).get_value()
    if not api_key:
        raise ValueError(f"{account.api_key_env_var} is not set")

    with _api.build_session(api_key) as session:
        ad_account = _api.fetch_ad_account(session)
        # Models that convert spend need a fixed currency. A mismatch can
        # also show a key filed under the wrong market.
        if ad_account.get("currency_code") != account.currency_code:
            raise ValueError(
                f"{account.api_key_env_var} is scoped to ad account "
                f"{ad_account.get('id')}, which bills in "
                f"{ad_account.get('currency_code')}; the {account.code} "
                f"account bills in {account.currency_code}"
            )
        with snowflake.get_connection() as connection:
            client = _snowflake.Client(logger, connection)
            client.create_tables(account.table)
            # Markets can share a currency, so the account of the rows that a
            # table already holds is what catches a wrong-market key.
            other_accounts = [
                account_id
                for account_id in client.loaded_ad_account_ids(account.table)
                if account_id != ad_account["id"]
            ]
            if other_accounts:
                raise ValueError(
                    f"{account.api_key_env_var} is scoped to ad account "
                    f"{ad_account['id']}, but {account.table} holds rows of "
                    f"ad account {', '.join(other_accounts)}"
                )
            latest_loaded = client.latest_report_date(
                account.table, ad_account["id"]
            )
        since, until = report_window(
            latest_loaded, last_complete_day(ad_account["timezone"])
        )
        logger.info(
            "Fetching %s insights for %s to %s", account.code, since, until
        )
        # The start, not the end: every page reflects the API at or after it,
        # so of two overlapping reads the later-started one wins.
        retrieved_at = timestamp_utils.get_current_time_utc()
        records = _api.fetch_ad_insights(session, since, until, logger)

    return FetchedInsights(
        ad_account=ad_account,
        since=since,
        until=until,
        records=records,
        retrieved_at=retrieved_at,
    )


def stage_in_s3(
    account: _constants.AdAccount,
    fetched: FetchedInsights,
    run_id: str,
    new_s3_resource: s3.S3Resource,
    logger: logging.Logger,
) -> StagedFile:
    """Writes a read to S3 as one gzipped JSON array under a run-scoped path.

    A run cannot load the file of a different run.
    """
    bucket = common_constants.NEW_AWS_BUCKET
    run_stamp = timestamp_utils.get_current_time_utc().strftime(
        _constants.S3_RUN_STAMP_FORMAT
    )
    path = f"{run_stamp}-{run_id}/{_constants.AD_INSIGHTS_FILE_NAME}"
    key = f"{account.s3_prefix}/{path}"
    utils.upload_to_s3(
        new_s3_resource,
        cast(division.FileDef, types.SimpleNamespace(path=key)),
        io.BytesIO(gzip.compress(json.dumps(fetched.records).encode("utf-8"))),
        bucket=bucket,
    )
    logger.info(
        "Uploaded %d insight rows to s3://%s/%s",
        len(fetched.records),
        bucket,
        key,
    )
    return StagedFile(
        path=path,
        record_count=len(fetched.records),
        retrieved_at=fetched.retrieved_at,
    )


def merge_into_snowflake(
    account: _constants.AdAccount,
    staged: StagedFile,
    snowflake: dagster_snowflake.SnowflakeResource,
    logger: logging.Logger,
) -> tuple[int, int]:
    """MERGEs a staged file into the account's insights table.

    Returns (inserted, updated). Fails before the MERGE on a row-count
    mismatch.
    """
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(logger, connection)
        client.create_stage_from_env_vars(account.s3_prefix, account.stage)
        readable = client.count_staged_rows(account.stage, staged.path)
        # Without this check, a missing or mis-addressed file merges zero rows.
        if readable != staged.record_count:
            raise RuntimeError(
                f"Snowflake reads {readable} rows from {staged.path}, "
                f"but {staged.record_count} were staged"
            )
        return client.merge_ad_insights(
            account.table, account.stage, staged.path, staged.retrieved_at
        )


def report_window(
    latest_loaded: Optional[datetime.date], yesterday: datetime.date
) -> tuple[datetime.date, datetime.date]:
    """The inclusive range of report dates a run fetches.

    An empty table gets the full history that the API serves.
    """
    oldest = max(
        yesterday - datetime.timedelta(days=_constants.MAX_HISTORY_DAYS - 1),
        _constants.SALES_FIELDS_START_DATE,
    )
    if latest_loaded is None:
        return oldest, yesterday
    # Conversions settle for RESTATEMENT_DAYS. Anchoring on the first missing
    # day re-reads the days still settling when an outage began.
    first_unsettled = min(
        latest_loaded + datetime.timedelta(days=1), yesterday
    ) - datetime.timedelta(days=_constants.RESTATEMENT_DAYS - 1)
    return max(first_unsettled, oldest), yesterday


def last_complete_day(timezone_name: str) -> datetime.date:
    """Yesterday in the given IANA timezone, the newest day that is complete."""
    now = timestamp_utils.get_current_time_utc().astimezone(
        zoneinfo.ZoneInfo(timezone_name)
    )
    return now.date() - datetime.timedelta(days=1)


# Module-level so utils.AssetLoader can discover the factory-built assets.
all_assets: list[dagster.AssetsDefinition] = [
    build_account_asset(account) for account in _constants.AD_ACCOUNTS
]
