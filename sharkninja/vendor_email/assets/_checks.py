"""Non-blocking checks: feed freshness, and quarantined deliveries. A
sensor that reads no mailbox evaluates freshness."""

import datetime
from collections.abc import Sequence

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.vendor_email import (
    _constants,
    _feeds,
    _manifest,
    _snowflake,
)
from sharkninja.vendor_email.assets import _factory, quarantine


def build_freshness_checks(
    feed: _feeds.Feed,
) -> Sequence[dagster.AssetChecksDefinition]:
    """An error once no delivery has loaded rows for longer than the feed's
    longest normal gap. A late run of old mail does not change it."""
    if feed.max_hours_stale is None:
        # A stopped vendor's table never updates, so a check would only fail.
        return ()
    return dagster.build_last_update_freshness_checks(
        assets=[dagster.AssetKey(_factory.asset_names(feed).table)],
        lower_bound_delta=datetime.timedelta(hours=feed.max_hours_stale),
        severity=dagster.AssetCheckSeverity.ERROR,
    )


@dagster.asset_check(
    asset=dagster.AssetKey(quarantine.ASSET_NAME),
    name="nothing_quarantined",
    blocking=False,
    description=(
        "Fails while a delivery received in the last "
        f"{_constants.QUARANTINE_LOOKBACK_DAYS} days is QUARANTINED. "
        "Run it again after a fix."
    ),
)
def nothing_quarantined(
    context: dagster.AssetCheckExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.AssetCheckResult:
    """Whether anything is still quarantined."""
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(
            context.log, new_s3_resource, _manifest.DATA_SET, connection
        )
        _manifest.ensure(client)
        count = _manifest.quarantined_count(
            client, _constants.QUARANTINE_LOOKBACK_DAYS
        )
    return quarantine_result(count)


def quarantine_result(count: int) -> dagster.AssetCheckResult:
    """The check result for a count of held deliveries."""
    return dagster.AssetCheckResult(
        passed=count == 0,
        severity=dagster.AssetCheckSeverity.ERROR,
        description=(
            f"{count} {'delivery is' if count == 1 else 'deliveries are'} "
            "quarantined. The quarantine runs give each reason. "
            "vendor_email.md says how to dismiss one."
            if count
            else "Nothing is quarantined."
        ),
        metadata={
            "quarantined": count,
            "lookback_days": _constants.QUARANTINE_LOOKBACK_DAYS,
        },
    )
