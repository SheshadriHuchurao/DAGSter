"""Quarantined attachments in S3 and the content check of renamed ones.

vendor_email.md says how to load one by hand."""

import pathlib
import tempfile
from collections.abc import Mapping
from typing import Final

import dagster_snowflake
from dagster_aws import s3
from snowflake.connector import errors as snowflake_errors

import dagster
from sharkninja.common import constants
from sharkninja.vendor_email import (
    _constants,
    _graph,
    _manifest,
    _matching,
    _resolving,
    _storage,
    catalog,
)
from sharkninja.vendor_email.assets import _factory

ASSET_NAME: Final = _constants.QUARANTINE_ASSET_NAME


@dagster.asset(
    name=ASSET_NAME,
    compute_kind=constants.S3,
    pool=_constants.GRAPH_POOL,
    retry_policy=_constants.FETCH_RETRY_POLICY,
    description=(
        "Each attachment that no feed or several feeds claim, or that a "
        "spoofed sender sent, untouched in S3. The manifest has the reason."
    ),
)
def vendor_email_quarantine_raw_in_s3(
    context: dagster.AssetExecutionContext,
    vendor_email_reader: _graph.MailReader,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """Each quarantined attachment, untouched, under the quarantine prefix."""
    tags = context.run.tags
    delivery = _storage.delivery_from_tags(_constants.QUARANTINE_FEED_ID, tags)
    reason = tags.get(_constants.REASON_TAG) or "no reason recorded"
    candidates = _candidates(tags)
    try:
        landed = _factory.land(
            vendor_email_reader,
            new_s3_resource,
            _storage.QUARANTINE_DATA_SET,
            delivery,
            context.log,
        )
    except Exception as error:
        # The last retry records too, so the delivery keeps a manifest row.
        if (
            not getattr(error, "allow_retries", True)
            or context.retry_number
            >= _constants.FETCH_RETRY_POLICY.max_retries
        ):
            detail = getattr(error, "description", None) or str(error)
            try:
                _manifest.record_alone(
                    snowflake,
                    new_s3_resource,
                    context.log,
                    _manifest.Entry(
                        delivery,
                        _manifest.Status.QUARANTINED,
                        context.run_id,
                        reason=f"{reason}. Not fetched: {detail}",
                        candidates=candidates,
                    ),
                )
            except snowflake_errors.Error:
                context.log.exception("Could not record the quarantine")
        raise
    uri = _storage.s3_uri(
        _storage.raw_object(_storage.QUARANTINE_DATA_SET, landed)
    )
    _manifest.record_alone(
        snowflake,
        new_s3_resource,
        context.log,
        _manifest.Entry(
            landed,
            _manifest.Status.QUARANTINED,
            context.run_id,
            reason=reason,
            raw_s3_uri=uri,
            candidates=candidates,
        ),
    )
    context.log.error(
        "Quarantined %r from %s to %s: %s. Fix the feed record, then launch "
        "the feed's job for %s with this run's vendor_email/* tags.",
        landed.file_name,
        landed.sender,
        landed.alias,
        reason,
        landed.received_date,
    )
    return dagster.MaterializeResult(
        metadata={
            "reason": reason,
            "candidates": list(candidates),
            "s3_uri": uri,
            "sender": landed.sender,
            "alias": landed.alias,
            "attachment_name": landed.file_name,
        }
    )


@dagster.asset(
    name=_constants.CONTENT_CHECK_ASSET_NAME,
    deps=[ASSET_NAME],
    compute_kind=constants.SNOWFLAKE,
    retry_policy=_constants.FETCH_RETRY_POLICY,
    description=(
        "The one feed that a renamed quarantined file's content fits, or "
        "none. The mailbox sensor requests that feed's run."
    ),
)
def vendor_email_quarantine_content_check(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """The feed that a quarantined file's content fits, or none.
    An S3 or Snowflake fault fails the step, so a retry checks it again."""
    tags = context.run.tags
    candidates = _candidates(tags)
    if tags.get(_constants.RESOLVABLE_TAG) != "true" or not candidates:
        return dagster.MaterializeResult(
            metadata={
                _constants.RESOLVED_FEED_KEY: "",
                "reason": "not the vendor's own renamed file",
            }
        )
    held = _storage.delivery_from_tags(_constants.QUARANTINE_FEED_ID, tags)
    # The catalog's feeds carry their maps, as the feed's own run does.
    feeds = {feed.feed_id: feed for feed in catalog.FEEDS}
    with tempfile.TemporaryDirectory() as scratch:
        path = _storage.download(
            new_s3_resource,
            _storage.raw_object(_storage.QUARANTINE_DATA_SET, held),
            pathlib.Path(scratch) / "attachment",
        )
        resolution = _resolving.resolve(
            path,
            held.file_name,
            # Tags from before a `sender_globs` rule must not get past it.
            [
                feeds[name]
                for name in candidates
                if name in feeds
                and not _matching.sender_refused(
                    feeds[name], held.file_name, held.sender
                )
            ],
            list(feeds.values()),
            _resolving.identity_values(
                snowflake, new_s3_resource, context.log
            ),
        )
    feed_id = resolution.feed.feed_id if resolution.feed is not None else ""
    if feed_id:
        context.log.warning(
            "%r from %s fits %s: %s. The mailbox sensor requests its run. "
            "Widen the feed's pattern so the next file matches by name.",
            held.file_name,
            held.sender,
            feed_id,
            resolution.reason,
        )
    else:
        # A hold is the safe, expected outcome, not a fault.
        context.log.warning(
            "%r from %s stays quarantined: %s.",
            held.file_name,
            held.sender,
            resolution.reason,
        )
    return dagster.MaterializeResult(
        metadata={
            _constants.RESOLVED_FEED_KEY: feed_id,
            "reason": resolution.reason,
        }
    )


def _candidates(tags: Mapping[str, str]) -> tuple[str, ...]:
    """The candidate feeds that a quarantine run's tags name."""
    return tuple(
        name
        for name in (tags.get(_constants.CANDIDATES_TAG) or "").split(",")
        if name
    )
