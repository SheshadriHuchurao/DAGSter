"""Dagster definitions for the Quilt.AI S3 ingestion pipeline."""

import hashlib

from dagster_aws import s3

import dagster
from sharkninja.common import constants, env_id, utils
from sharkninja.quilt import _constants
from sharkninja.quilt.assets import deliveries

quilt_assets = utils.AssetLoader(_constants.DOMAIN).load(deliveries)
quilt_ingest_job = utils.define_asset_job(
    _constants.DOMAIN, "ingest", quilt_assets
)


# The sensor moves the cursor when it requests a run. Start a failed run again
# from the UI.
@dagster.sensor(
    name=f"{_constants.DOMAIN}_delivery_sensor",
    job=quilt_ingest_job,
    minimum_interval_seconds=constants.FIFTEEN_MINUTES,
    default_status=env_id.default_sensor_status,
)
def quilt_delivery_sensor(
    context: dagster.SensorEvaluationContext,
    new_s3_resource: s3.S3Resource,
) -> dagster.SensorResult | dagster.SkipReason:
    """A Quilt load each time the delivery files under the S3 prefix
    change."""
    # The cursor does not move, so the next tick still sees the change.
    skip = utils.skip_reason_if_job_running(context, quilt_ingest_job.name)
    if skip:
        return skip

    files = _delivery_files(new_s3_resource)
    if not files:
        return dagster.SkipReason(
            f"No Quilt delivery files under "
            f"s3://{_constants.BUCKET}/{_constants.S3_PREFIX}/"
        )

    fingerprint = _fingerprint(files)
    if fingerprint == context.cursor:
        return dagster.SkipReason(
            "Quilt delivery files are unchanged since the last requested load."
        )
    return dagster.SensorResult(
        run_requests=[dagster.RunRequest(run_key=fingerprint)],
        cursor=fingerprint,
    )


defs = dagster.Definitions(
    assets=quilt_assets,
    jobs=[quilt_ingest_job],
    sensors=[quilt_delivery_sensor],
)


def _delivery_files(
    new_s3_resource: s3.S3Resource,
) -> list[tuple[str, str, str]]:
    """The key, ETag and upload time of each delivery file under the Quilt
    prefix, by key."""
    paginator = new_s3_resource.get_client().get_paginator("list_objects_v2")
    pages = paginator.paginate(
        Bucket=_constants.BUCKET, Prefix=f"{_constants.S3_PREFIX}/"
    )
    # The suffix check also drops folder markers.
    return sorted(
        (obj["Key"], obj.get("ETag") or "", obj["LastModified"].isoformat())
        for page in pages
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(_constants.DELIVERY_FILE_SUFFIX)
    )


def _fingerprint(files: list[tuple[str, str, str]]) -> str:
    """A digest of the delivery file listing that changes on each upload."""
    # The upload time keeps a file changed back to earlier contents from
    # reusing a previous run key.
    listing = "".join(
        f"{key}\t{etag}\t{modified}\n" for key, etag, modified in files
    )
    return hashlib.sha256(listing.encode()).hexdigest()
