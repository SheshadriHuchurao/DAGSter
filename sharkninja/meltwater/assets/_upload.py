"""Shared S3 upload helper for the Meltwater asset chains.

The common module's upload helpers are shaped around ``division.FileDef``
datasets and do not fit an in-memory JSON payload.
"""

import json
from typing import Any

from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import timestamp_utils


def upload_records(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    new_s3_resource: s3.S3Resource,
    s3_prefix: str,
    file_name: str,
) -> str:
    """Uploads records as one JSON array and returns the stage-relative path.

    The array is flattened back to one row per record by STRIP_OUTER_ARRAY on
    the file format. The run-timestamped prefix keeps every run's file
    distinct, which is what the no-FORCE append relies on.
    """
    s3_client = new_s3_resource.get_client()
    bucket = common_constants.NEW_AWS_BUCKET
    # Hyphenated, not ZULU_FORMAT: colons are awkward in S3 keys.
    run_stamp = timestamp_utils.get_current_time_utc().strftime(
        "%Y-%m-%dT%H-%M-%SZ"
    )
    relative_path = f"{run_stamp}-{context.run_id}/{file_name}"
    key = f"{s3_prefix}/{relative_path}"

    s3_client.put_object(Bucket=bucket, Key=key, Body=json.dumps(records))
    context.log.info(f"Uploaded {len(records)} records to s3://{bucket}/{key}")
    context.add_output_metadata({"record_count": len(records), "s3_key": key})
    return relative_path
