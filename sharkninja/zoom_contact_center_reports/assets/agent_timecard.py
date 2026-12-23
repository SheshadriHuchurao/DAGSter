"""Agent timecard assets for Zoom Contact Center historical ingestion."""

import csv
import io
import json
from typing import TypedDict

from dagster_aws import s3

import dagster as dg
from sharkninja.common import constants as common_constants
from sharkninja.zoom_contact_center_reports.assets.common import (
    _PARTITIONS,
    BUCKET,
    _build_columns,
    _build_columns_dict,
    _historic_prefix,
    _load_partition_to_snowflake,
)
from sharkninja.zoom_contact_center_reports.constants import (
    HISTORICAL_AGENT_TIMECARD_FIELD_NAMES,
    MAX_PAGE_SIZE,
    ZOOM_HISTORIC_AGENT_TIMECARD_TABLE,
)


@dg.asset(
    group_name="zoom_contact_center",
    required_resource_keys={"zoom_contact_center_resource", "new_s3_resource"},
    partitions_def=_PARTITIONS,
    compute_kind=common_constants.S3,
)
# pylint: disable=too-many-locals,too-many-nested-blocks,too-many-statements
def zoom_historic_agent_timecard_to_s3_csv(
    context: dg.AssetExecutionContext,
) -> None:
    """Write each agent timecard page as a CSV to S3 for the given partition."""
    zcc = context.resources.zoom_contact_center_resource
    s3_res: s3.S3Resource = context.resources.new_s3_resource
    s3_client = (
        s3_res.get_client()
        if hasattr(s3_res, "get_client")
        else getattr(getattr(s3_res, "meta", None), "client", s3_res)
    )

    list_key = "agent_timecard"
    payload_key = "users"
    field_names = _build_columns(HISTORICAL_AGENT_TIMECARD_FIELD_NAMES)
    prefix = _historic_prefix(list_key)

    start_iso = f"{context.partition_key}T00:00:00Z"
    end_iso = f"{context.partition_key}T23:59:59Z"

    page_generator = zcc.iter_historical_agent_timecard_pages(
        start_date=start_iso,
        end_date=end_iso,
        page_size=MAX_PAGE_SIZE,
    )

    total_rows = 0
    page_count = 0
    for idx, payload in enumerate(page_generator, start=1):
        page_count += 1
        rows = payload.get(payload_key, [])
        if not isinstance(rows, list):
            rows = []

        source_file_name = (
            f"historic_agent_timecard_{context.partition_key}_page_{idx}.csv"
        )

        buf = io.StringIO()
        writer = csv.DictWriter(
            buf, fieldnames=field_names, extrasaction="ignore"
        )
        writer.writeheader()
        for row in rows:
            if isinstance(row, dict):
                normalized = row.copy()
                normalized["users"] = json.dumps(row, default=str)
                normalized["source_file_name"] = source_file_name
                for key, value in normalized.items():
                    if isinstance(value, (dict, list)):
                        normalized[key] = json.dumps(value)
                writer.writerow(normalized)
                total_rows += 1

        key = f"{prefix}/{source_file_name}"
        body = buf.getvalue().encode("utf-8")

        s3_client.put_object(
            Bucket=BUCKET, Key=key, Body=body, ContentType="text/csv"
        )
        context.log.info(f"Wrote {len(rows)} rows to s3://{BUCKET}/{key}")

    context.log.info("Finished writing historic agent timecard CSVs")
    context.add_output_metadata(
        {
            "pages": page_count,
            "total_rows": total_rows,
            "bucket": BUCKET,
            "prefix": prefix,
        }
    )


@dg.asset(
    group_name="zoom_contact_center",
    required_resource_keys={"snowflake"},
    partitions_def=_PARTITIONS,
    compute_kind=common_constants.SNOWFLAKE,
    deps=[zoom_historic_agent_timecard_to_s3_csv],
)
# pylint: disable=too-many-locals
def zoom_load_historic_agent_timecard_to_snowflake(
    context: dg.AssetExecutionContext,
) -> None:
    """Load agent timecard CSVs from S3 into a Snowflake table."""
    sf = context.resources.snowflake

    table = ZOOM_HISTORIC_AGENT_TIMECARD_TABLE
    prefix = _historic_prefix("agent_timecard")
    columns = _build_columns(HISTORICAL_AGENT_TIMECARD_FIELD_NAMES)

    columns_dict = _build_columns_dict(
        columns,
        HISTORICAL_AGENT_TIMECARD_FIELD_NAMES,
        "TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()",
    )

    partition_pattern = (
        f".*historic_agent_timecard_{context.partition_key}_page_.*\\.csv"
    )
    context.log.info("Loading historic agent timecard files into Snowflake")

    class _LoadArgs(TypedDict):
        table: str
        prefix: str
        columns: list[str]
        columns_dict: dict[str, str]
        partition_pattern: str
        redact_stage_sql: bool

    load_args: _LoadArgs = {
        "table": table,
        "prefix": prefix,
        "columns": columns,
        "columns_dict": columns_dict,
        "partition_pattern": partition_pattern,
        "redact_stage_sql": True,
    }
    _load_partition_to_snowflake(context, sf, **load_args)
