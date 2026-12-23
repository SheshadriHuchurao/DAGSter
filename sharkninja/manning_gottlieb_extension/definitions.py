"""In this module is an object containing Manning Gottlieb Dagster definitions."""

import fnmatch
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union, cast

from dagster_aws.s3 import S3Resource
from dagster_aws.s3.sensor import get_objects
from dagster_dlt import DagsterDltResource

import dagster as dg
from sharkninja.common import env_id
from sharkninja.common.constants import SFTP_S3_BUCKET
from sharkninja.manning_gottlieb_extension import _constants
from sharkninja.manning_gottlieb_extension.assets.main import (
    manning_gottlieb_extension_assets,
)


def get_yesterday_str() -> str:
    """Return yesterday's date as YYYYMMDD, evaluated at call time."""
    return (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")


# --- JOB DEFINITION ---
# pylint: disable=assignment-from-no-return
manning_gottlieb_extension_job = dg.define_asset_job(
    name="manning_gottlieb_extension_job",
    selection=dg.AssetSelection.groups("manning_gottlieb_extension"),
)


# --- SENSOR DEFINITION ---
@dg.sensor(
    name="manning_gottlieb_extension_sensor",
    job=manning_gottlieb_extension_job,
    default_status=env_id.default_sensor_status,
    minimum_interval_seconds=4 * 60 * 60,
)
def manning_gottlieb_extension_sensor(
    context: dg.SensorEvaluationContext, new_s3_resource: S3Resource
) -> Union[dg.SensorResult, dg.SkipReason]:
    """Sensor to monitor S3 for new Manning Gottlieb Excel files."""
    s3_client = new_s3_resource.get_client()

    manning_gottlieb_config: List[Dict[str, Any]] = [
        config
        for config in _constants.VENDOR_CONFIGS
        if config["vendor"] == "manning_gottlieb"
    ]

    if not manning_gottlieb_config:
        return dg.SkipReason("Vendor config for manning_gottlieb not found.")

    mg_prefix: str = str(manning_gottlieb_config[0]["prefix"])
    file_pattern: str = str(manning_gottlieb_config[0]["file_glob"])

    yesterday_str = get_yesterday_str()

    # Note: Hardcoded `20251001` date segment preserved from original file_glob logic
    yesterday_pattern = (
        f"Data Share Extension MG x SN-*-20251001-{yesterday_str}.xlsx"
    )

    new_s3_keys = get_objects(
        bucket=SFTP_S3_BUCKET,
        client=s3_client,
        prefix=mg_prefix,
    )

    if not new_s3_keys:
        return dg.SkipReason(f"No objects found under prefix: {mg_prefix}/")

    matching_files: List[Dict[str, Any]] = cast(
        List[Dict[str, Any]],
        [
            obj
            for obj in new_s3_keys
            if fnmatch.fnmatch(
                cast(str, obj.get("Key", "")).rsplit("/", maxsplit=1)[-1],
                file_pattern,
            )
        ],
    )

    if not matching_files:
        return dg.SkipReason(
            f"No files matching pattern {file_pattern} found."
        )

    matching_files.sort(key=lambda x: str(x.get("Key", "")))

    target_file: Optional[Dict[str, Any]] = None

    for obj in matching_files:
        if fnmatch.fnmatch(
            str(obj.get("Key", "")).rsplit("/", maxsplit=1)[-1],
            yesterday_pattern,
        ):
            target_file = obj
            context.log.info(
                f"Found explicit yesterday file match: {target_file['Key']}"
            )
            break

    if not target_file:
        target_file = matching_files[-1]
        context.log.info(
            f"Yesterday file not found. Falling back to latest file: {target_file['Key']}"
        )

    last_processed_key: str = str(target_file["Key"])

    if context.cursor == last_processed_key:
        return dg.SkipReason(
            f"File {last_processed_key} was already identified and processed."
        )

    return dg.SensorResult(
        run_requests=[
            dg.RunRequest(
                run_key=f"mg_s3_event_{last_processed_key}",
                tags={
                    "vendor": "manning_gottlieb",
                    "s3_key": last_processed_key,
                },
            )
        ],
        cursor=last_processed_key,
    )


# --- FINAL DEFINITIONS ---
dlt_res = DagsterDltResource()

defs = dg.Definitions(
    assets=[manning_gottlieb_extension_assets],
    jobs=[manning_gottlieb_extension_job],
    sensors=[manning_gottlieb_extension_sensor],
    resources={
        "dlt_resource_east_2": dlt_res,
        "sftp_2_dlt_resource": dlt_res,
    },
)
