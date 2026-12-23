"""Module containing the sensor for the New Horizons Reverse ETL process."""

import json
import os

import boto3

from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor

from ..constants import BASE_PATH, NEW_HORIZONS_PREFIX_MAP
from ..jobs import new_horizons_reverse_etl_job


@sensor(job=new_horizons_reverse_etl_job)
def new_horizons_reverse_etl_sensor(context: SensorEvaluationContext):
    """Sensor that monitors S3 for new or updated files and triggers the ETL job accordingly."""

    bucket_name = os.getenv("AWS_S3_BUCKET_NAME")
    bucket = boto3.resource("s3").Bucket(bucket_name)

    source_destination_map = {}
    for file_source, file_destination in NEW_HORIZONS_PREFIX_MAP.items():
        source_destination_map[file_destination] = [
            item
            for item in bucket.objects.filter(
                Prefix=os.path.join(BASE_PATH, file_source)
            )
            if "di_so" not in item.key
            and "ship_to" not in item.key
            and not item.key.endswith("/")
        ]

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []

    for sftp_destination, items in source_destination_map.items():
        for item in items:
            key = item.key
            last_modified = item.last_modified.timestamp()
            current_state[key] = last_modified

            if (
                key not in previous_state
                or previous_state[key] != last_modified
            ):
                runs_to_request.append(
                    RunRequest(
                        run_key=f"new_horizons_reverse_etl_{key}_{last_modified}",
                        run_config={
                            "ops": {
                                "new_horizons_reverse_etl": {
                                    "config": {
                                        "bucket": bucket_name,
                                        "key": key,
                                        "filename": key.split("/")[-1],
                                        "sftp_destination": sftp_destination,
                                    }
                                }
                            }
                        },
                    )
                )

    return SensorResult(
        run_requests=runs_to_request, cursor=json.dumps(current_state)
    )
