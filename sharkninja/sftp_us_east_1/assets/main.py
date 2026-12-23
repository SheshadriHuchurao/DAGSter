"""This is the main asset module for data loaded from the S3 bucket sftp-us-east-1-007705616933

This is the first implementation of dlt in Dagster and does
not take advantage of Components functionality.

Incrementality is handled by dlt, not by Dagster partitions.
"""

from typing import Iterator

import dlt
import pandas as pd
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItem
from dlt.sources.credentials import AwsCredentials
from dlt.sources.filesystem import filesystem

from dagster import AssetExecutionContext, EnvVar
from sharkninja.common import constants
from sharkninja.common.utils import rename_env_vars
from sharkninja.sftp_us_east_1 import _constants


@dlt.source
def sftp_us_east_1_source():
    """dlt Source for data loaded from the S3 bucket sftp-us-east-1-007705616933"""

    @dlt.transformer
    def read_excel(
        items: Iterator[FileItemDict], sheet_name: str, header: int
    ) -> Iterator[TDataItem]:
        """dlt Reader for Excel files"""
        # Iterate through each file item.
        for file_obj in items:
            # Open the file object.
            with file_obj.open() as file:
                # Read from the Excel file and yield its content as dictionary records.
                df = pd.read_excel(file, sheet_name, header=header)
                df_copy = df.assign(
                    _raw_filename=file_obj.get(
                        "file_url", "<unknown file_url>"
                    ),
                )
                yield df_copy.to_dict(orient="records")

    credentials = AwsCredentials(
        aws_access_key_id=EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value(),
        aws_secret_access_key=EnvVar(
            "DAGSTER_AWS_SECRET_ACCESS_KEY"
        ).get_value(),
    )

    for config in _constants.VENDOR_CONFIGS:
        name = config["vendor"]
        # pylint isn't picking up this function
        # pylint: disable=no-member
        files = filesystem(
            bucket_url=_constants.BUCKET_URL,
            file_glob=config["file_glob"],
            incremental=dlt.sources.incremental("modification_date"),
            credentials=credentials,
        ).with_name(f"files__{name}")
        # pylint: enable=no-member

        # pylint doesn't like the piping
        # pylint: disable=no-value-for-parameter
        piped = (
            files
            | read_excel(
                sheet_name=config["sheet_name"],
                header=int(config.get("header", 0)),
            )
        ).with_name(name)
        # pylint: enable=no-value-for-parameter

        yield piped


sftp_us_east_1_pipeline = dlt.pipeline(
    pipeline_name="sftp_us_east_1_pipeline",
    destination="snowflake",
    dataset_name="sftp_us_east_1",
)


@dlt_assets(
    dlt_source=sftp_us_east_1_source(),
    dlt_pipeline=sftp_us_east_1_pipeline,
    name="sftp_us_east_1",
    group_name="sftp_us_east_1",
)
def sftp_us_east_1_assets(
    context: AssetExecutionContext,
    dlt_resource: DagsterDltResource,
):
    """Dagster assets for data loaded from the S3 bucket sftp-us-east-1-007705616933"""
    rename_env_vars(env_var_mapping=constants.DLT_ENV_VAR_MAPPING)
    yield from dlt_resource.run(context=context)
