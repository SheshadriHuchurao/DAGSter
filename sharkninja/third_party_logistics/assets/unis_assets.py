"""In this module are the dlt assets for loading UNIS cycle count data."""

import logging
import pathlib
import time
from typing import Final, Iterable, Iterator
from zipfile import BadZipFile

import dlt
import pandas as pd
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.common.typing import TDataItem
from dlt.sources.credentials import SFTPCredentials
from dlt.sources.filesystem import FileItemDict

from dagster import AssetExecutionContext
from sharkninja.common import sftp
from sharkninja.common.constants import DLT_ENV_VAR_MAPPING, FIFTEEN_MINUTES
from sharkninja.common.utils import pivot_dataframe, rename_env_vars
from sharkninja.third_party_logistics import _constants

INITIAL_SFTP_DIRECTORY: Final = (
    pathlib.Path("/") / _constants.UNIS_CONFIGS[0].remote_directory
)
_ARCHIVE_SFTP_DIRECTORY: Final = pathlib.Path("/Archive/CycleCount")


@dlt.transformer
def read_excel(
    items: Iterator[FileItemDict],
    header: int,
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
) -> Iterator[TDataItem]:
    """dlt Reader for Excel files"""
    names = []
    # Iterate through each file item.
    for file_obj in items:
        names.append(file_obj["file_name"])
        # Open the file object.
        logger.debug(
            f"Opening {file_obj.get('file_url', '<unknown file_url>')}"
        )
        with file_obj.open() as file:
            # Read from the Excel file and yield its content as dictionary records.
            try:
                df = pd.read_excel(file, header=header, engine="openpyxl")
            except BadZipFile:
                logger.warning(
                    f"{file_obj.get('file_url', '<unknown file_url>')} is corrupted, skipping"
                )
                continue
            df_copy = pivot_dataframe(
                df=df, file_url=file_obj.get("file_url", "<unknown file_url>")
            )
            as_dict = df_copy.to_dict(orient="records")
            yield as_dict
    _archive(
        logger,
        sftp_resource,
        names,
    )


@dlt.source
def unis_source(
    logger: logging.Logger,
    sftp_host: str = "",
    sftp_username: str = "",
    sftp_password: str = "",
):
    """DLT source for unis assets"""
    credentials = SFTPCredentials(
        sftp_username=sftp_username,
        sftp_password=sftp_password,
    )
    sftp_res = sftp.Resource(
        host=sftp_host,
        username=sftp_username,
        password=sftp_password,
    )
    for config in _constants.UNIS_CONFIGS:
        unis_files = sftp.get_sftp_files_with_dlt(
            sftp_host=sftp_host,
            config=config,
            credentials=credentials,
            logger=logger,
        )
        if not unis_files:
            logger.info(
                f"No new files detected for {config.identifier} at SFTP host {sftp_host}."
            )
            yield None

        logger.info("New files detected, opening with read_excel")
        logger.debug("New files: %s", unis_files)
        # pylint: disable=no-value-for-parameter
        piped = (
            unis_files
            | read_excel(
                header=config.header_line,
                logger=logger,
                sftp_resource=sftp_res,
            )
        ).with_name(config.identifier)
        # pylint: enable=no-value-for-parameter
        yield piped


unis_pipeline = dlt.pipeline(
    pipeline_name="unis_pipeline",
    destination="snowflake",
    dataset_name="third_party_logistics",
    progress="log",
)


@dlt_assets(
    dlt_source=unis_source(logger=logging.Logger("default")),
    dlt_pipeline=unis_pipeline,
    name="unis",
    group_name="third_party_logistics",
)
def unis_assets(
    context: AssetExecutionContext,
    dlt_resource: DagsterDltResource,
    unis_sftp_resource: sftp.Resource,
):
    """Dagster assets for UNIS Third Party Logistics cycle count data"""
    rename_env_vars(env_var_mapping=DLT_ENV_VAR_MAPPING)
    # The sensor is picking up files before filesystem can
    # so the load isn't actually loading the files
    # We're adding this slight waiting period to see if that
    # gets the load working while we use logs to investigate
    # the cause more thoroughly.
    # This wait cannot be added at load because dlt source code is all
    # run during deployment, since it does not live in an asset
    # and gets called at deployment.
    time.sleep(FIFTEEN_MINUTES)
    instantiated_source = unis_source(
        logger=context.log,
        sftp_host=unis_sftp_resource.host,
        sftp_password=unis_sftp_resource.password,
        sftp_username=unis_sftp_resource.username,
    )
    yield from dlt_resource.run(
        context=context, dlt_source=instantiated_source
    )


def _archive(
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
    file_names: Iterable[str],
) -> None:
    for name in file_names:
        sftp.archive(
            logger,
            sftp_resource,
            name,
            INITIAL_SFTP_DIRECTORY,
            _ARCHIVE_SFTP_DIRECTORY,
        )
