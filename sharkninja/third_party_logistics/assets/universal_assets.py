"""In this module are the dlt assets for loading Universal inventory and cycle count data."""

import logging
import pathlib
import time
import types
from typing import Any, Final, Iterable, Iterator

import dlt
import pandas as pd
from chardet import detect
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.sources import TDataItems
from dlt.sources.credentials import SFTPCredentials
from dlt.sources.filesystem import FileItemDict

from dagster import AssetExecutionContext
from sharkninja.common import asset_config, sftp
from sharkninja.common.constants import (
    DLT_ENV_VAR_MAPPING,
    FIFTEEN_MINUTES,
    FIVE_MINUTES,
)
from sharkninja.common.utils import pivot_dataframe, rename_env_vars
from sharkninja.third_party_logistics import _constants

SFTP_DIRECTORY: Final = pathlib.Path("/Universal")
_DIRECTORY_MAPPING: Final = types.MappingProxyType(
    {
        _constants.UNIVERSAL_CONFIGS[0].remote_directory: pathlib.Path(
            "/archive/Universal_Archive"
        ),
        _constants.UNIVERSAL_CONFIGS[1].remote_directory: pathlib.Path(
            "/archive/Universal_Archive/CycleCount"
        ),
    }
)
_CHUNK_SIZE: Final = 10_000


@dlt.transformer
def _read_csv_with_encoding_handling(
    items: Iterable[FileItemDict],
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
    sftp_config: asset_config.SFTPConfig,
    **pandas_kwargs: Any,
) -> Iterator[TDataItems]:
    """Reads csv file with Pandas chunk by chunk.

    Args:
        items: file items to be read.
        logger: Logger used to record processing information and errors.
        sftp_resource: SFTP resource used for archiving processed files.
        sftp_config: SFTP configuration providing the remote directory for files.
        **pandas_kwargs: Additional keyword arguments passed to ``pandas.read_csv``.

    Yields:
        File content in chunks.
    """

    kwargs = {**{"header": 0, "chunksize": _CHUNK_SIZE}, **pandas_kwargs}
    num_processed = 0
    names = []
    for file_obj in items:
        names.append(file_obj["file_name"])
        logger.info(f"Opening {file_obj['file_url']} with default encoding")
        try:
            with file_obj.open() as file:
                for df in pd.read_csv(file, **kwargs):
                    df_copy = pivot_dataframe(
                        df=df, file_url=file_obj["file_url"]
                    )
                    num_processed += 1
                    yield df_copy.to_dict(orient="records")

        except UnicodeDecodeError:
            try:
                logger.info(
                    f"Opening {file_obj['file_url']} with windows-1252 encoding"
                )
                with file_obj.open("r", encoding="windows-1252") as file:
                    for df in pd.read_csv(
                        file, encoding="windows-1252", **kwargs
                    ):
                        df_copy = pivot_dataframe(
                            df=df, file_url=file_obj["file_url"]
                        )
                        num_processed += 1
                        yield df_copy.to_dict(orient="records")
            except UnicodeDecodeError as exc:
                with file_obj.open("rb") as file:
                    rawdata = file.read()
                    detected_encoding = detect(rawdata)["encoding"]
                    raise RuntimeError(
                        f"""Unable to decode file {file_obj['file_url']} with any supported encoding
                         (detected: {detected_encoding}). Manual review required."""
                    ) from exc
    logger.info(f"All files: {', '.join(names)}")
    _archive(
        logger,
        sftp_resource,
        sftp_config.remote_directory,
        names,
    )
    logger.info(f"Successfully processed {num_processed} files/tables")


@dlt.source
def universal_source(
    logger: logging.Logger,
    sftp_host: str = "",
    sftp_username: str = "",
    sftp_password: str = "",
):
    """DLT source for Universal assets"""
    credentials = SFTPCredentials(
        sftp_username=sftp_username,
        sftp_password=sftp_password,
    )
    sftp_res = sftp.Resource(
        host=sftp_host,
        username=sftp_username,
        password=sftp_password,
    )
    for config in _constants.UNIVERSAL_CONFIGS:
        universal_files = sftp.get_sftp_files_with_dlt(
            sftp_host=sftp_host,
            config=config,
            credentials=credentials,
            logger=logger,
        )

        if not universal_files or (
            isinstance(universal_files, list) and len(universal_files) == 0
        ):
            logger.info(
                f"No new files detected for {config.identifier} at SFTP host {sftp_host}."
            )
            time.sleep(FIVE_MINUTES)
            universal_files = sftp.get_sftp_files_with_dlt(
                sftp_host=sftp_host,
                config=config,
                credentials=credentials,
                logger=logger,
            )
            if not universal_files or (
                isinstance(universal_files, list) and len(universal_files) == 0
            ):
                logger.info(
                    "Waited for five more minutes and still no new files"
                )
                yield None

        logger.info(
            "New files found, piping into _read_csv_with_encoding_handling"
        )
        logger.debug("New files: %s", universal_files)
        # pylint: disable=no-value-for-parameter
        piped = (
            universal_files
            | _read_csv_with_encoding_handling(
                logger=logger,
                sftp_resource=sftp_res,
                sftp_config=config,
                dtype=str,
                header=0,
                delimiter=",",
                on_bad_lines="skip",
            )
        ).with_name(config.identifier)
        # pylint: enable=no-value-for-parameter
        yield piped


universal_pipeline = dlt.pipeline(
    pipeline_name="universal_pipeline",
    destination="snowflake",
    dataset_name="third_party_logistics",
)


@dlt_assets(
    dlt_source=universal_source(logger=logging.Logger("default")),
    dlt_pipeline=universal_pipeline,
    name="universal",
    group_name="third_party_logistics",
)
def universal_assets(
    context: AssetExecutionContext,
    dlt_resource: DagsterDltResource,
    multiple_sftp_resource: sftp.Resource,
):
    """Dagster assets for Universal Third Party Logistics inventory and cycle count data"""
    rename_env_vars(env_var_mapping=DLT_ENV_VAR_MAPPING)
    # We think the sensor is picking up files before filesystem can
    # so the load isn't actually loading the files
    # We're adding this slight waiting period to see if that
    # gets the load working while we use logs to investigate
    # the cause more thoroughly.
    # This wait cannot be added at load because dlt source code is all
    # run during deployment, since it does not live in an asset
    # and gets called at deployment.
    time.sleep(FIFTEEN_MINUTES)
    instantiated_source = universal_source(
        logger=context.log,
        sftp_host=multiple_sftp_resource.host,
        sftp_password=multiple_sftp_resource.password,
        sftp_username=multiple_sftp_resource.username,
    )
    yield from dlt_resource.run(
        context=context, dlt_source=instantiated_source
    )


def _archive(
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
    initial_sftp_directory: str,
    file_names: Iterable[str],
) -> None:
    for name in file_names:
        sftp.archive(
            logger,
            sftp_resource,
            name,
            pathlib.Path("/") / initial_sftp_directory,
            _DIRECTORY_MAPPING[initial_sftp_directory],
        )
