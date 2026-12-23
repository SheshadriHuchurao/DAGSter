"""Code shared across asset modules."""

import dataclasses
import io
import pathlib
from typing import Final

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.retailer_pos_returns import _common, _constants

DOWNLOAD_DIR: Final = pathlib.Path("./tmp_retailer_pos_returns")


class SingleDataSetConfig(_common.Config):
    """A configuration for a single data set."""

    def __init__(self, sftp_dir_name: str) -> None:
        self._sftp_dir_name = sftp_dir_name
        self.partitions_def = dagster.DynamicPartitionsDefinition(
            name=f"{_constants.DOMAIN}_{self.data_set_name}"
        )

    @property
    def data_set_name(self) -> str:
        """Returns the name of the data set."""
        no_apostrophes = self._sftp_dir_name.replace("'", "")
        return no_apostrophes.replace(" ", "_").lower()


@dataclasses.dataclass(frozen=True, kw_only=True)
class FilePartitionDef(division.PartitionDef):
    """Partition definition for file-based assets."""

    file_name: str

    def __post_init__(self) -> None:
        file_name_as_path = pathlib.Path(self.file_name)
        no_spaces = file_name_as_path.stem.replace(" ", "_")
        no_spaces_as_path = pathlib.Path(no_spaces)
        path_tail = no_spaces_as_path.with_suffix(self.extension)
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


def download_file(
    context: dagster.AssetExecutionContext,
    sftp_resource: sftp.Resource,
    sftp_dir: pathlib.Path,
    download_dir: pathlib.Path,
) -> pathlib.Path:
    """Downloads a partition file from the specified SFTP directory."""
    file_path = sftp_dir / context.partition_key
    return utils.download_file_from_sftp(
        context, file_path, sftp_resource, download_dir
    )


def copy_data_frame_to_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    data_set_name: str,
    data_frame: pd.DataFrame,
) -> None:
    """Copies a data frame to Snowflake."""
    data_frame["_file_name"] = context.partition_key
    text = data_frame.to_csv(index_label="_source_row_number")
    text_stream = io.StringIO(text)
    bytes_io = utils.convert_to_byte_stream(text_stream)
    copy_partition_to_snowflake(
        context,
        s3_resource,
        snowflake,
        data_set_name,
        bytes_io,
    )


def copy_partition_to_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    data_set_name: str,
    file_stream: io.BytesIO,
) -> None:
    """Copies one data-set partition from S3 to Snowflake."""
    data_set_def: Final = division.PartitionedDataSetDef(
        _constants.DOMAIN, data_set_name
    )
    partition_def = FilePartitionDef(
        data_set_def=data_set_def, file_name=context.partition_key
    )
    utils.upload_to_s3(s3_resource, partition_def, file_stream)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        snowflake_client.copy_partitions_into_table([partition_def])
