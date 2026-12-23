"""This module contains a Snowflake client.

There is a tension between
  (1) matching the output of Jarmany's code and
  (2) re-using SharkNinja's existing Dagster code for loading data
      into Snowflake tables (i.e., `sharkninja.common.snowflake.Client`).
The benefit of matching the output of Jarmany's code is that comparing
  (1) the output of this Dagster code with
  (2) the output of Jarmany's code
is easier. This benefit is important because, chances are, the outputs will
differ at some point. This benefit likely outweighs the benefit of re-using
existing code, ergo this module.
"""

import pathlib
from typing import Final

from dagster_aws import s3

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.gfk import _constants
from sharkninja.gfk._constants import DAGSTER_AWS_BUCKET

_SQL_DIR_NAME: Final = "sql"


def _get_stage_credentials(s3_resource: s3.S3Resource) -> tuple[str, str, str]:
    """Validates and returns the required S3 stage credentials."""
    if not s3_resource.aws_access_key_id:
        raise RuntimeError(
            "gfk_s3_resource.aws_access_key_id must be configured"
        )
    if not s3_resource.aws_secret_access_key:
        raise RuntimeError(
            "gfk_s3_resource.aws_secret_access_key must be configured"
        )
    if not DAGSTER_AWS_BUCKET:
        raise RuntimeError("DAGSTER_AWS_BUCKET must be configured")
    return (
        s3_resource.aws_access_key_id,
        s3_resource.aws_secret_access_key,
        DAGSTER_AWS_BUCKET,
    )


class Client(sn_snowflake.BaseClient):
    """A Snowflake client.

    This client is responsible for interacting with the Snowflake database.

    Methods:
        create_table_declare_schema
        copy_into_table
    """

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        this_file = pathlib.Path(__file__)
        return this_file.parent / _SQL_DIR_NAME

    @property
    def _schema_name(self) -> str:
        return str(_constants.GFK)

    def create_table_declare_schema(self, table_name: str) -> None:
        """Creates a table by explicitly declaring its schema."""
        self.execute_domain_script(f"create_table_{table_name}")

    def copy_into_table(
        self,
        file_paths: list[pathlib.Path],
        file_name_end: str,
        stage_name: str,
        table_name: str,
    ) -> None:
        """Copies files into a table."""
        filtered_paths = [
            f"'{fp.as_posix()}'"
            for fp in file_paths
            if fp.name.endswith(file_name_end)
        ]
        # COPY INTO fails for an empty FILES list.
        if not filtered_paths:
            self._logger.warning(
                f"No {file_name_end} files to copy into {table_name}"
            )
            return
        copy_mapping = {
            "table_name": table_name,
            "stage_name": stage_name,
            "files": ", ".join(filtered_paths),
        }
        self.execute_domain_script("copy_into_table", copy_mapping)

    def create_stage(
        self, s3_resource: s3.S3Resource, dir_: pathlib.Path, name: str
    ) -> None:
        """Creates a stage in Snowflake for the GFK bucket."""
        self._logger.info("Creating Snowflake stage")
        aws_access_key_id, aws_secret_access_key, bucket = (
            _get_stage_credentials(s3_resource)
        )
        mapping = {
            "bucket": bucket,
            "key_id": aws_access_key_id,
            "secret_key": aws_secret_access_key,
            "dir_": str(dir_),
            "stage_name": name,
        }
        self._execute_common_script("create_stage", mapping)


class MonthlyClient(sn_snowflake.Client):
    """Snowflake client for GFK monthly loads with GFK bucket stage creation."""

    def create_stage(
        self, s3_resource: s3.S3Resource, dir_: pathlib.Path, name: str
    ) -> None:
        """Creates a stage in Snowflake for the GFK bucket."""
        self._logger.info("Creating Snowflake stage")
        aws_access_key_id, aws_secret_access_key, bucket = (
            _get_stage_credentials(s3_resource)
        )

        mapping = {
            "bucket": bucket,
            "key_id": aws_access_key_id,
            "secret_key": aws_secret_access_key,
            "dir_": str(dir_),
            "stage_name": name,
        }
        self._execute_common_script("create_stage", mapping)
