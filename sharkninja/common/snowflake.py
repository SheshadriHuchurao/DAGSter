"""This module contains a Snowflake client and Snowflake utility helpers."""

import abc
import contextlib
import dataclasses
import datetime
import gzip
import io
import json
import logging
import pathlib
import pickle
import warnings
from collections.abc import Generator, Iterable, Iterator
from typing import IO, Any, Final, Optional, Union, cast

import pandas as pd

_SYSTEM_COLUMNS: Final = {"_loaded_at", "loaded_at", "_file_name", "file_name"}

import snowflake.connector
import snowflake.connector.pandas_tools
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils

_SQL_DIR_NAME: Final = "sql"
# The fastest gzip level. It still makes a JSON result about 7 times smaller.
_SPOOL_COMPRESSION_LEVEL: Final = 1


class BaseClient(abc.ABC):
    """A Snowflake client base class.

    Methods:
        create_and_set_schema
        create_stage
        create_stage_from_env_vars
        create_stage_from_resource
        execute_domain_script
        stream_domain_query
    """

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        connection: snowflake.connector.connection.SnowflakeConnection,
    ) -> None:
        self._logger = logger
        self._connection = connection
        this_file = pathlib.Path(__file__)
        self._common_sql_dir = this_file.parent / _SQL_DIR_NAME

    @property
    @abc.abstractmethod
    def _schema_name(self) -> str:
        """Returns the name of the Snowflake schema used by this client."""
        raise NotImplementedError

    @property
    @abc.abstractmethod
    def _domain_sql_dir(self) -> pathlib.Path:
        """Returns the path to the domain's SQL directory."""
        raise NotImplementedError

    def create_and_set_schema(self) -> None:
        """Creates and sets the schema in Snowflake."""
        self._logger.info("Creating and setting Snowflake schema")
        self._execute_common_script(
            "create_and_set_schema",
            {division.DOMAIN_NAME: self._schema_name},
        )

    def create_stage(
        self, s3_resource: s3.S3Resource, dir_: pathlib.Path, name: str
    ) -> None:
        """Creates a stage in Snowflake."""
        self._logger.info("Creating Snowflake stage")
        assert s3_resource.aws_access_key_id
        assert s3_resource.aws_secret_access_key
        mapping = {
            "bucket": constants.BUCKET,
            "key_id": s3_resource.aws_access_key_id,
            "secret_key": s3_resource.aws_secret_access_key,
            "dir_": str(dir_),
            "stage_name": name,
        }
        self._execute_common_script("create_stage", mapping)

    def create_stage_from_env_vars(
        self, s3_prefix: str, stage_name: str
    ) -> None:
        """Creates or replaces a Snowflake stage using AWS credentials from environment variables.

        Uses CREATE OR REPLACE STAGE so that changes to bucket, prefix, or
        credentials in environment variables are always applied.
        """
        bucket = cast(str, dagster.EnvVar("DAGSTER_AWS_BUCKET").get_value())
        self._create_or_replace_stage(
            bucket=bucket,
            s3_prefix=s3_prefix,
            stage_name=stage_name,
            credentials=self._get_aws_credentials(),
        )

    def create_stage_from_resource(
        self,
        s3_resource: s3.S3Resource,
        bucket: str,
        s3_prefix: str,
        stage_name: str,
    ) -> None:
        """Creates or replaces a Snowflake stage over a bucket and prefix.

        The counterpart to ``create_stage_from_env_vars`` for a domain whose
        credentials arrive as an ``S3Resource`` and whose bucket is not the one
        ``DAGSTER_AWS_BUCKET`` names -- the SFTP bucket, for instance.
        """
        key_id = s3_resource.aws_access_key_id
        secret_key = s3_resource.aws_secret_access_key
        if not isinstance(key_id, str) or not isinstance(secret_key, str):
            raise ValueError("AWS credentials must be strings")
        if not key_id or not secret_key:
            # An unresolved EnvVar arrives as an empty string, which would
            # otherwise fail later at COPY with a far less obvious error.
            raise ValueError("AWS credentials must not be empty")
        self._create_or_replace_stage(
            bucket=bucket,
            s3_prefix=s3_prefix,
            stage_name=stage_name,
            credentials=(key_id, secret_key),
        )

    def execute_domain_script(
        self, file_stem: str, field_mapping: Optional[dict[str, str]] = None
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Executes a SQL script which is in the domain's SQL directory."""
        return self._execute_script(
            self._domain_sql_dir, file_stem, field_mapping
        )

    def stream_domain_query(
        self,
        file_stem: str,
        field_mapping: dict[str, str],
        batch_size: int,
        spool: IO[bytes],
    ) -> "SpooledRows":
        """The result of a query in the domain's SQL directory. The whole
        result is in the caller's spool file before the first batch."""
        query = self._render_script(
            self._domain_sql_dir, file_stem, field_mapping
        )
        self._logger.debug(
            "Executing SQL query:\n%s", utils.redact_aws_credentials(query)
        )
        row_count, batch_count = self._spool_query(query, batch_size, spool)
        return SpooledRows(
            row_count=row_count,
            batch_count=batch_count,
            batches=_read_spooled_batches(spool, batch_count),
        )

    def _create_or_replace_stage(
        self,
        bucket: str,
        s3_prefix: str,
        stage_name: str,
        credentials: tuple[str, str],
    ) -> None:
        """A Snowflake stage over the bucket and prefix, replaced if present."""
        key_id, secret_key = credentials
        self._logger.info(f"Creating Snowflake stage {stage_name}")
        self._execute_common_script(
            "create_or_replace_stage",
            {
                "bucket": bucket,
                "key_id": key_id,
                "secret_key": secret_key,
                "dir_": s3_prefix,
                "stage_name": stage_name,
            },
        )

    def _get_aws_credentials(self) -> tuple[str, str]:
        """Returns the AWS access key ID and secret key from environment variables."""
        key_id = cast(
            str, dagster.EnvVar("DAGSTER_AWS_ACCESS_KEY_ID").get_value()
        )
        secret_key = cast(
            str, dagster.EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY").get_value()
        )
        return key_id, secret_key

    def _execute_common_script(
        self, file_stem: str, field_mapping: Optional[dict[str, str]] = None
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Executes a SQL script which is in the directory ...

        `sharkninja/common/sql`.
        """
        return self._execute_script(
            self._common_sql_dir, file_stem, field_mapping
        )

    def _execute_script(
        self,
        sql_dir: pathlib.Path,
        file_stem: str,
        field_mapping: Optional[dict[str, str]] = None,
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Executes a SQL script."""
        formatted_string = self._render_script(
            sql_dir, file_stem, field_mapping
        )

        log_formatted_string = utils.redact_aws_credentials(formatted_string)
        self._logger.debug(f"Executing SQL script:\n{log_formatted_string}")

        stream = io.StringIO(formatted_string)
        responses = []
        for cursor in self._connection.execute_stream(stream):
            for response in cursor:
                self._logger.debug(response)
                responses.append(response)
        return responses

    def _spool_query(
        self, query: str, batch_size: int, spool: IO[bytes]
    ) -> tuple[int, int]:
        """The row and batch counts of a query's result, written compressed to
        a spool file. The file is left at the start of the result."""
        start = spool.tell()
        row_count = 0
        batch_count = 0
        with contextlib.closing(self._connection.cursor()) as cursor:
            cursor.execute(query)
            with gzip.GzipFile(
                fileobj=spool,
                mode="wb",
                compresslevel=_SPOOL_COMPRESSION_LEVEL,
            ) as writer:
                while rows := cursor.fetchmany(batch_size):
                    pickle.dump(rows, writer)
                    row_count += len(rows)
                    batch_count += 1
        self._logger.info(
            "Downloaded %d rows into a %.1f MB temporary file",
            row_count,
            (spool.tell() - start) / 1e6,
        )
        spool.seek(start)
        return row_count, batch_count

    def _render_script(
        self,
        sql_dir: pathlib.Path,
        file_stem: str,
        field_mapping: Optional[dict[str, str]] = None,
    ) -> str:
        """The text of a SQL script, with its fields filled in."""
        sql_script_path_start = sql_dir / file_stem
        sql_script_file = sql_script_path_start.with_suffix(".sql")
        format_string = sql_script_file.read_text()
        return format_string.format_map(field_mapping)  # type: ignore


class Client(BaseClient):
    """A Snowflake client.

    Methods:
        set_up
        create_table_declare_schema
        create_table_infer_schema
        truncate_table
        copy_into_table (deprecated)
        copy_partitions_into_table
        copy_into_table_loaded_time
        copy_file_into_table
        merge_partitions_into_table
    """

    def __init__(
        self,
        logger: logging.Logger | dagster.DagsterLogManager,
        s3_resource: s3.S3Resource,
        data_set_def: division.DataSetDef,
        connection: snowflake.connector.connection.SnowflakeConnection,
    ) -> None:
        super().__init__(logger, connection)
        self._s3_resource = s3_resource
        self._data_set_def = data_set_def
        if isinstance(data_set_def, division.PartitionedDataSetDef):
            self._stage_name = str(data_set_def.data_set_name)
        else:
            self._stage_name = "the_stage"

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        this_file = pathlib.Path(__file__)
        return (
            this_file.parent.parent
            / str(self._data_set_def.domain_name)
            / _SQL_DIR_NAME
        )

    @property
    def _schema_name(self) -> str:
        return str(self._data_set_def.domain_name)

    def set_up(self) -> None:
        """Sets up Snowflake entities."""
        self.create_and_set_schema()
        if isinstance(self._data_set_def, division.PartitionedDataSetDef):
            dir_ = self._data_set_def.path
        else:
            dir_ = self._data_set_def.path.parent
        self.create_stage(self._s3_resource, dir_, self._stage_name)
        self._execute_common_script("create_tags")

    def create_table_declare_schema(self) -> None:
        """Creates a table by explicitly declaring its schema."""
        self.set_up()
        self.execute_domain_script(
            f"create_table_{self._data_set_def.data_set_name}"
        )
        self._tag_table()

    def create_table_infer_schema(self) -> None:
        """Creates a table by inferring its schema."""
        table_name = str(self._data_set_def.data_set_name)
        create_table_mapping = {
            division.DATA_SET_NAME: table_name,
            "file": f"{self._data_set_def.data_set_name.hyphenated}.txt.gz",
        }
        self._execute_common_script("create_table", create_table_mapping)
        result = self._execute_common_script(
            "show_columns", {division.DATA_SET_NAME: table_name}
        )
        for row in result:
            data_type = cast(str, row[3])
            parsed_data_type = json.loads(data_type)
            if (
                parsed_data_type["type"] == "FIXED"
                and parsed_data_type.get("precision") < 38
            ):
                increase_precision_mapping = {
                    division.DATA_SET_NAME: table_name,
                    "column_name": row[2],
                    "scale": parsed_data_type["scale"],
                }
                self._execute_common_script(
                    "increase_precision", increase_precision_mapping
                )
        self._tag_table()

    def truncate_table(self) -> None:
        """Truncates a Snowflake table."""
        field_mapping = {
            division.DATA_SET_NAME: str(self._data_set_def.data_set_name)
        }
        self._execute_common_script("truncate_table", field_mapping)
        self._logger.info(
            f"Truncated the table {field_mapping[division.DATA_SET_NAME]}"
        )

    def copy_into_table(self, partition_def: division.PartitionDef) -> None:
        """Copies data from a Snowflake stage into a Snowflake table."""
        warnings.warn("Use `copy_partitions_into_table`.", DeprecationWarning)
        field_mapping = {
            division.DATA_SET_NAME: str(self._data_set_def.data_set_name),
            "file": str(partition_def.path_relative_to_data_set),
        }
        self._execute_common_script("copy_into_table", field_mapping)

    def copy_partitions_into_table(
        self, partition_defs: Iterable[division.PartitionDef]
    ) -> None:
        """Copies partitions from a Snowflake stage into a Snowflake table."""
        field_mapping = {
            division.DATA_SET_NAME: str(self._data_set_def.data_set_name),
            "file_list": ", ".join(
                [
                    f"'{def_.path_relative_to_data_set}'"
                    for def_ in partition_defs
                ]
            ),
        }
        self._execute_common_script(
            "copy_partitions_into_table", field_mapping
        )

    def copy_into_table_loaded_time(self) -> None:
        """Copies data from a Snowflake stage into a Snowflake table.

        The table must have the column `_loaded_at`. This method
        populates `_loaded_at` with the current time.
        """
        assert isinstance(self._data_set_def, division.UnpartitionedDataSetDef)
        if self._data_set_def.extension == division.COMPRESSED_CSV:
            delimiter = ","
        else:
            delimiter = "\t"
        field_mapping = {
            division.DATA_SET_NAME: str(self._data_set_def.data_set_name),
            "file": f"{self._data_set_def.path.name}",
            "delimiter": delimiter,
        }
        self._execute_common_script(
            "copy_into_table_loaded_time", field_mapping
        )

    def copy_file_into_table(
        self,
        file_name: str,
        partition_def: division.PartitionDef | None = None,
        local_file_path: pathlib.Path | None = None,
    ) -> None:
        """Creates the table and copies a file's contents into it.

        Backward compatible behavior:
        - If local_file_path is provided, load using header-based column mapping.
        - If local_file_path is not provided, fall back to the legacy positional load.
        """
        self.create_table_declare_schema()
        table_columns = self._get_column_names()

        if local_file_path is not None:
            source_columns = self._get_file_column_names(local_file_path)
            copy_into = self._assemble_copy_into(
                columns=table_columns,
                file_name=file_name,
                partition_def=partition_def,
                source_columns=source_columns,
            )
            self._logger.info(
                "Executing header-mapped SQL script:\n%s", copy_into
            )
        else:
            copy_into = self._assemble_copy_into(
                table_columns, file_name, partition_def
            )
            self._logger.debug(
                "Executing legacy positional SQL script:\n%s", copy_into
            )

        self._connection.execute_string(copy_into)

    def missing_columns(self, columns: Iterable[str]) -> list[str]:
        """Returns the columns that the table does not have. The match
        ignores case."""
        present = {name.lower() for name in self._get_column_names()}
        return [name for name in columns if name.lower() not in present]

    def _get_file_column_names(
        self,
        local_file_path: pathlib.Path,
    ) -> list[str]:
        """Returns source file column names from a local CSV/gz file."""

        if str(local_file_path).endswith(".gz"):
            df = pd.read_csv(local_file_path, compression="gzip", nrows=0)
        else:
            df = pd.read_csv(local_file_path, nrows=0)

        return [str(col).strip() for col in df.columns]

    def _normalize_column_name(self, column_name: str) -> str:
        return column_name.strip().lower()

    def _build_column_mapper(
        self,
        table_columns: list[str],
        source_columns: list[str],
    ) -> tuple[list[str], list[str], list[str]]:
        """Build SELECT expressions that map source-file columns to table columns.

        Returns:
            select_exprs:
                SQL expressions in target-table order for all non-system columns.
                Missing source columns are loaded as NULL.
            missing_in_source:
                Table columns not present in source file.
            extra_in_source:
                Source columns not present in table.
        """
        normalized_source_positions = {
            self._normalize_column_name(col): idx + 1
            for idx, col in enumerate(source_columns)
        }

        normalized_table_columns = {
            self._normalize_column_name(col)
            for col in table_columns
            if self._normalize_column_name(col) not in _SYSTEM_COLUMNS
        }

        select_exprs: list[str] = []
        missing_in_source: list[str] = []

        for table_col in table_columns:
            normalized_table_col = self._normalize_column_name(table_col)

            if normalized_table_col in _SYSTEM_COLUMNS:
                continue

            if normalized_table_col in normalized_source_positions:
                source_pos = normalized_source_positions[normalized_table_col]
                select_exprs.append(f"${source_pos}")
            else:
                missing_in_source.append(table_col)
                select_exprs.append(f"NULL AS {table_col.lower()}")

        extra_in_source = [
            source_col
            for source_col in source_columns
            if self._normalize_column_name(source_col)
            not in normalized_table_columns
        ]

        if missing_in_source:
            warnings.warn(
                f"Missing columns in source file for "
                f"{self._data_set_def.data_set_name}: {missing_in_source}. "
                "These columns will be loaded as NULL.",
                UserWarning,
            )
            self._logger.warning(
                "Missing columns in source file for %s: %s. "
                "These columns will be loaded as NULL.",
                self._data_set_def.data_set_name,
                missing_in_source,
            )

        if extra_in_source:
            warnings.warn(
                f"Extra columns in source file for "
                f"{self._data_set_def.data_set_name}: {extra_in_source}. "
                "These columns will be ignored.",
                UserWarning,
            )
            self._logger.warning(
                "Extra columns in source file for %s: %s. "
                "These columns will be ignored.",
                self._data_set_def.data_set_name,
                extra_in_source,
            )

        return select_exprs, missing_in_source, extra_in_source

    def merge_partitions_into_table(
        self,
        partition_defs: Iterable[division.PartitionDef],
        batch_series_name: Optional[str] = None,
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Merges partitions from a Snowflake stage into a Snowflake table.

        Args:
            partition_defs: Definitions of partitions to merge.
            batch_series_name: Included in the name of the batch table.

        Returns:
            The result of the MERGE statement. Its first row holds the
            numbers of rows inserted and updated.
        """
        data_set_name = str(self._data_set_def.data_set_name)
        if batch_series_name:
            batch_table_name = f"{data_set_name}_{batch_series_name}_batch"
        else:
            batch_table_name = f"{data_set_name}_batch"
        shared_mapping = {
            "batch_table_name": batch_table_name,
            division.DATA_SET_NAME: data_set_name,
        }
        self._execute_common_script("create_batch_table", shared_mapping)
        copy_mapping = {
            **shared_mapping,
            "file_list": ", ".join(
                [
                    f"'{def_.path_relative_to_data_set}'"
                    for def_ in partition_defs
                ]
            ),
        }
        self._execute_common_script("copy_into_batch_table", copy_mapping)
        primary_key = self._get_primary_key()
        column_names = self._get_column_names()
        merge_mapping = {
            **shared_mapping,
            "join_condition": " AND ".join(
                [
                    f"{data_set_name}.{pkp} = {batch_table_name}.{pkp}"
                    for pkp in primary_key
                ]
            ),
            "destination_column_names": ", ".join(column_names),
            "batch_column_names": ", ".join(
                [f"{batch_table_name}.{col}" for col in column_names]
            ),
            "update_assignments": ", ".join(
                [
                    f"{data_set_name}.{col} = {batch_table_name}.{col}"
                    for col in column_names
                    if col not in primary_key
                ]
            ),
        }
        return self._execute_common_script("merge", merge_mapping)

    def _tag_table(self) -> None:
        """Tags the table with the Dagster job and op name."""
        if not hasattr(self._logger, "metadata"):
            raise TypeError("Logger must have a `metadata` attribute")
        job_name = self._logger.metadata.get("job_name")
        op_name = self._logger.metadata.get("op_name")
        if job_name is None or op_name is None:
            raise ValueError("Job name or op name is missing")
        mapping = {
            division.DATA_SET_NAME: str(self._data_set_def.data_set_name),
            "job_name": cast(str, job_name),
            "op_name": cast(str, op_name),
        }
        self._execute_common_script("tag_table", mapping)

    def _get_primary_key(self) -> list[str]:
        """Returns the table's primary key."""
        return self._get_some_column_names("get_primary_key", 4)

    def _get_column_names(self) -> list[str]:
        """Returns the table's column names."""
        return self._get_some_column_names("get_column_names", 0)

    def _assemble_copy_into(
        self,
        columns: list[str],
        file_name: str,
        partition_def: division.PartitionDef | None,
        source_columns: list[str] | None = None,
    ) -> str:
        """Returns a Snowflake COPY INTO SQL script.

        Backward compatible:
        - If source_columns is provided, use header-based mapping.
        - Otherwise, use legacy positional mapping.
        """
        if source_columns is None:
            # Positional: the CSV has no header to map, so `$n` follows file order.
            data_count = sum(
                self._normalize_column_name(col) not in _SYSTEM_COLUMNS
                for col in columns
            )
            data_exprs = [f"${i}" for i in range(1, data_count + 1)]
        else:
            # Header-based mapping
            data_exprs, _, _ = self._build_column_mapper(
                table_columns=columns,
                source_columns=source_columns,
            )

        target_columns = [col.lower() for col in columns]
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()

        # Use the table-column order. The system columns can be in any position.
        data_iter = iter(data_exprs)
        select_exprs = []
        for col in columns:
            normalized = self._normalize_column_name(col)
            if normalized in {"_loaded_at", "loaded_at"}:
                select_exprs.append(f"'{now}'")
            elif normalized in {"_file_name", "file_name"}:
                select_exprs.append(f"'{file_name}'")
            else:
                select_exprs.append(next(data_iter))

        if partition_def:
            file_path = str(partition_def.path_relative_to_data_set)
        else:
            file_path = self._data_set_def.path.name

        copy_into_pieces = [f"COPY INTO {self._data_set_def.data_set_name} ("]
        copy_into_pieces.append(", ".join(target_columns))
        copy_into_pieces.append(")\n")
        copy_into_pieces.append("FROM (\n")
        copy_into_pieces.append("SELECT ")
        copy_into_pieces.append(", ".join(select_exprs))
        copy_into_pieces.append(f"\nFROM @{self._stage_name})\n")
        copy_into_pieces.append(f"FILES = ('{file_path}')\n")
        copy_into_pieces.append(
            "FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '\"');"
        )

        return "".join(copy_into_pieces)

    def _get_some_column_names(self, file_stem: str, index: int) -> list[str]:
        """Returns some of the table's column names."""
        mapping = {
            division.DOMAIN_NAME: str(self._data_set_def.domain_name).upper(),
            division.DATA_SET_NAME: str(
                self._data_set_def.data_set_name
            ).upper(),
        }
        results = self._execute_common_script(file_stem, mapping)
        return [row[index] for row in results]


def snowflake_fqn(*parts: str) -> str:
    """Builds a safely-quoted, dot-separated Snowflake fully-qualified name.

    Accepts 1-3 positional strings: ``[database, [schema,]] object``.
    Each part is quoted with embedded double-quotes escaped.
    """
    if not parts or len(parts) > 3:
        raise ValueError("Expected 1-3 parts: [database, [schema,]] object")
    return ".".join(utils.quote_snowflake_identifier(p) for p in parts)


def ensure_schema(
    connection: Union["snowflake.connector.SnowflakeConnection", Any],
    database: str,
    schema: str,
    logger: Optional[logging.Logger] = None,
) -> None:
    """Creates the *database.schema* if it does not already exist."""
    fqn = snowflake_fqn(database, schema)
    ddl = f"CREATE SCHEMA IF NOT EXISTS {fqn}"
    if logger:
        logger.info("Ensuring schema exists: %s", fqn)
    connection.cursor().execute(ddl)


def write_pandas_to_temp_table(
    conn: Any,
    df: pd.DataFrame,
    database: str,
    schema: str,
    table: str,
) -> int:
    """Row count after staging *df* into a temporary table via ``write_pandas``.

    The temporary table is named ``_STG_<table>`` and auto-drops when the
    connection closes.  Raises :class:`RuntimeError` if the write reports
    failure or a row-count mismatch.
    """
    stg_name = f"_STG_{table}"
    if df.empty:
        raise ValueError(
            "write_pandas_to_temp_table received an empty DataFrame"
        )
    success, _chunks, num_rows, output = (
        snowflake.connector.pandas_tools.write_pandas(
            conn=conn,
            df=df,
            table_name=stg_name,
            database=database,
            schema=schema,
            table_type="temporary",
            auto_create_table=True,
            overwrite=True,
            quote_identifiers=True,
            use_logical_type=True,
        )
    )
    if not success or num_rows != len(df):
        raise RuntimeError(
            f"write_pandas reported {num_rows}/{len(df)} rows "
            f"(success={success}); output={output}"
        )
    return num_rows


def replace_table_with_copy_grants(
    conn: Any,
    target_fqn: str,
    source_fqn: str,
    logger: Optional[logging.Logger] = None,
) -> None:
    """Atomically replaces *target_fqn* from *source_fqn* preserving grants.

    Executes ``CREATE OR REPLACE TABLE <target> COPY GRANTS AS SELECT * FROM <source>``.
    """
    conn.cursor().execute(
        f"CREATE OR REPLACE TABLE {target_fqn} COPY GRANTS AS "
        f"SELECT * FROM {source_fqn}"
    )
    if logger:
        logger.info("CRTAS complete: %s", target_fqn)


def alter_column_set_not_null(
    conn: Any,
    table_fqn: str,
    column: str,
    logger: Optional[logging.Logger] = None,
) -> None:
    """Adds a ``NOT NULL`` constraint to *column* on *table_fqn*.

    Executes ``ALTER TABLE <table> MODIFY COLUMN "<column>" SET NOT NULL``.
    """
    quoted_col = utils.quote_snowflake_identifier(column)
    conn.cursor().execute(
        f"ALTER TABLE {table_fqn} MODIFY COLUMN {quoted_col} SET NOT NULL"
    )
    if logger:
        logger.info("Enforced NOT NULL on %s.%s", table_fqn, column)


@dataclasses.dataclass(frozen=True)
class SpooledRows:
    """A query result in a spool file. The counts are known before the first
    batch is read."""

    row_count: int
    batch_count: int
    batches: Iterator[list[Any]]


def _read_spooled_batches(
    spool: IO[bytes], batch_count: int
) -> Generator[list[Any], None, None]:
    """The batches in a spool file. The caller that owns the file closes
    it."""
    with gzip.GzipFile(fileobj=spool, mode="rb") as reader:
        for _ in range(batch_count):
            # Only this process wrote the file, so unpickling it is safe.
            yield pickle.load(reader)
