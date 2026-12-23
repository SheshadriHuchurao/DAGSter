"""Module to extract data from Oracle ATP and ingest into Snowflake."""

import gzip
import io
from dataclasses import dataclass
from typing import Any, Optional, cast

import dagster_snowflake
import oracledb
import pandas as pd
import pendulum
from dagster_aws import s3

import dagster
from dagster import InitResourceContext, ResourceParam
from sharkninja.common import constants, division, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.common.oracle_atp import OracleATPResource
from sharkninja.oracle_atp import _constants as ora_constants


@dataclass
class LoadContext:
    """Holds shared objects for loading steps to avoid long arg lists."""

    context: dagster.AssetExecutionContext
    s3_resource: s3.S3Resource
    sf_conn: Any


@dataclass
class OracleExtractConfig:
    """Holds Oracle-side extraction settings."""

    oracle_cursor: Any
    oracle_schema: Optional[str]


def get_sf_watermark(load_ctx: LoadContext, table_name: str) -> str:
    """Reads watermark from a Snowflake table."""

    sf_cur = load_ctx.sf_conn.cursor()
    # The name of the watermark column varies by relation.
    if table_name in (
        "XXSN_INV_SHIPMENT_UI_STG",
        "XXSN_ALLOCATION_REDIRECTION_COLL_TBL",
    ):
        watermark_column = "LAST_UPDATED_DATE"
    elif table_name in ora_constants.TIMESTAMP_WATERMARK_COLUMNS:
        watermark_column = ora_constants.TIMESTAMP_WATERMARK_COLUMNS[
            table_name
        ]
    elif table_name == ora_constants.LINE_STATUS_RELATION:
        watermark_column = ora_constants.UPDATE_DATE
    else:
        watermark_column = "LAST_UPDATE_DATE"
    load_ctx.context.log.info(
        f"Extracting max of {watermark_column} from snowflake for {table_name}"
    )
    sf_cur.execute(
        f"SELECT MAX({watermark_column}) "
        f"FROM {ora_constants.ORACLE_ATP}.{table_name}"
    )
    sf_rows = sf_cur.fetchone()
    sf_cur.close()

    max_last_update_date = (
        sf_rows[0] if sf_rows and sf_rows[0] is not None else None
    )

    if max_last_update_date is None:
        if table_name in (
            "XXSN_INV_SHIPMENT_UI_STG",
            "XXSN_ALLOCATION_REDIRECTION_COLL_TBL",
        ):
            last_extract_time = (
                pendulum.now("UTC").subtract(months=8).to_date_string().upper()
            )
        elif table_name in ora_constants.TIMESTAMP_WATERMARK_COLUMNS:
            last_extract_time = ora_constants.FULL_HISTORY_START
        else:
            last_extract_time = (
                pendulum.now("UTC")
                .subtract(months=8)
                .to_iso8601_string()
                .upper()
            )
    else:
        if table_name in (
            "XXSN_INV_SHIPMENT_UI_STG",
            "XXSN_ALLOCATION_REDIRECTION_COLL_TBL",
        ):
            last_extract_time = (
                pendulum.instance(max_last_update_date, tz="UTC")
                .to_date_string()
                .upper()
            )
        else:
            last_extract_time = (
                pendulum.instance(max_last_update_date, tz="UTC")
                .to_iso8601_string()
                .upper()
            )

    load_ctx.context.log.info(
        f"MAX({watermark_column}) for {table_name}: {last_extract_time}"
    )

    return last_extract_time


def extract_oracle_incremental_data(
    context: dagster.AssetExecutionContext,
    oracle_cursor,
    schema_name: Optional[str],
    table_name: str,
    last_extract_time: str,
) -> pd.DataFrame:
    """Extract incremental data from Oracle based on last update timestamp."""
    context.log.info(f"Reading data from Oracle for table {table_name}")

    if table_name in (
        "XXSN_INV_SHIPMENT_UI_STG",
        "XXSN_ALLOCATION_REDIRECTION_COLL_TBL",
    ):  # increment column is different
        sql = f"""
                    SELECT * FROM {schema_name}.{table_name}
                    WHERE LAST_UPDATED_DATE >=
                                TO_CHAR(CAST(TO_TIMESTAMP('{last_extract_time}',
                                    'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"') AS DATE), 'DD-MON-RR')

                        """
    elif table_name in ora_constants.TIMESTAMP_WATERMARK_COLUMNS:
        watermark_column = ora_constants.TIMESTAMP_WATERMARK_COLUMNS[
            table_name
        ]
        sql = f"""
                    SELECT * FROM {schema_name}.{table_name}
                    WHERE {watermark_column} >=
                            TO_TIMESTAMP('{last_extract_time}', 'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"')
                """
    elif table_name == ora_constants.LINE_STATUS_RELATION:
        sql = f"""
                    SELECT * FROM {schema_name}.{table_name}
                    WHERE {ora_constants.UPDATE_DATE} >=
                            TO_TIMESTAMP('{last_extract_time}', 'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"')
                """
    else:
        sql = f"""
                    SELECT * FROM {schema_name}.{table_name}
                    WHERE LAST_UPDATE_DATE >=
                            TO_TIMESTAMP('{last_extract_time}', 'YYYY-MM-DD"T"HH24:MI:SS.FF6"Z"')
                """

    context.log.info(f"Executing sql {sql}")
    oracle_cursor.execute(sql)
    columns = [col[0] for col in oracle_cursor.description]
    rows = oracle_cursor.fetchall()

    context.log.info(
        f"Successfully read data from Oracle for table {table_name}"
    )
    context.log.info(
        f"Successfully read data from Oracle for table {table_name}"
    )
    return pd.DataFrame(rows, columns=columns)


def compress_dataframe(df: pd.DataFrame) -> io.BytesIO:
    """Convert dataframe to gzipped CSV in memory."""
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    csv_bytes = csv_buffer.getvalue().encode("utf-8")

    gzip_buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=gzip_buffer, mode="wb") as gz:
        gz.write(csv_bytes)
    gzip_buffer.seek(0)
    return gzip_buffer


def upload_to_s3(
    load_ctx: LoadContext,
    df: pd.DataFrame,
    data_set_def: division.PartitionedDataSetDef,
) -> division.PartitionDef:
    """Compress dataframe and upload to S3, returning the partition definition."""
    partition_def = partition_utils.build_partition_def(
        data_set_def, load_ctx.context.partition_key
    )
    gzip_buffer = compress_dataframe(df)
    utils.upload_to_s3(load_ctx.s3_resource, partition_def, gzip_buffer)
    load_ctx.context.log.info(f"Uploaded data to S3 at {partition_def.path}")
    return partition_def


def setup_snowflake_objects(
    load_ctx: LoadContext, table_name: str, data_set_def
) -> None:
    """setting up snowflake objects."""
    load_ctx.context.log.info(
        f"Setting up snowflake ojects for table {table_name}"
    )
    snowflake_client = sn_snowflake.Client(
        load_ctx.context.log,
        load_ctx.s3_resource,
        data_set_def,
        load_ctx.sf_conn,
    )

    snowflake_client.create_table_declare_schema()
    load_ctx.context.log.info(
        f"Setting up snowflake ojects for table {table_name} completed."
    )


def load_to_snowflake(
    load_ctx: LoadContext, table_name: str, data_set_def, partition_def
) -> None:
    """Load partitioned data into Snowflake."""
    load_ctx.context.log.info(
        f"Copying data into Snowflake table {table_name}"
    )
    snowflake_client = sn_snowflake.Client(
        load_ctx.context.log,
        load_ctx.s3_resource,
        data_set_def,
        load_ctx.sf_conn,
    )
    if table_name in ora_constants.RELATIONS_HAVING_PRIMARY_KEY:
        snowflake_client.merge_partitions_into_table([partition_def])
    else:
        snowflake_client.copy_file_into_table(table_name, partition_def)
    load_ctx.context.log.info(f"Copied data into Snowflake table {table_name}")


def process_table(
    load_ctx: LoadContext, extract_cfg: OracleExtractConfig, table_name: str
) -> None:
    """Extract -> upload to S3 -> load to Snowflake for a single table."""
    data_set_def = division.PartitionedDataSetDef(
        ora_constants.ORACLE_ATP, table_name.lower()
    )
    load_ctx.context.log.info(
        f"Setting up snowflake objects for table :{table_name}"
    )
    setup_snowflake_objects(load_ctx, table_name, data_set_def)
    last_extract_time = get_sf_watermark(load_ctx, table_name=table_name)

    df = extract_oracle_incremental_data(
        load_ctx.context,
        extract_cfg.oracle_cursor,
        extract_cfg.oracle_schema,
        table_name,
        # extract_cfg.last_extract_time,
        last_extract_time,
    )

    if df is None or df.empty:
        load_ctx.context.log.warning(
            f"No data returned for table {table_name}"
        )
        return

    load_ctx.context.log.info("DataFrame is not empty")

    load_ctx.context.log.info(
        f"Using dataset {data_set_def.path}.{data_set_def.data_set_name}"
    )

    partition_def = upload_to_s3(load_ctx, df, data_set_def)
    load_to_snowflake(load_ctx, table_name, data_set_def, partition_def)


@dagster.asset(
    compute_kind=constants.S3,
    partitions_def=ora_constants.PARTITIONS_DEF,
)
def load_oracle_tables_into_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    oracle_atp: OracleATPResource,
    oracle_atp_table_name: ResourceParam[str],
):
    """Main ETL: Extract from Oracle, upload to S3, load into Snowflake."""
    context.log.info("Connecting to Oracle ATP database.")
    oracle_conn = None
    sf_conn = None

    try:
        # Oracle
        oracle_conn = oracle_atp.get_connection(
            cast(InitResourceContext, context)
        )
        context.log.info("Successfully connected to Oracle ATP.")
        oracle_cursor = oracle_conn.cursor()

        # Configs
        oracle_schema = cast(str, ora_constants.ORACLE_SCHEMA)

        extract_cfg = OracleExtractConfig(
            oracle_cursor=oracle_cursor,
            oracle_schema=oracle_schema.lower(),
        )

        # Snowflake connection used across tables
        with snowflake.get_connection() as sf_conn:
            load_ctx = LoadContext(
                context=context, s3_resource=s3_resource, sf_conn=sf_conn
            )

            process_table(load_ctx, extract_cfg, oracle_atp_table_name)

    except oracledb.Error as e:
        context.log.error(f"Oracle database error: {e}")
    except Exception as e:  # pylint: disable=broad-exception-caught
        context.log.error(f"Error while executing data pipeline: {e}")
    finally:
        if oracle_conn:
            oracle_conn.close()
