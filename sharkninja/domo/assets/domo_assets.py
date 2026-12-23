"""Assets for cloning dagster datasets to s3 for loading into snowflake."""

from dataclasses import dataclass

import snowflake.connector
from dagster_aws import s3
from snowflake.connector.cursor import SnowflakeCursor

import dagster
from dagster import EnvVar, asset
from sharkninja.common import alternative_snowflake, dbt, env_id
from sharkninja.domo import _constants
from sharkninja.domo.assets import _common
from sharkninja.domo.assets._schemas import (
    CREATE_BLACK_FRIDAY_POS_DAILY_TABLE,
    CREATE_CARRIER_PICKUP_TABLE,
    CREATE_EMEA_DISTRIBUTOR_SELL_THROUGH_TABLE,
    CREATE_EMEA_POS_FORMATTED_TABLE,
    CREATE_FEDEX_INVOICES_TABLE,
    CREATE_HUB_CIRCANA_TABLE,
    CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE,
    CREATE_SHIPPING_LABEL_TABLE,
    CREATE_US_WEEKLY_STORE_POS_TABLE,
)


@dataclass(frozen=True)
class DomoDatasetConfig:
    """Configuration required to sync a DOMO dataset into Snowflake."""

    dataset_id: str
    stage_name: str
    table_name: str
    create_table_sql: str

    @property
    def s3_prefix(self) -> str:
        """Return the dataset-specific S3 prefix used for staging files."""

        return _common.get_s3_path(self.dataset_id)


HUB_CIRCANA_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.HUB_CIRCANA_DATASET_ID,
    stage_name=_constants.HUB_CIRCANA_STAGE_NAME,
    table_name=_constants.HUB_CIRCANA_TABLE_NAME,
    create_table_sql=CREATE_HUB_CIRCANA_TABLE,
)

EMEA_POS_FORMATTED_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.EMEA_POS_FORMATTED_DATASET_ID,
    stage_name=_constants.EMEA_POS_FORMATTED_STAGE_NAME,
    table_name=_constants.EMEA_POS_FORMATTED_TABLE_NAME,
    create_table_sql=CREATE_EMEA_POS_FORMATTED_TABLE,
)

EMEA_DISTRIBUTOR_SELL_THROUGH_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.EMEA_DISTRIBUTOR_SELL_THROUGH_DATASET_ID,
    stage_name=_constants.EMEA_DISTRIBUTOR_SELL_THROUGH_STAGE_NAME,
    table_name=_constants.EMEA_DISTRIBUTOR_SELL_THROUGH_TABLE_NAME,
    create_table_sql=CREATE_EMEA_DISTRIBUTOR_SELL_THROUGH_TABLE,
)

US_WEEKLY_STORE_POS_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.US_WEEKLY_STORE_POS_DATASET_ID,
    stage_name=_constants.US_WEEKLY_STORE_POS_STAGE_NAME,
    table_name=_constants.US_WEEKLY_STORE_POS_TABLE_NAME,
    create_table_sql=CREATE_US_WEEKLY_STORE_POS_TABLE,
)

FEDEX_INVOICES_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.FEDEX_INVOICES_DATASET_ID,
    stage_name=_constants.FEDEX_INVOICES_STAGE_NAME,
    table_name=_constants.FEDEX_INVOICES_TABLE_NAME,
    create_table_sql=CREATE_FEDEX_INVOICES_TABLE,
)

BLACK_FRIDAY_POS_DAILY_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.BLACK_FRIDAY_POS_DAILY_DATASET_ID,
    stage_name=_constants.BLACK_FRIDAY_POS_DAILY_STAGE_NAME,
    table_name=_constants.BLACK_FRIDAY_POS_DAILY_TABLE_NAME,
    create_table_sql=CREATE_BLACK_FRIDAY_POS_DAILY_TABLE,
)

NARVAR_HISTORICAL_SHIPMENT_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.NARVAR_HISTORICAL_SHIPMENT_DATASET_ID,
    stage_name=_constants.NARVAR_HISTORICAL_SHIPMENT_STAGE_NAME,
    table_name=_constants.NARVAR_HISTORICAL_SHIPMENT_TABLE_NAME,
    create_table_sql=CREATE_NARVAR_HISTORICAL_SHIPMENT_TABLE,
)

SHIPPING_LABEL_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.SHIPPING_LABEL_DATASET_ID,
    stage_name=_constants.SHIPPING_LABEL_STAGE_NAME,
    table_name=_constants.SHIPPING_LABEL_TABLE_NAME,
    create_table_sql=CREATE_SHIPPING_LABEL_TABLE,
)

CARRIER_PICKUP_CONFIG = DomoDatasetConfig(
    dataset_id=_constants.CARRIER_PICKUP_DATASET_ID,
    stage_name=_constants.CARRIER_PICKUP_STAGE_NAME,
    table_name=_constants.CARRIER_PICKUP_TABLE_NAME,
    create_table_sql=CREATE_CARRIER_PICKUP_TABLE,
)


def create_domo_stage_sql(stage_name: str) -> str:
    """Generate SQL to create a dataset-specific Snowflake stage."""
    return f"""
CREATE OR REPLACE STAGE {stage_name}
    URL = 's3://{{bucket}}'
    CREDENTIALS = (
        AWS_KEY_ID = '{{aws_key_id}}'
        AWS_SECRET_KEY = '{{aws_secret_key}}'
    )
"""


def create_copy_into_sql(stage_name: str) -> str:
    """Generate SQL to copy data from a dataset-specific stage."""
    return f"""
COPY INTO {{table_name}}
    FROM @{stage_name}
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    PURGE = TRUE
    FILE_FORMAT = (
        PARSE_HEADER = TRUE,
        TYPE = CSV,
        FIELD_DELIMITER = ',',
        FIELD_OPTIONALLY_ENCLOSED_BY = '"',
        ESCAPE_UNENCLOSED_FIELD = NONE,
        SKIP_BLANK_LINES = TRUE,
        ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    )
"""


def get_snowflake_connection() -> snowflake.connector.SnowflakeConnection:
    """Create and return a Snowflake connection.

    Uses key-pair authentication in all environments.
    """
    authentication = alternative_snowflake.get_authentication_arguments()
    connection_args = {
        "user": EnvVar("SNOWFLAKE_USER").get_value(),
        "account": EnvVar("SNOWFLAKE_ACCOUNT").get_value(),
        "database": EnvVar("SNOWFLAKE_DATABASE").get_value(),
        "schema": EnvVar("SSNA_DOMO_INGEST_SCHEMA").get_value(),
        **authentication,
    }
    return snowflake.connector.connect(**connection_args)


def setup_snowflake_env(
    cursor: SnowflakeCursor, context: dagster.AssetExecutionContext
) -> None:
    """Set up the Snowflake environment (database, schema, warehouse)."""
    database = EnvVar("SNOWFLAKE_DATABASE").get_value()
    schema = EnvVar("SSNA_DOMO_INGEST_SCHEMA").get_value()

    cursor.execute("SELECT CURRENT_ROLE()")
    fetch_result = cursor.fetchone()
    current_role = (
        fetch_result[0]
        if fetch_result is not None and isinstance(fetch_result, (tuple, list))
        else None
    )
    context.log.info(f"Current Snowflake role: {current_role}")

    cursor.execute(f"USE DATABASE {database}")
    cursor.execute("CREATE SCHEMA IF NOT EXISTS " f"{schema}")
    cursor.execute(f"USE SCHEMA {schema}")
    cursor.execute("USE WAREHOUSE DATA_ENG_LARGE")


def create_stage(
    cursor: SnowflakeCursor,
    dataset: DomoDatasetConfig,
    aws_key_id: str,
    aws_secret_key: str,
    context: dagster.AssetExecutionContext,
) -> None:
    """Create a dataset-specific Snowflake stage for data loading."""

    aws_bucket_path: str = f"{_constants.BUCKET}/{dataset.s3_prefix}"
    context.log.info(
        f"Creating stage {dataset.stage_name} pointing to s3://{aws_bucket_path}"
    )
    stage_sql = create_domo_stage_sql(dataset.stage_name)
    cursor.execute(
        stage_sql.format(
            bucket=aws_bucket_path,
            aws_key_id=aws_key_id,
            aws_secret_key=aws_secret_key,
        )
    )
    context.log.info(f"Stage {dataset.stage_name} created successfully.")

    # List files in the stage to help with debugging
    try:
        context.log.info(f"Listing files in stage {dataset.stage_name}...")
        cursor.execute(f"LIST @{dataset.stage_name}")
        files = cursor.fetchall()
        context.log.info(f"Found {len(files)} file(s) in stage:")
    except (
        snowflake.connector.errors.ProgrammingError,
        snowflake.connector.errors.DatabaseError,
    ) as list_exc:
        context.log.warning(f"Could not list stage files: {str(list_exc)}")


def create_table_and_load_data(
    cursor: SnowflakeCursor,
    dataset: DomoDatasetConfig,
    context: dagster.AssetExecutionContext,
) -> None:
    """Create the destination table and load staged data from S3."""

    context.log.info(f"Creating table {dataset.table_name}...")
    cursor.execute(
        dataset.create_table_sql.format(table_name=dataset.table_name)
    )
    context.log.info(f"Table {dataset.table_name} created successfully.")

    context.log.info(f"Loading data from stage {dataset.stage_name}...")
    copy_sql = create_copy_into_sql(dataset.stage_name)
    context.log.info(
        f"Executing COPY INTO SQL:\n{copy_sql.format(table_name=dataset.table_name)}"
    )

    try:
        cursor.execute(copy_sql.format(table_name=dataset.table_name))
        context.log.info(
            f"Data loaded successfully into {dataset.table_name}."
        )
    except (
        snowflake.connector.errors.ProgrammingError,
        snowflake.connector.errors.DatabaseError,
    ) as exc:
        context.log.error(f"ERROR during COPY INTO: {str(exc)}")
        # Try to get more details about which files failed
        try:
            cursor.execute("SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))")
            results = cursor.fetchall()
            if results:
                context.log.info("COPY INTO results:")
                for row in results:
                    context.log.info(f"  {row}")
        except (
            snowflake.connector.errors.ProgrammingError,
            snowflake.connector.errors.DatabaseError,
        ) as detail_exc:
            context.log.warning(
                f"Could not fetch COPY INTO details: {str(detail_exc)}"
            )
        raise


def sync_domo_dataset_to_snowflake(
    dataset: DomoDatasetConfig,
    s3_resource: s3.S3Resource,
    context: dagster.AssetExecutionContext,
) -> None:
    """Load a DOMO dataset into Snowflake using the provided configuration."""

    conn = get_snowflake_connection()
    cursor = conn.cursor()
    aws_access_key_id_optional = s3_resource.aws_access_key_id
    aws_secret_access_key_optional = s3_resource.aws_secret_access_key
    if (
        aws_access_key_id_optional is None
        or aws_secret_access_key_optional is None
    ):
        raise ValueError("S3 resource is missing AWS credentials.")

    aws_access_key_id = aws_access_key_id_optional
    aws_secret_access_key = aws_secret_access_key_optional
    try:
        setup_snowflake_env(cursor, context)
        create_stage(
            cursor,
            dataset,
            aws_access_key_id,
            aws_secret_access_key,
            context,
        )
        create_table_and_load_data(cursor, dataset, context)
        conn.commit()
        context.log.info(
            f"Data loaded successfully into {dataset.table_name}!"
        )
    except (
        snowflake.connector.errors.ProgrammingError,
        snowflake.connector.errors.DatabaseError,
        ValueError,
    ) as exc:
        conn.rollback()
        raise RuntimeError(
            "Failed to load data for dataset "
            f"{dataset.dataset_id}: {str(exc)}"
        ) from exc
    finally:
        cursor.close()
        conn.close()


@asset()
def get_hub_circana_data_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load Circana Hub data from DOMO into Snowflake.

    Dataset link: https://sharkninja.domo.com/datasources/
    b8e5e0f6-5c43-48b9-af2c-73822eaf6dd6/details/data/schema
    """
    _common.get_data_domo(new_s3_resource, HUB_CIRCANA_CONFIG.dataset_id)

    sync_domo_dataset_to_snowflake(
        HUB_CIRCANA_CONFIG, new_s3_resource, context
    )


@asset(tags={"jsm_alert_level": "normal"})
def get_emea_pos_formatted_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load EMEA POS formatted data from DOMO into Snowflake."""
    _common.get_data_domo(
        new_s3_resource, EMEA_POS_FORMATTED_CONFIG.dataset_id
    )

    sync_domo_dataset_to_snowflake(
        EMEA_POS_FORMATTED_CONFIG, new_s3_resource, context
    )


@asset(tags={"jsm_alert_level": "normal"})
def get_emea_distributor_sell_through_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load EMEA distributor sell through data from DOMO into Snowflake."""
    _common.get_data_domo(
        new_s3_resource, EMEA_DISTRIBUTOR_SELL_THROUGH_CONFIG.dataset_id
    )

    sync_domo_dataset_to_snowflake(
        EMEA_DISTRIBUTOR_SELL_THROUGH_CONFIG, new_s3_resource, context
    )


@asset(tags={"jsm_alert_level": "normal"})
def get_us_weekly_store_pos_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load US Weekly Store POS data from DOMO into Snowflake.

    This dataset contains weekly store-level point-of-sale data for US retailers,
    including sales and return information by item, store location, and time period.

    Dataset link: https://sharkninja.domo.com/datasources/
    5a25e257-3382-4bba-89f1-97965ca183a0/details/data/table
    """
    _common.get_data_domo(
        new_s3_resource, US_WEEKLY_STORE_POS_CONFIG.dataset_id
    )

    sync_domo_dataset_to_snowflake(
        US_WEEKLY_STORE_POS_CONFIG, new_s3_resource, context
    )


@asset(tags={"jsm_alert_level": "normal"})
def get_fedex_invoices_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load FedEx Invoices data from DOMO into Snowflake.

    This dataset contains FedEx shipping invoice data including tracking information,
    charges, addresses, and delivery details. GDPM-5318.

    Dataset link: https://sharkninja.domo.com/datasources/
    cf0341e6-6977-4981-9162-d0f13fbd2e74/details/data/table
    """
    _common.get_data_domo(new_s3_resource, FEDEX_INVOICES_CONFIG.dataset_id)

    sync_domo_dataset_to_snowflake(
        FEDEX_INVOICES_CONFIG, new_s3_resource, context
    )


@dagster.asset(
    deps=[get_hub_circana_data_domo], tags={"jsm_alert_level": "normal"}
)
def dbt_ssna_domo_refresh_trigger(
    context: dagster.AssetExecutionContext,
) -> None:
    """Triggers the DBT refresh job after the Snowflake table is updated."""
    # prod job id: 869819
    # do nothing job id: 869822
    if env_id.environment == env_id.Environment.PROD:
        job_id = "869819"
    elif env_id.environment == env_id.Environment.STG:
        job_id = "869825"
    else:
        job_id = "869822"
    dbt.trigger_dbt_job_run(context, job_id)


@asset(tags={"jsm_alert_level": "normal"})
def get_black_friday_daily_pos_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load Black Friday daily Store POS data from DOMO into Snowflake.

    This dataset contains daily store-level point-of-sale data for US retailers,
    including sales and return information by item, retailer, dates.

    Dataset link: https://sharkninja.domo.com/datasources/
    e643be8e-a7d5-44f2-ae6c-81e1a6de052c/details/data/table
    """
    _common.get_data_domo(
        new_s3_resource, BLACK_FRIDAY_POS_DAILY_CONFIG.dataset_id
    )

    sync_domo_dataset_to_snowflake(
        BLACK_FRIDAY_POS_DAILY_CONFIG, new_s3_resource, context
    )

    get_table_row_count_metadata(BLACK_FRIDAY_POS_DAILY_CONFIG, context)


def get_table_row_count_metadata(
    dataset_config: DomoDatasetConfig, context: dagster.AssetExecutionContext
) -> None:
    """Get row count for a table and add it to the asset execution context metadata."""
    conn = get_snowflake_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"USE DATABASE {EnvVar('SNOWFLAKE_DATABASE').get_value()}"
        )
        cursor.execute(
            f"USE SCHEMA {EnvVar('SSNA_DOMO_INGEST_SCHEMA').get_value()}"
        )
        cursor.execute(f"SELECT COUNT(*) FROM {dataset_config.table_name}")
        result = cursor.fetchone()
        total_records = result[0] if result else 0
    finally:
        cursor.close()
        conn.close()

    context.add_output_metadata(
        {
            "total_records": total_records,
            "table_name": dataset_config.table_name,
            "schema": EnvVar("SSNA_DOMO_INGEST_SCHEMA").get_value(),
        }
    )


@asset(tags={"jsm_alert_level": "normal"})
def get_narvar_historical_shipment(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load Historical Narvar shipment data from DOMO into Snowflake.

    One time load. Dataset link:
    https://sharkninja.domo.com/datasources/7b818c6e-37e5-462a-9b5d-20dee4d769a5/details/data/table
    """
    _common.get_data_domo(
        new_s3_resource, NARVAR_HISTORICAL_SHIPMENT_CONFIG.dataset_id
    )

    sync_domo_dataset_to_snowflake(
        NARVAR_HISTORICAL_SHIPMENT_CONFIG, new_s3_resource, context
    )

    get_table_row_count_metadata(NARVAR_HISTORICAL_SHIPMENT_CONFIG, context)


@asset(tags={"jsm_alert_level": "normal"})
def get_shipping_label_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load Shipping Label (Narvar Carrier Manifest Recursive) data from DOMO into Snowflake.

    This dataset contains carrier manifest data including tracking information,
    order details, and shipment event statuses. GDPM-5748.

    Dataset link: https://sharkninja.domo.com/datasources/
    0d5ccdd0-ed67-4f13-8688-5b1beabf36f6/details/data/table
    """
    _common.get_data_domo(new_s3_resource, SHIPPING_LABEL_CONFIG.dataset_id)

    sync_domo_dataset_to_snowflake(
        SHIPPING_LABEL_CONFIG, new_s3_resource, context
    )

    get_table_row_count_metadata(SHIPPING_LABEL_CONFIG, context)


@asset(tags={"jsm_alert_level": "normal"})
def get_carrier_pickup_domo(
    context: dagster.AssetExecutionContext, new_s3_resource: s3.S3Resource
) -> None:
    """Load Carrier Pickup (Narvar Carrier Pickup Recursive) data from DOMO into Snowflake.

    This dataset contains carrier pickup data including tracking information,
    order details, and pickup event statuses. GDPM-5748.

    Dataset link: https://sharkninja.domo.com/datasources/
    b78d08b5-61b0-4b4e-90d7-e0d686d20f1d/details/data/table
    """
    _common.get_data_domo(new_s3_resource, CARRIER_PICKUP_CONFIG.dataset_id)

    sync_domo_dataset_to_snowflake(
        CARRIER_PICKUP_CONFIG, new_s3_resource, context
    )

    get_table_row_count_metadata(CARRIER_PICKUP_CONFIG, context)
