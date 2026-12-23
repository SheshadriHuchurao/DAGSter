"""Constants for migrated New Horizon monthly ingestion configuration."""

import os
from typing import Any, Final

S3_FOLDER: Final = os.getenv(
    "NEW_HORIZON_MONTHLY_S3_FOLDER", "new_horizon_monthly/"
)
S3_DIRECTORY = "data/new_horizon_monthly/"
SNOWFLAKE_SCHEMA = "NEW_HORIZONS"

NH_001_ITEMFILE_ABC_SOURCE_JOB = "NH_001_ITEMFILE_ABC"
NH_PROJECT_CODE_BY_SKU_SOURCE_JOB = "NH_PROJECT_CODE_BY_SKU"

NH_001_ITEMFILE_ABC_FILE_PATH = (
    "/NewHorizons/NewHorizons/Export_from_NH/nh_001_itemfile_abc.csv"
)
NH_PROJECT_CODE_BY_SKU_FILE_PATH = (
    "/NewHorizons/NewHorizons/Export_from_NH/nh_project_code_by_sku.csv"
)

CONFIG_MAPPINGS_BY_SOURCE_JOB: dict[str, list[dict[str, Any]]] = {
    NH_PROJECT_CODE_BY_SKU_SOURCE_JOB: [
        {
            "source_job": NH_PROJECT_CODE_BY_SKU_SOURCE_JOB,
            "s3_filename": NH_PROJECT_CODE_BY_SKU_SOURCE_JOB,
            "snowflake_schema": SNOWFLAKE_SCHEMA,
            "snowflake_table": NH_PROJECT_CODE_BY_SKU_SOURCE_JOB,
            "ingest_method": "append",
            "join_columns": [""],
            "update_columns": ["INGEST_TIMESTAMP", "INGEST_JOB"],
        }
    ],
    NH_001_ITEMFILE_ABC_SOURCE_JOB: [
        {
            "source_job": NH_001_ITEMFILE_ABC_SOURCE_JOB,
            "s3_filename": NH_001_ITEMFILE_ABC_SOURCE_JOB,
            "snowflake_schema": SNOWFLAKE_SCHEMA,
            "snowflake_table": NH_001_ITEMFILE_ABC_SOURCE_JOB,
            "ingest_method": "append",
            "join_columns": [""],
            "update_columns": ["INGEST_TIMESTAMP", "INGEST_JOB"],
        }
    ],
}
