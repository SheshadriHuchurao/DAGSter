"""Monthly-only method differences for migrated_new_horizon_monthly assets."""

import copy
import os
from typing import Any

import pandas as pd

from sharkninja.migrated_new_horizon_monthly import base, constants


def load_config_with_snowflake_database(
    source_job: str,
    logger: Any,
) -> tuple[list[dict[str, Any]], str]:
    """Loads monthly config mappings from constants and applies database."""
    logger.info(f"Loading config mappings from constants for {source_job}")
    config_mappings = copy.deepcopy(
        constants.CONFIG_MAPPINGS_BY_SOURCE_JOB.get(source_job)
    )
    if config_mappings is None:
        raise ValueError(
            f"No config mapping found for source job {source_job}"
        )
    snowflake_db = os.getenv("SNOWFLAKE_DATABASE", "DATA_LAKE_TEST")
    logger.info(
        f"Resolved Snowflake database: {snowflake_db}. "
        f"Applying to {len(config_mappings)} mappings."
    )
    for mapping in config_mappings:
        mapping["snowflake_database"] = snowflake_db
    return config_mappings, constants.S3_FOLDER


def prepare_itemfile_dataframe(df: pd.DataFrame, logger: Any) -> pd.DataFrame:
    """Prepares ITEMFILE dataframe with numeric-column prefixing."""
    return base.normalize_dataframe_columns(
        df, logger, prefix_numeric_columns=True
    )


def prepare_project_code_dataframe(
    df: pd.DataFrame, logger: Any
) -> pd.DataFrame:
    """Prepares PROJECT_CODE dataframe with standard normalization."""
    return base.normalize_dataframe_columns(df, logger)
