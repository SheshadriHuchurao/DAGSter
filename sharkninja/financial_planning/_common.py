"""This module contains code shared across this package."""

from pathlib import Path

import pandas as pd

import dagster

financial_planning_partitions_def = dagster.DynamicPartitionsDefinition(
    name="timestamps"
)


def convert_excel_to_gzip(
    context: dagster.AssetExecutionContext, source_path: Path, sheet_name: str
) -> Path:
    """Common function to convert Excel to gzipped CSV and return path."""
    df = pd.read_excel(source_path, sheet_name=sheet_name)
    csv_path = source_path.with_suffix(".csv.gz")
    df.to_csv(csv_path, index=False, compression="gzip")
    context.log.info(f"Converted {source_path.name} to {csv_path.name}")
    return csv_path
