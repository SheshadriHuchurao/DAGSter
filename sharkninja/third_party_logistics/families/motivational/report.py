"""In this module is how a Motivational CSV is read."""

import logging
import pathlib
from typing import Union

import pandas as pd

import dagster
from sharkninja.third_party_logistics.assets import _report_columns
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)


def read_report(
    logger: Union[logging.Logger, dagster.DagsterLogManager],
    file_path: pathlib.Path,
    config: motivational_constants.MotivationalReportConfig,
) -> pd.DataFrame:
    """One delivered CSV, all text, under the table's column names."""
    data_frame = pd.read_csv(
        file_path,
        dtype=str,
        # Stops a row wider than the header shifting every value left.
        index_col=False,
        # An empty field stays an empty string, as the deprecated table has.
        keep_default_na=False,
    )
    data_frame.columns = pd.Index(
        [
            _report_columns.normalize_column_name(str(column))
            for column in data_frame.columns
        ]
    )
    data_frame = data_frame.rename(columns=config.header_renames)
    logger.info(
        f"Read {len(data_frame)} rows and "
        f"{len(data_frame.columns)} columns from `{file_path.name}`"
    )
    return data_frame
