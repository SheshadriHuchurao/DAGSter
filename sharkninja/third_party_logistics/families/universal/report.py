"""In this module is how a Universal CSV is read."""

import io
import logging
import pathlib
from typing import Final, Union

import pandas as pd

import dagster
from sharkninja.third_party_logistics.assets import _report_columns
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)

# The deprecated pipeline retries with this when a file is not UTF-8.
_FALLBACK_ENCODING: Final = "windows-1252"


def read_report(
    logger: Union[logging.Logger, dagster.DagsterLogManager],
    file_path: pathlib.Path,
    config: universal_constants.UniversalReportConfig,
) -> pd.DataFrame:
    """One delivered CSV, all text, under the table's column names.

    Blank and NA values become NULL and values are stripped, as the
    deprecated pipeline's pandas read and `TRIM_SPACE` load leave them.
    """
    payload = file_path.read_bytes()
    try:
        data_frame = pd.read_csv(io.BytesIO(payload), dtype=str)
    except UnicodeDecodeError:
        logger.warning(f"`{file_path.name}` is not UTF-8; reading as cp1252")
        data_frame = pd.read_csv(
            io.BytesIO(payload), dtype=str, encoding=_FALLBACK_ENCODING
        )
    data_frame.columns = pd.Index(
        [
            _report_columns.normalize_column_name(str(column).strip())
            for column in data_frame.columns
        ]
    )
    data_frame = data_frame.rename(columns=config.header_renames)
    stripped = data_frame.apply(lambda column: column.str.strip())
    data_frame = stripped.mask(stripped == "")
    logger.info(
        f"Read {len(data_frame)} rows and "
        f"{len(data_frame.columns)} columns from `{file_path.name}`"
    )
    return data_frame
