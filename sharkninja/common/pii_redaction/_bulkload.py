"""Staging bulk-load helper (leaf module — no intra-package imports).

Single source of the ``write_pandas`` staging-load contract shared by
``snowflake_io.write_batch`` and ``cache``. Kept in its own leaf module so both
importers depend on it without forming a cache <-> snowflake_io import cycle.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from snowflake.connector import pandas_tools


def write_frame(connection: Any, frame: "pd.DataFrame", staging: str) -> None:
    """Bulk-loads ``frame`` into an existing ``staging`` table via write_pandas.

    The unquoted staging DDL normalizes the name to UPPER CASE, so the
    write_pandas identifiers must be upper-cased too or a lower-case
    SNOWFLAKE_DATABASE / target_override COPYs into a non-existent table.
    """
    database, schema, table = (part.upper() for part in staging.split("."))
    success, _chunks, nrows, _output = pandas_tools.write_pandas(
        connection,
        frame,
        table_name=table,
        database=database,
        schema=schema,
        quote_identifiers=True,
    )
    if not success:
        raise RuntimeError(f"write_pandas reported failure loading {staging}")
    if nrows != len(frame):
        raise RuntimeError(
            f"write_pandas loaded {nrows} of {len(frame)} rows into {staging}"
        )
