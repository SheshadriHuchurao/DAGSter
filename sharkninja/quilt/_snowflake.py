"""Snowflake helpers for the Quilt.AI S3 ingestion pipeline."""

import pathlib
import re
from typing import Any, Final, NamedTuple

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME: Final = "sql"
# COPY INTO returns one row per file: file, status, rows_parsed,
# rows_loaded, ..., first_error.
_FILE_INDEX: Final = 0
_STATUS_INDEX: Final = 1
_ROWS_LOADED_INDEX: Final = 3
_FIRST_ERROR_INDEX: Final = 6
_LOADED_STATUS: Final = "LOADED"


class LandingTable(NamedTuple):
    """A landing table, its COPY script and the delivered files that it
    loads."""

    name: str
    copy_script: str
    file_pattern: str


# COPY matches S3 keys. LIST returns full S3 URLs.
# Both enforce <prefix>/<delivery-date>/<folder>/<file>.json.
_DELIVERY_PREFIX: Final = (
    f"(s3://{re.escape(_constants.BUCKET)}/)?"
    f"{re.escape(_constants.S3_PREFIX)}/[^/]+"
)
RUNS: Final = LandingTable(
    _constants.RUNS_TABLE,
    "copy_runs",
    f"{_DELIVERY_PREFIX}/(trends|discourse)/[^/]+[.]json",
)
ANSWERS: Final = LandingTable(
    _constants.ANSWERS_TABLE,
    "copy_answers",
    f"{_DELIVERY_PREFIX}/answers/[^/]+[.]json",
)
COMPONENTS: Final = LandingTable(
    _constants.COMPONENTS_TABLE,
    "copy_components",
    f"{_DELIVERY_PREFIX}/components/[^/]+[.]json",
)
PRODUCT_RESPONSE_POOLS: Final = LandingTable(
    _constants.PRODUCT_RESPONSE_POOLS_TABLE,
    "copy_product_response_pools",
    f"{_DELIVERY_PREFIX}/product-response-pools/[^/]+[.]json",
)
LANDING_TABLES: Final = (RUNS, ANSWERS, COMPONENTS, PRODUCT_RESPONSE_POOLS)


class CopyResult(NamedTuple):
    """What one COPY INTO loaded, and each file it skipped with its first
    error."""

    files_loaded: int
    rows_loaded: int
    failed_files: tuple[tuple[str, str], ...]


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for the Quilt landing tables."""

    def create_tables(self) -> None:
        """Creates the landing tables if absent and refreshes their
        comments."""
        self.execute_domain_script(
            "create_tables",
            {
                "runs_table": _constants.RUNS_TABLE,
                "answers_table": _constants.ANSWERS_TABLE,
                "components_table": _constants.COMPONENTS_TABLE,
                "product_response_pools_table": (
                    _constants.PRODUCT_RESPONSE_POOLS_TABLE
                ),
            },
        )

    def copy_into_table(self, table: LandingTable, run_id: str) -> CopyResult:
        """Appends every staged file for the table that it has not loaded."""
        rows = self.execute_domain_script(
            table.copy_script,
            {
                "table": table.name,
                "stage_name": _constants.DELIVERY_STAGE,
                "pattern": table.file_pattern,
                "run_id": utils.escape_sql_literal(run_id),
            },
        )
        return _copy_result(rows)

    def unrouted_files(self) -> tuple[str, ...]:
        """The staged delivery files that no landing table loads."""
        rows = self.execute_domain_script(
            "list_delivery_stage",
            {"stage_name": _constants.DELIVERY_STAGE},
        )
        names = [str(_values(row)[_FILE_INDEX]) for row in rows]
        return tuple(
            name
            for name in names
            if name.endswith(_constants.DELIVERY_FILE_SUFFIX)
            and not any(
                re.fullmatch(table.file_pattern, name)
                for table in LANDING_TABLES
            )
        )

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME


def _values(row: dict[Any, Any] | tuple[Any, ...]) -> tuple[Any, ...]:
    """The column values of one Snowflake result row."""
    return tuple(row.values()) if isinstance(row, dict) else tuple(row)


def _copy_result(rows: list[dict[Any, Any] | tuple[Any, ...]]) -> CopyResult:
    """The loaded and failed files in the result rows of one COPY INTO."""
    files_loaded = 0
    rows_loaded = 0
    failed_files: list[tuple[str, str]] = []
    for row in rows:
        values = _values(row)
        # A COPY with no new files returns one message column, not file rows.
        if len(values) <= _FIRST_ERROR_INDEX:
            continue
        if str(values[_STATUS_INDEX]).upper() == _LOADED_STATUS:
            files_loaded += 1
            rows_loaded += int(values[_ROWS_LOADED_INDEX])
        else:
            failed_files.append(
                (str(values[_FILE_INDEX]), str(values[_FIRST_ERROR_INDEX]))
            )
    return CopyResult(files_loaded, rows_loaded, tuple(failed_files))
