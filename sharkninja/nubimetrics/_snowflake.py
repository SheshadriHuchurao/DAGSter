"""Snowflake helper for Nubimetrics: a BaseClient subclass running the
domain's SQL scripts."""

import logging
import pathlib
import threading
from typing import Any

import snowflake.connector.connection

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for Nubimetrics categories and listings."""

    # Run ids whose DDL script has already run IN THIS PROCESS. Class-level so
    # several Clients built in one process share it, and keyed by run so a
    # long-lived process cannot carry the answer from one run into the next.
    #
    # Deliberately process-local, and therefore only an optimisation - see
    # create_tables for why it cannot be a correctness guarantee, and why that
    # is fine.
    _runs_with_tables: set[str] = set()
    # The set is mutated by every Snowflake step. Steps are separate processes
    # under the default executor, but an in-process executor can run them
    # concurrently in threads, where check-then-add would let two callers both
    # pass before either recorded itself.
    _tables_lock = threading.Lock()

    def __init__(
        self,
        logger: logging.Logger,
        connection: snowflake.connector.connection.SnowflakeConnection,
    ) -> None:
        super().__init__(logger, connection)

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    @classmethod
    def forget_ensured_tables(cls) -> None:
        """A cleared record of which runs have already ensured the tables.

        Public because the tests need it between cases and reaching for the
        class attribute directly would mean suppressing protected-access.
        """
        cls._runs_with_tables.clear()

    def create_tables(self, run_id: str) -> None:
        """The schema, JSON file format and both tables, created if absent.

        Correctness rests on the script itself: every statement is CREATE ...
        IF NOT EXISTS or COMMENT ON, so running it ten times concurrently is
        safe. The guard below is only an optimisation, and a narrow one.

        Under the default multiprocess executor every step starts with an
        empty set, so the guard never fires there and each step issues the
        script; that is acceptable because the statements are idempotent, and a
        dedicated upstream DDL asset would serialise all five markets behind one
        node. The guard earns its keep under an in-process executor, where
        several Clients share one interpreter. Keyed by run id rather than a
        bare flag because the process outlives the run, and a table dropped
        between two local runs must still be recreated.
        """
        # The lock spans the whole body, not just the check. Claiming the run
        # id up front would mark it done even if the script then failed, so a
        # retry would skip the DDL and fail later on a missing table; claiming
        # only afterwards would let two threads both find the set empty and
        # both issue the script. Holding it throughout gives neither: in-process
        # callers serialise here, which is where they would have serialised on
        # Snowflake's own metadata locks anyway.
        with Client._tables_lock:
            if run_id in self._runs_with_tables:
                self._logger.debug(
                    f"Nubimetrics tables already ensured in run {run_id}; "
                    f"skipping the DDL script."
                )
                return

            # The common helper owns schema creation, per AGENTS.md. It also
            # issues USE SCHEMA, which the domain script never did.
            self.create_and_set_schema()
            mapping = {
                "file_format": _constants.JSON_FILE_FORMAT,
                "categories_table": _constants.CATEGORIES_TABLE,
                "sales_listings_table": _constants.SALES_LISTINGS_TABLE,
            }
            self.execute_domain_script("create_tables", mapping)
            self._logger.info(
                f"Ensured Nubimetrics schema {_constants.SCHEMA_NAME}, file "
                f"format {_constants.JSON_FILE_FORMAT} and tables "
                f"{_constants.CATEGORIES_TABLE}, "
                f"{_constants.SALES_LISTINGS_TABLE} exist"
            )
            Client._runs_with_tables.add(run_id)

    def copy_categories_into_table(
        self, stage_name: str, file_path: str
    ) -> None:
        """One site's staged entitlement snapshot, appended to Snowflake."""
        mapping = {
            "categories_table": _constants.CATEGORIES_TABLE,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "copy_categories_into_table", mapping
        )
        self._log_load(
            f"Appended staged file {file_path} into "
            f"{_constants.CATEGORIES_TABLE}",
            responses,
        )

    def merge_sales_listings_into_table(
        self, stage_name: str, file_path: str, site_id: str
    ) -> None:
        """One site's staged listings, merged into Snowflake.

        Keyed on (site_id, category_id, report_month, listing_id), so
        re-running an open month replaces its rows.

        The load buffer is named per market so a name appearing in a log or an
        error identifies which market's load produced it.
        """
        load_buffer_table = _constants.sales_listings_load_buffer_table(
            site_id
        )
        mapping = {
            "sales_listings_table": _constants.SALES_LISTINGS_TABLE,
            "load_buffer_table": load_buffer_table,
            "stage_name": stage_name,
            "file_path": file_path,
            "file_format": _constants.JSON_FILE_FORMAT,
        }
        responses = self.execute_domain_script(
            "merge_sales_listings_into_table", mapping
        )
        self._log_load(
            f"Merged staged file {file_path} into "
            f"{_constants.SALES_LISTINGS_TABLE} via {load_buffer_table}",
            responses,
        )

    def _log_load(self, summary: str, responses: list[Any]) -> None:
        """A load summary in the log, with the row counts Snowflake reported.

        One INFO line naming the database, schema and table written to and the
        rows that moved, so a completed load is auditable from the log alone
        rather than by querying the table afterwards.

        Response rows are redacted before logging: their shape is not under
        our control and the COPY statements carry stage credentials.
        """
        self._logger.info(
            f"{summary} in {self._load_target()} - "
            f"{_describe_row_counts(responses)}"
        )
        for response in responses:
            self._logger.debug(
                f"Snowflake response: "
                f"{utils.redact_aws_credentials(str(response))}"
            )

    def _load_target(self) -> str:
        """The database and schema being written to, for traceable logs.

        The database comes from the environment, so it differs between a
        branch deployment and production and cannot be inferred from the log's
        other fields.
        """
        database = self._connection.database or "<database unset>"
        return f"{database}.{self._schema_name}"


_MERGE_COUNT_COLUMNS = 2
_COPY_ROWS_LOADED_INDEX = 3


def _describe_row_counts(responses: list[Any]) -> str:
    """The rows that moved, labelled where the response shape is recognized.

    Both load scripts end with the statement that moves the rows - the COPY
    for categories, the MERGE for listings - so the final response row carries
    the counts. The connector's row shape is not under our control, so it is
    checked rather than assumed: an unrecognized row is reported whole instead
    of being mislabelled with a number that means something else.
    """
    if not responses:
        return "Snowflake returned no result rows, so no count is available"

    last = responses[-1]
    if isinstance(last, dict):
        labelled = {
            key: value
            for key, value in last.items()
            if "row" in str(key).lower()
        }
        if labelled:
            return ", ".join(
                f"{key}={value}" for key, value in labelled.items()
            )
    elif isinstance(last, tuple):
        if len(last) == _MERGE_COUNT_COLUMNS and all(
            isinstance(value, int) for value in last
        ):
            return f"{last[0]} row(s) inserted, {last[1]} row(s) updated"
        if len(last) > _COPY_ROWS_LOADED_INDEX and isinstance(
            last[_COPY_ROWS_LOADED_INDEX], int
        ):
            return f"{last[_COPY_ROWS_LOADED_INDEX]} row(s) loaded"

    return (
        f"Snowflake reported "
        f"{utils.redact_aws_credentials(str(last))}, whose shape this module "
        f"does not recognize as a row count"
    )
