"""Snowflake client for the Northbeam orders export."""

import datetime
import pathlib
from typing import IO, Final

from sharkninja.common import snowflake
from sharkninja.northbeam import _constants

_SQL_DIRECTORY: Final = pathlib.Path(__file__).parent / "sql"


class Client(snowflake.BaseClient):
    """Reads the Northbeam share. The export creates no Snowflake objects."""

    @property
    def _schema_name(self) -> str:
        return str(_constants.DOMAIN)

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return _SQL_DIRECTORY

    def stream_orders(
        self,
        spool: IO[bytes],
        modified_after: datetime.datetime,
        max_orders: int | None = None,
    ) -> snowflake.SpooledRows:
        """Changed orders with their modified_at, all in the spool before the
        first batch. Only a parsed timestamp and an int go into the SQL."""
        return self.stream_domain_query(
            _constants.ORDERS_QUERY,
            {
                "source_table": _constants.SOURCE_TABLE,
                "modified_after": modified_after.astimezone(
                    datetime.UTC
                ).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "history_start_date": _constants.HISTORY_START_DATE,
                "timezone": _constants.TIMEZONE,
                # Snowflake reads LIMIT NULL as no limit.
                "max_orders": (
                    "NULL" if max_orders is None else str(int(max_orders))
                ),
            },
            batch_size=_constants.ORDERS_PER_REQUEST,
            spool=spool,
        )
