"""Snowflake helper for the OpenAI Ads insights pipeline."""

import datetime
import pathlib
from typing import Optional, cast

from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils

from . import _constants

_SQL_DIR_NAME = "sql"


class Client(sn_snowflake.BaseClient):
    """Snowflake helpers for OpenAI Ads insights."""

    @property
    def _schema_name(self) -> str:
        return _constants.SCHEMA_NAME

    @property
    def _domain_sql_dir(self) -> pathlib.Path:
        return pathlib.Path(__file__).parent / _SQL_DIR_NAME

    def create_tables(self, table_name: str) -> None:
        """Creates the schema, an insights table and the file format if absent."""
        self.execute_domain_script(
            "create_tables",
            {
                "schema_name": _constants.SCHEMA_NAME,
                "table_name": table_name,
                "file_format": _constants.JSON_FILE_FORMAT,
            },
        )

    def loaded_ad_account_ids(self, table_name: str) -> list[str]:
        """The sorted ids of the ad accounts that have rows in the table."""
        rows = self.execute_domain_script(
            "select_loaded_ad_account_ids", {"table_name": table_name}
        )
        return [str(row[0]) for row in rows]

    def latest_report_date(
        self, table_name: str, ad_account_id: str
    ) -> Optional[datetime.date]:
        """The newest report date loaded for the account, or None if none."""
        rows = self.execute_domain_script(
            "select_latest_report_date",
            {
                "table_name": table_name,
                "ad_account_id": utils.escape_sql_literal(ad_account_id),
            },
        )
        return cast(Optional[datetime.date], rows[0][0])

    def count_staged_rows(self, stage_name: str, file_path: str) -> int:
        """The number of insight rows Snowflake reads from one staged file."""
        rows = self.execute_domain_script(
            "count_staged_rows",
            {
                "stage_name": stage_name,
                "file_path": file_path,
                "file_format": _constants.JSON_FILE_FORMAT,
            },
        )
        return int(rows[0][0])

    def merge_ad_insights(
        self,
        table_name: str,
        stage_name: str,
        file_path: str,
        retrieved_at: datetime.datetime,
    ) -> tuple[int, int]:
        """Upserts one staged insights file. Returns (inserted, updated).

        It skips rows that have a newer read than ``retrieved_at``.
        """
        rows = self.execute_domain_script(
            "merge_ad_insights",
            {
                "table_name": table_name,
                "stage_name": stage_name,
                "file_path": file_path,
                "file_format": _constants.JSON_FILE_FORMAT,
                "retrieved_at": retrieved_at.isoformat(),
            },
        )
        inserted, updated = rows[0]
        return int(inserted), int(updated)
