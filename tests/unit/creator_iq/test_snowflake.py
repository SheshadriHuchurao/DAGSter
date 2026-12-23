"""Unit tests for the CreatorIQ Snowflake helper and its SQL scripts."""

import re
from typing import Any
from unittest import mock

import pytest

from sharkninja.creator_iq import _constants, _snowflake

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.mark.parametrize(
    "table",
    _constants.TABLES + _constants.EGC_TABLES,
    ids=lambda t: t.table,
)
def test_every_script_renders_without_placeholders(
    table: _constants.Table,
) -> None:
    """Each script is filled in for every table, with no field left over."""
    client = _client()

    client.create_table(table)
    client.copy_into_batch(table, "2026-10-22")
    client.merge_and_flag_deleted(table, [])

    for stem, sql in client.rendered.items():
        body = "\n".join(
            line for line in sql.splitlines() if not line.startswith("--")
        )
        assert not re.search(r"\{\w+\}", body), stem


def test_create_table_declares_every_key_column() -> None:
    """Composite keys become NOT NULL key columns."""
    client = _client()

    client.create_table(_constants.CAMPAIGN_ACTIVITY)

    sql = client.rendered["create_table"]
    assert "campaign_id VARCHAR NOT NULL" in sql
    assert "activity_id VARCHAR NOT NULL" in sql
    assert "CREATE TABLE IF NOT EXISTS CREATOR_IQ.CAMPAIGN_ACTIVITY" in sql
    assert "_loaded_at TIMESTAMP_TZ NOT NULL" in sql


def test_egc_tables_land_in_their_own_schema() -> None:
    """The EGC instance never writes into the main instance's schema."""
    client = _client()
    transactions = next(
        t for t in _constants.EGC_TABLES if t.name == "transactions"
    )

    client.create_table(transactions)
    client.copy_into_batch(transactions, "2026-10-22")

    create = client.rendered["create_table"]
    assert "CREATE SCHEMA IF NOT EXISTS CREATOR_IQ_EGC;" in create
    assert "CREATE TABLE IF NOT EXISTS CREATOR_IQ_EGC.TRANSACTIONS" in create
    assert "@CREATOR_IQ_EGC.TRANSACTIONS_STAGE/2026-10-22/" in (
        client.rendered["copy_into_batch"]
    )


def test_copy_reads_the_run_folder_and_returns_counts() -> None:
    """The copy reads one dated folder and reports rows and distinct keys."""
    client = _client()

    counts = client.copy_into_batch(_constants.PAYABLES, "2026-10-22")

    assert counts == _snowflake.BatchCounts(rows=5, keys=4, keyless=1)
    assert "@CREATOR_IQ.PAYABLES_STAGE/2026-10-22/" in (
        client.rendered["copy_into_batch"]
    )


def test_the_batch_is_emptied_before_each_copy() -> None:
    """A reused session keeps the batch table, so it is truncated first."""
    client = _client()

    client.copy_into_batch(_constants.PAYABLES, "2026-10-22")

    assert list(client.rendered)[:3] == [
        "create_batch_table",
        "truncate_batch",
        "copy_into_batch",
    ]
    assert "IF NOT EXISTS" in client.rendered["create_batch_table"]
    assert "TRUNCATE TABLE" in client.rendered["truncate_batch"]


def test_a_json_null_key_never_counts_as_a_key() -> None:
    """A JSON null key must not count, or the zero-key guard could miss it."""
    client = _client()

    client.copy_into_batch(_constants.CAMPAIGN_PUBLISHERS, "2026-10-22")
    client.merge_and_flag_deleted(_constants.CAMPAIGN_PUBLISHERS, [])

    for key in ("_CampaignId", "PublisherId"):
        expression = f'STRIP_NULL_VALUE(json_data:"{key}")::VARCHAR'
        assert expression in client.rendered["count_batch"]
        assert f"{expression} IS NULL" in client.rendered["count_batch"]
        assert expression in client.rendered["merge_into_table"]
    assert '"PublisherId")::VARCHAR' in client.rendered["flag_deleted"]


def test_merge_matches_on_all_key_columns() -> None:
    """A composite key is matched, deduplicated and checked as a whole."""
    client = _client()

    counts = client.merge_and_flag_deleted(_constants.CAMPAIGN_PUBLISHERS, [])

    assert counts == _snowflake.MergeCounts(
        inserted=3, updated=1, flagged_deleted=2
    )
    merge = client.rendered["merge_into_table"]
    assert (
        "target.campaign_id = source.campaign_id AND "
        "target.publisher_id = source.publisher_id"
    ) in merge
    assert 'json_data:"_CampaignId" IS NOT NULL' in merge
    assert 'NOT IS_NULL_VALUE(json_data:"PublisherId")' in merge
    assert "PARTITION BY campaign_id, publisher_id" in merge


def test_incomplete_campaigns_are_not_flagged_deleted() -> None:
    """Rows of a campaign that came back short are left alone."""
    client = _client()

    client.merge_and_flag_deleted(_constants.CAMPAIGN_ACTIVITY, ["12", "7"])

    flag = client.rendered["flag_deleted"]
    assert "AND target.campaign_id NOT IN ('12', '7')" in flag


def test_campaign_scope_rejects_a_table_not_read_per_campaign() -> None:
    """Only per-campaign tables have a campaign_id column."""
    with pytest.raises(ValueError, match="not read per campaign"):
        _snowflake._campaign_scope(_constants.PAYABLES, ["1"])


def test_campaign_scope_rejects_non_numeric_ids() -> None:
    """Only digits reach the SQL text."""
    with pytest.raises(ValueError, match="digits only"):
        _snowflake._campaign_scope(_constants.CAMPAIGN_ACTIVITY, ["1')--"])


def test_a_missing_result_row_fails() -> None:
    """Counts come from the first row, so an empty result is an error."""
    with pytest.raises(RuntimeError, match="Expected a result row"):
        _snowflake._first_row([])


class _RecordingClient(_snowflake.Client):
    """A client that renders scripts and returns canned rows instead."""

    def __init__(self, rows: dict[str, list[tuple[Any, ...]]]) -> None:
        super().__init__(mock.MagicMock(), mock.MagicMock(), _constants.MAIN)
        self.rows = rows
        self.rendered: dict[str, str] = {}

    def execute_domain_script(
        self, file_stem: str, field_mapping: dict[str, str] | None = None
    ) -> list[dict[Any, Any] | tuple[Any, ...]]:
        """Renders the real script and returns the canned rows for it."""
        self.rendered[file_stem] = self._render_script(
            self._domain_sql_dir, file_stem, field_mapping
        )
        return list(self.rows.get(file_stem, []))


def _client() -> _RecordingClient:
    """A client whose count and merge scripts return fixed numbers."""
    return _RecordingClient(
        {
            "count_batch": [(5, 4, 1)],
            "merge_into_table": [(3, 1)],
            "flag_deleted": [(2, 0)],
        }
    )
