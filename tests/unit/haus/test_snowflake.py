"""Unit tests for sharkninja.haus._snowflake."""

# Tests render the client's SQL through its protected helpers, as is
# conventional for unit tests in this repo.
# pylint: disable=protected-access

import re
from unittest import mock

from sharkninja.haus import _constants, _snowflake


class TestPlanScenariosScripts:
    """The plan scenarios methods run their own scripts on their own table."""

    def test_create_plan_scenarios_table(self) -> None:
        """The create script targets HAUS.PLAN_SCENARIOS."""
        client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())
        with mock.patch.object(
            client, "execute_domain_script"
        ) as mock_execute:
            client.create_plan_scenarios_table()

        script, mapping = mock_execute.call_args[0]
        assert script == "create_plan_scenarios_table"
        assert mapping["table_name"] == _constants.PLAN_SCENARIOS_TABLE
        assert mapping["schema_name"] == _constants.SCHEMA_NAME

    def test_copy_into_plan_scenarios_table(self) -> None:
        """The copy script loads only the given file from the given stage."""
        client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())
        with mock.patch.object(
            client, "execute_domain_script"
        ) as mock_execute:
            client.copy_into_plan_scenarios_table("HAUS.A_STAGE", "run/f.json")

        script, mapping = mock_execute.call_args[0]
        assert script == "copy_into_plan_scenarios_table"
        assert mapping["table_name"] == _constants.PLAN_SCENARIOS_TABLE
        assert mapping["stage_name"] == "HAUS.A_STAGE"
        assert mapping["file_path"] == "run/f.json"


class TestPlanScenariosSql:
    """The SQL scripts render. Their column list matches their SELECT."""

    def test_copy_column_list_matches_select_order(self) -> None:
        """COPY maps each SELECT expression to the column in the same position."""
        sql = self._render(
            "copy_into_plan_scenarios_table",
            {
                "table_name": "HAUS.PLAN_SCENARIOS",
                "stage_name": "HAUS.PLAN_SCENARIOS_STAGE",
                "file_path": "run/plan_scenarios.json",
                "file_format": "HAUS.HAUS_JSON_FORMAT",
            },
        )
        columns = re.search(r"COPY INTO \S+ \((.*?)\)\s*FROM", sql, re.S)
        select = re.search(r"\n\s+SELECT\n(.*?)\n\s+FROM @", sql, re.S)
        assert columns and select
        names = [c.strip() for c in columns.group(1).split(",")]
        expressions = [e.strip() for e in select.group(1).split(",\n")]
        assert names == [
            "country",
            "product_line",
            "optimized_kpi",
            "_retrieved_at",
            "request",
            "json_data",
            "_loaded_at",
        ]
        assert len(expressions) == len(names)
        assert expressions[names.index("json_data")].startswith("$1:scenario")
        assert expressions[names.index("request")].startswith("$1:request")
        assert "@HAUS.PLAN_SCENARIOS_STAGE/run/plan_scenarios.json" in sql

    def test_create_table_has_the_audit_column(self) -> None:
        """The script creates the table idempotently with a NOT NULL _loaded_at."""
        sql = self._render(
            "create_plan_scenarios_table",
            {
                "schema_name": "HAUS",
                "table_name": "HAUS.PLAN_SCENARIOS",
                "file_format": "HAUS.HAUS_JSON_FORMAT",
            },
        )
        assert "CREATE TABLE IF NOT EXISTS HAUS.PLAN_SCENARIOS" in sql
        assert "_loaded_at TIMESTAMP_TZ NOT NULL" in sql

    def _render(self, script: str, mapping: dict[str, str]) -> str:
        client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())
        return client._render_script(client._domain_sql_dir, script, mapping)


class TestPastPerformanceScripts:
    """The past performance methods run their own scripts on their own table."""

    def test_create_and_copy_target_the_past_performance_table(self) -> None:
        """Both scripts target HAUS.PAST_PERFORMANCE and load only the given file."""
        client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())
        with mock.patch.object(
            client, "execute_domain_script"
        ) as mock_execute:
            client.create_past_performance_table()
            client.copy_into_past_performance_table(
                "HAUS.A_STAGE", "run/f.json"
            )

        create, copy = mock_execute.call_args_list
        assert create[0][0] == "create_past_performance_table"
        assert create[0][1]["table_name"] == _constants.PAST_PERFORMANCE_TABLE
        assert copy[0][0] == "copy_into_past_performance_table"
        assert copy[0][1]["table_name"] == _constants.PAST_PERFORMANCE_TABLE
        assert copy[0][1]["stage_name"] == "HAUS.A_STAGE"
        assert copy[0][1]["file_path"] == "run/f.json"

    def test_copy_column_list_matches_select_order(self) -> None:
        """COPY maps each SELECT expression to the column in the same position."""
        client = _snowflake.Client(mock.MagicMock(), mock.MagicMock())
        sql = client._render_script(
            client._domain_sql_dir,
            "copy_into_past_performance_table",
            {
                "table_name": "HAUS.PAST_PERFORMANCE",
                "stage_name": "HAUS.PAST_PERFORMANCE_STAGE",
                "file_path": "run/past_performance.json",
                "file_format": "HAUS.HAUS_JSON_FORMAT",
            },
        )
        columns = re.search(r"COPY INTO \S+ \((.*?)\)\s*FROM", sql, re.S)
        select = re.search(r"\n\s+SELECT\n(.*?)\n\s+FROM @", sql, re.S)
        assert columns and select
        names = [c.strip() for c in columns.group(1).split(",")]
        expressions = [e.strip() for e in select.group(1).split(",\n")]
        assert names == [
            "country",
            "product_line",
            "kpi",
            "_retrieved_at",
            "request",
            "json_data",
            "_loaded_at",
        ]
        assert len(expressions) == len(names)
        assert expressions[names.index("json_data")].startswith(
            "$1:past_performance"
        )
