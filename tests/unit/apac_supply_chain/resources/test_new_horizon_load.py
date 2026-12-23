"""Unit tests for new_horizon_load stage module."""

# pylint: disable=duplicate-code

import importlib
import io
import sys
import types
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest


def _stub_dagster_and_common_constants(monkeypatch):
    fake_dagster = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_common_constants = types.ModuleType("sharkninja.common.constants")
    fake_common_constants.BUCKET = "unit-test-bucket"
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.common.constants",
        fake_common_constants,
    )

    fake_common = types.ModuleType("sharkninja.common")
    fake_common.constants = fake_common_constants
    monkeypatch.setitem(sys.modules, "sharkninja.common", fake_common)


def _stub_resource_utils(monkeypatch):
    fake_utils = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.utils"
    )
    fake_utils.get_s3_csv_files_with_timestamps = MagicMock()
    fake_utils.set_database_and_schema = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.utils",
        fake_utils,
    )


def _load_module(monkeypatch):
    _stub_dagster_and_common_constants(monkeypatch)
    _stub_resource_utils(monkeypatch)

    fake_constants = types.ModuleType("sharkninja.apac_supply_chain.constants")
    fake_constants.APAC_SNOWFLAKE_DATABASE = "DB"
    fake_constants.APAC_SNOWFLAKE_SCHEMA = "SCHEMA"
    fake_constants.NH_SKIP_HEADER_FILE_FORMAT = "NH_FMT"
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.constants",
        fake_constants,
    )

    fake_etl = types.ModuleType("sharkninja.apac_supply_chain.resources.etl")
    fake_etl.get_loaded_files_from_snowflake = MagicMock(return_value=set())
    monkeypatch.setitem(
        sys.modules,
        "sharkninja.apac_supply_chain.resources.etl",
        fake_etl,
    )

    sys.modules.pop(
        "sharkninja.apac_supply_chain.resources.new_horizon_load", None
    )
    module = importlib.import_module(
        "sharkninja.apac_supply_chain.resources.new_horizon_load"
    )
    return importlib.reload(module)


def _ctx():
    context = MagicMock()
    context.log = MagicMock()
    return context


def test_run_s3_to_snowflake_stage_orchestrates(monkeypatch):
    """Creates stage and loads prefix groups for a daily run."""

    module = _load_module(monkeypatch)
    context = _ctx()

    connection = MagicMock()

    class _ConnCtx:
        def __enter__(self):
            return connection

        def __exit__(self, exc_type, exc, tb):
            return False

    snowflake = MagicMock()
    snowflake.get_connection.return_value = _ConnCtx()

    create_stage = MagicMock()
    load_groups = MagicMock(return_value=2)
    monkeypatch.setattr(module, "create_or_replace_stage", create_stage)
    monkeypatch.setattr(module, "load_prefix_groups", load_groups)

    cfg = {
        "config_name": "cfg",
        "table_name_prefix": "nh",
        "daily_stage_name": "NH_STG",
        "daily_s3_base_path": "processed/daily",
    }

    module.run_s3_to_snowflake_stage(
        module.LoadStageParams(
            context=context,
            s3_resource=MagicMock(),
            snowflake=snowflake,
            cfg=cfg,
            run=module.LoadRunParams(
                run_type="daily", date_folder="2026-06-18"
            ),
        )
    )

    create_stage.assert_called_once()
    load_groups.assert_called_once()
    executed = [c.args[0] for c in connection.cursor().execute.call_args_list]
    fmt = module.constants.NH_SKIP_HEADER_FILE_FORMAT
    assert any(f"FILE FORMAT {fmt} " in sql for sql in executed)


def test_create_nh_file_format_keeps_backslash_as_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The NH format disables the backslash escape for unquoted values."""
    module = _load_module(monkeypatch)
    connection = MagicMock()
    cursor = connection.cursor.return_value

    module.create_nh_file_format(_ctx(), connection)

    sql = cursor.execute.call_args.args[0]
    fmt = module.constants.NH_SKIP_HEADER_FILE_FORMAT
    assert sql.startswith(f"CREATE OR REPLACE FILE FORMAT {fmt} ")
    assert "ESCAPE_UNENCLOSED_FIELD = NONE" in sql
    assert "SKIP_HEADER = 1" in sql
    assert "FIELD_OPTIONALLY_ENCLOSED_BY = '\"'" in sql
    cursor.close.assert_called_once()


def test_run_s3_to_snowflake_stage_history_full_refresh(monkeypatch):
    """Uses full_refresh only for history when configured."""

    module = _load_module(monkeypatch)
    context = _ctx()

    connection = MagicMock()

    class _ConnCtx:
        def __enter__(self):
            return connection

        def __exit__(self, exc_type, exc, tb):
            return False

    snowflake = MagicMock()
    snowflake.get_connection.return_value = _ConnCtx()

    monkeypatch.setattr(module, "create_or_replace_stage", MagicMock())
    load_groups = MagicMock(return_value=0)
    monkeypatch.setattr(module, "load_prefix_groups", load_groups)

    cfg = {
        "config_name": "cfg",
        "table_name_prefix": "nh",
        "daily_stage_name": "NH_STG_D",
        "daily_s3_base_path": "processed/daily",
        "history_stage_name": "NH_STG_H",
        "history_s3_base_path": "processed/history",
        "full_refresh": True,
    }

    module.run_s3_to_snowflake_stage(
        module.LoadStageParams(
            context=context,
            s3_resource=MagicMock(),
            snowflake=snowflake,
            cfg=cfg,
            run=module.LoadRunParams(
                run_type="daily", date_folder="2026-06-18"
            ),
        )
    )
    assert load_groups.call_args.kwargs["full_refresh"] is False

    module.run_s3_to_snowflake_stage(
        module.LoadStageParams(
            context=context,
            s3_resource=MagicMock(),
            snowflake=snowflake,
            cfg=cfg,
            run=module.LoadRunParams(
                run_type="history", date_folder="2026-06-18"
            ),
        )
    )
    assert load_groups.call_args.kwargs["full_refresh"] is True


def test_load_prefix_groups_with_latest_daily_file(monkeypatch):
    """Loads latest daily file per group and returns loaded group count."""

    module = _load_module(monkeypatch)
    context = _ctx()

    module.get_s3_csv_files_with_timestamps.return_value = [
        ("alpha_1.csv", datetime(2026, 1, 1)),
    ]
    monkeypatch.setattr(module, "create_table_from_s3_csv_header", MagicMock())
    monkeypatch.setattr(
        module,
        "copy_into_table",
        MagicMock(return_value=[("alpha_1.csv", "LOADED", 1, 0)]),
    )

    params = module.PrefixLoadParams(
        context=context,
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base/2026-06-18",
        stage_name="STG",
        stage_relative_prefix="2026-06-18",
        table_name_fn=lambda p: f"T_{p}",
    )

    loaded = getattr(module, "load_prefix_groups")(
        params,
        cfg={"config_name": "cfg"},
        run_type="daily",
        full_refresh=False,
    )

    assert loaded == 1


def test_load_prefix_groups_history_start_date_filters(monkeypatch):
    """Filters history files by history_start_date before loading."""

    module = _load_module(monkeypatch)
    context = _ctx()

    module.get_s3_csv_files_with_timestamps.return_value = [
        ("alpha_1.csv", datetime(2026, 6, 10, tzinfo=timezone.utc)),
        ("alpha_2.csv", datetime(2026, 6, 12, tzinfo=timezone.utc)),
    ]
    monkeypatch.setattr(module, "create_table_from_s3_csv_header", MagicMock())
    monkeypatch.setattr(
        module,
        "copy_into_table",
        MagicMock(return_value=[("alpha_2.csv", "LOADED", 1, 1)]),
    )

    params = module.PrefixLoadParams(
        context=context,
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base/2026",
        stage_name="STG",
        stage_relative_prefix="2026",
        table_name_fn=lambda p: f"T_{p}",
    )

    loaded = module.load_prefix_groups(
        params,
        cfg={
            "config_name": "cfg",
            "history_start_date": "2026-06-11",
        },
        run_type="history",
        full_refresh=True,
    )

    assert loaded == 1


def test_load_prefix_groups_history_does_not_refilter_by_s3_weekday(
    monkeypatch,
):
    """Loads history processed files even when their S3 write timestamp is not Monday."""

    module = _load_module(monkeypatch)
    context = _ctx()

    module.get_s3_csv_files_with_timestamps.return_value = [
        ("alpha_1.csv", datetime(2026, 7, 14, tzinfo=timezone.utc)),
    ]
    monkeypatch.setattr(module, "create_table_from_s3_csv_header", MagicMock())
    monkeypatch.setattr(
        module,
        "copy_into_table",
        MagicMock(return_value=[("alpha_1.csv", "LOADED", 1, 1)]),
    )

    params = module.PrefixLoadParams(
        context=context,
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base/2026-07-14",
        stage_name="STG",
        stage_relative_prefix="2026-07-14",
        table_name_fn=lambda p: f"T_{p}",
    )

    loaded = module.load_prefix_groups(
        params,
        cfg={
            "config_name": "cfg",
            "history_and_incremental_allowed_weekdays": [0],
        },
        run_type="history",
        full_refresh=True,
    )

    assert loaded == 1


def test_file_group_key_normalizes_tokens(monkeypatch):
    """Test that _file_group_key extracts and normalizes filename tokens."""
    module = _load_module(monkeypatch)
    assert module.file_group_key("My File-01.csv") == "my"
    assert module.file_group_key("___") == "___"


def test_create_or_replace_stage_requires_credentials(monkeypatch):
    """Test that _create_or_replace_stage raises error when credentials are missing."""
    module = _load_module(monkeypatch)
    context = _ctx()
    s3_resource = MagicMock()
    s3_resource.aws_access_key_id = ""
    s3_resource.aws_secret_access_key = None

    with pytest.raises(RuntimeError):
        module.create_or_replace_stage(
            context,
            MagicMock(),
            s3_resource,
            "STG",
            "path/base",
        )


def test_read_s3_csv_header_columns_parses_header(monkeypatch):
    """Test that _read_s3_csv_header_columns correctly parses CSV header from S3."""
    module = _load_module(monkeypatch)
    s3_resource = MagicMock()
    s3_resource.get_client.return_value.get_object.return_value = {
        "Body": io.BytesIO(b"\xef\xbb\xbf col1 , col2 ,,\r\n")
    }

    columns = module.read_s3_csv_header_columns(s3_resource, "k.csv")
    assert columns == ["col1", "col2"]


def test_create_table_from_s3_csv_header_raises_when_empty(monkeypatch):
    """Test that _create_table_from_s3_csv_header raises error when CSV has no columns."""
    module = _load_module(monkeypatch)
    monkeypatch.setattr(module, "read_s3_csv_header_columns", lambda *_: [])

    with pytest.raises(RuntimeError):
        module.create_table_from_s3_csv_header(
            _ctx(),
            MagicMock(),
            MagicMock(),
            "T_NH",
            "some/key.csv",
        )


def test_summarize_copy_results_handles_dict_tuple_and_empty(monkeypatch):
    """Test that _summarize_copy_results handles various result formats correctly."""
    module = _load_module(monkeypatch)

    assert module.summarize_copy_results([]) == (False, 0, "UNKNOWN")
    assert module.summarize_copy_results(
        [{"status": "SKIPPED", "rows_loaded": None}]
    ) == (True, 0, "SKIPPED")
    assert module.summarize_copy_results([("f.csv", "LOADED", 5, 3)]) == (
        False,
        3,
        "LOADED",
    )


def test_select_group_files_history_incremental_excludes_loaded(monkeypatch):
    """Test that _select_group_files excludes already-loaded files in history incremental mode."""
    module = _load_module(monkeypatch)
    module.get_loaded_files_from_snowflake.return_value = {
        "s3://bucket/path/a.csv"
    }
    params = module.PrefixLoadParams(
        context=_ctx(),
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base",
        stage_name="STG",
        stage_relative_prefix="2026",
        table_name_fn=lambda p: f"T_{p}",
    )
    selected = module.select_group_files(
        params,
        "T_A",
        [("a.csv", datetime(2026, 1, 1)), ("b.csv", datetime(2026, 1, 2))],
        run_type="history",
        full_refresh=False,
    )
    assert [item[0] for item in selected] == ["b.csv"]


def test_copy_selected_files_handles_skipped_rows(monkeypatch):
    """Test that _copy_selected_files correctly handles skipped rows during COPY."""
    module = _load_module(monkeypatch)
    params = module.PrefixLoadParams(
        context=_ctx(),
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base",
        stage_name="STG",
        stage_relative_prefix="2026",
        table_name_fn=lambda p: f"T_{p}",
    )
    monkeypatch.setattr(module, "table_exists", lambda *_: True)
    create_table = MagicMock()
    monkeypatch.setattr(
        module, "create_table_from_s3_csv_header", create_table
    )
    copy_into = MagicMock(
        side_effect=[
            [("a.csv", "SKIPPED", 0, 0)],
            [("b.csv", "LOADED", 10, 7)],
        ]
    )
    monkeypatch.setattr(module, "copy_into_table", copy_into)

    loaded_count = module.copy_selected_files(
        params,
        "T_A",
        [("a.csv", datetime(2026, 1, 1)), ("b.csv", datetime(2026, 1, 2))],
        run_type="history",
        full_refresh=False,
    )

    assert loaded_count == 1
    create_table.assert_not_called()
    formats = {
        c.args[0]["file_format_name_skip"] for c in copy_into.call_args_list
    }
    assert formats == {module.constants.NH_SKIP_HEADER_FILE_FORMAT}
    copied = params.context.log.info.call_args_list[-1].args[0]
    skipped = params.context.log.warning.call_args_list[-1].args[0]
    assert "into DB.SCHEMA.T_A " in copied
    assert "rows_loaded=7" in copied
    assert "for DB.SCHEMA.T_A " in skipped


def test_table_exists_handles_errors(monkeypatch):
    """Test that _table_exists correctly handles database errors."""
    module = _load_module(monkeypatch)

    ok_cursor = MagicMock()
    ok_conn = MagicMock()
    ok_conn.cursor.return_value = ok_cursor
    assert module.table_exists(ok_conn, "T_OK") is True

    fail_cursor = MagicMock()
    fail_cursor.execute.side_effect = module.DatabaseError("missing")
    fail_conn = MagicMock()
    fail_conn.cursor.return_value = fail_cursor
    assert module.table_exists(fail_conn, "T_MISSING") is False


def test_create_or_replace_stage_executes_sql(monkeypatch):
    """Test that _create_or_replace_stage executes the CREATE STAGE SQL statement."""
    module = _load_module(monkeypatch)
    context = _ctx()
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor

    s3_resource = MagicMock()
    s3_resource.aws_access_key_id = "abc'xyz"
    s3_resource.aws_secret_access_key = "sec'key"

    module.create_or_replace_stage(
        context,
        connection,
        s3_resource,
        "STG",
        "some/path",
    )

    assert cursor.execute.called


def test_create_table_from_s3_csv_header_executes_create(monkeypatch):
    """Test that _create_table_from_s3_csv_header executes the CREATE TABLE statement."""
    module = _load_module(monkeypatch)
    monkeypatch.setattr(
        module,
        "read_s3_csv_header_columns",
        lambda *_: ["col_a", "col_b"],
    )
    context = _ctx()
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor

    module.create_table_from_s3_csv_header(
        context,
        connection,
        MagicMock(),
        "T_LOAD",
        "k.csv",
    )

    assert cursor.execute.called


def test_create_table_from_s3_csv_header_types_loaded_at(monkeypatch):
    """Declare the load timestamp with its required Snowflake type."""
    module = _load_module(monkeypatch)
    monkeypatch.setattr(
        module,
        "read_s3_csv_header_columns",
        lambda *_: ["col_a", "_loaded_at"],
    )
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor

    module.create_table_from_s3_csv_header(
        _ctx(),
        connection,
        MagicMock(),
        "T_LOAD",
        "k.csv",
    )

    create_statement = cursor.execute.call_args.args[0]
    assert '"_loaded_at" TIMESTAMP_TZ NOT NULL' in create_statement


def test_log_column_mismatch_diagnostics_success_and_exception(monkeypatch):
    """Test that _log_column_mismatch_diagnostics logs errors and warnings appropriately."""
    module = _load_module(monkeypatch)
    context = _ctx()
    connection = MagicMock()
    s3_resource = MagicMock()

    monkeypatch.setattr(
        module,
        "get_table_columns",
        lambda *_: ["A", "B"],
    )
    monkeypatch.setattr(
        module,
        "read_s3_csv_header_columns",
        lambda *_: ["A", "C"],
    )
    module.log_column_mismatch_diagnostics(
        context,
        connection,
        s3_resource,
        "T_LOAD",
        "a/b.csv",
    )
    assert context.log.error.called

    context = _ctx()
    monkeypatch.setattr(
        module,
        "get_table_columns",
        lambda *_: (_ for _ in ()).throw(ValueError("diag")),
    )
    module.log_column_mismatch_diagnostics(
        context,
        connection,
        s3_resource,
        "T_LOAD",
        "a/b.csv",
    )
    assert context.log.warning.called


def test_copy_into_table_logs_and_raises_on_programming_error(monkeypatch):
    """Test that _copy_into_table logs diagnostics and raises on column mismatch error."""
    module = _load_module(monkeypatch)
    context = _ctx()
    connection = MagicMock()
    cursor = MagicMock()
    cursor.execute.side_effect = module.ProgrammingError(
        "Number of columns in file does not match"
    )
    connection.cursor.return_value = cursor
    mismatch_diag = MagicMock()
    monkeypatch.setattr(
        module, "log_column_mismatch_diagnostics", mismatch_diag
    )

    with pytest.raises(module.ProgrammingError):
        module.copy_into_table(
            {
                "context": context,
                "connection": connection,
                "table_name": "T_LOAD",
                "full_stage_path": "@STG/path.csv",
                "file_format_name_skip": "FMT",
                "force": False,
                "s3_resource": MagicMock(),
                "s3_key": "k.csv",
            }
        )

    assert context.log.error.called
    mismatch_diag.assert_called_once()


def test_load_prefix_groups_no_s3_files_returns_zero(monkeypatch):
    """Test that _load_prefix_groups returns zero when no S3 files are found."""
    module = _load_module(monkeypatch)
    context = _ctx()
    module.get_s3_csv_files_with_timestamps.return_value = []

    params = module.PrefixLoadParams(
        context=context,
        connection=MagicMock(),
        s3_resource=MagicMock(),
        s3_base_path="base/2026-06-18",
        stage_name="STG",
        stage_relative_prefix="2026-06-18",
        table_name_fn=lambda p: f"T_{p}",
    )

    assert (
        module.load_prefix_groups(
            params,
            cfg={"config_name": "cfg"},
            run_type="daily",
        )
        == 0
    )
