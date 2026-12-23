"""In this module are end-to-end tests for the package `zoom`."""

from typing import Final

import pytest
import snowflake.connector

from sharkninja import definitions
from sharkninja.zoom import _constants
from sharkninja.zoom.assets import _common as assets_common
from sharkninja.zoom.assets import (
    agent_performance,
    agent_status,
    business_hour,
    disposition,
    engagement,
    engagement_event,
    engagement_log,
    engagement_report,
    flow,
    flow_performance,
    interaction,
    interaction_detail,
    journey,
    operation_log,
    outbound_dialer_performance,
    queue,
    queue_performance,
    recording,
    recording_transcript,
    survey,
    system_status,
    time_sheet,
    user_profile,
    user_queue,
    user_skill,
    variable_log,
    voice_call,
)
from tests.end_to_end import _common

_AGENT_PERFORMANCE_EXPECTED_ROW_COUNT: Final = 21_187
_FLOW_PERFORMANCE_EXPECTED_ROW_COUNT: Final = 23_899
_JOURNEY_EXPECTED_ROW_COUNT: Final = 27
_OUTBOUND_DIALER_PERFORMANCE_EXPECTED_ROW_COUNT: Final = 25_949
_QUEUE_PERFORMANCE_EXPECTED_ROW_COUNT: Final = 23_522
_OPERATION_LOG_EXPECTED_ROW_COUNT: Final = 14_808

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture(autouse=True, scope="module")
def use_zoom_schema(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Sets the Snowflake schema for the tests."""
    _common.set_schema(snowflake_cursor, _constants.ZOOM)


def test_agent_performance_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the agent-performance job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, agent_performance._DATA_SET_NAME
    )
    table_handler.drop_table()
    agent_performance_job = definitions.defs.get_job_def(
        f"{_constants.ZOOM}_agent_performance"
    )
    result = agent_performance_job.execute_in_process(
        partition_key="2026-01-30",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _AGENT_PERFORMANCE_EXPECTED_ROW_COUNT,
        agent_performance._PRIMARY_KEY,
    )


def test_engagement_log_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the engagement-log job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, engagement_log._DATA_SET_NAME
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_engagement_log")
    result = job.execute_in_process(
        partition_key="2026-01-14",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(30_719, ("engagement_id",))


def test_engagement_train_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the engagement-train job."""
    snowflake_cursor.execute(f"DROP SCHEMA {_constants.ZOOM};")
    engagement_train_job = definitions.defs.get_job_def(
        "zoom_engagement_train"
    )
    result = engagement_train_job.execute_in_process(
        partition_key="2025-09-14",
        resources=definitions.defs.resources,
    )
    assert result.success
    _common.set_schema(snowflake_cursor, _constants.ZOOM)
    primary_key = ("engagement_id",)
    for name in (
        engagement_event._ENGAGEMENT_EVENTS.data_set_name,
        survey._SURVEYS.data_set_name,
        survey._SURVEY_STATUSES.data_set_name,
        engagement._ENGAGEMENTS.data_set_name,
        engagement_report._ENGAGEMENT_REPORTS.data_set_name,
    ):
        handler = _common.TableHandler(snowflake_cursor, name)
        if name == survey._SURVEYS.data_set_name:
            expected_count = 401
        elif name == engagement_event._ENGAGEMENT_EVENTS.data_set_name:
            expected_count = 3_903
        else:
            expected_count = 9_475
        handler.assert_table_has_expected_count(expected_count, primary_key)


def test_flow_performance_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the flow-performance job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        flow_performance._DATA_SET_NAME,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_flow_performance")
    result = job.execute_in_process(
        partition_key="2025-08-05",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _FLOW_PERFORMANCE_EXPECTED_ROW_COUNT,
        flow_performance._PRIMARY_KEY,
    )


def test_journey_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the journey job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        journey._DATA_SET_NAME,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_journey")
    result = job.execute_in_process(
        partition_key="2026-02-26",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _JOURNEY_EXPECTED_ROW_COUNT, ("global_engagement_id",)
    )


def test_operation_log_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the operation log job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        operation_log._DATA_SET_NAME,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_operation_log")
    result = job.execute_in_process(
        partition_key="2026-06-02",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _OPERATION_LOG_EXPECTED_ROW_COUNT, ("operation_log_id",)
    )


def test_outbound_dialer_performance_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the outbound-dialer performance job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        outbound_dialer_performance._DATA_SET_NAME,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_outbound_dialer_performance")
    result = job.execute_in_process(
        partition_key="2026-02-24",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _OUTBOUND_DIALER_PERFORMANCE_EXPECTED_ROW_COUNT, ("engagement_id",)
    )


def test_queue_performance_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the queue performance job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        queue_performance._DATA_SET_NAME,
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_queue_performance")
    result = job.execute_in_process(
        partition_key="2026-02-24",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        _QUEUE_PERFORMANCE_EXPECTED_ROW_COUNT, ("engagement_id", "enter_time")
    )


def test_time_sheet_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the agent time sheet job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, time_sheet._TIME_SHEETS.data_set_name
    )
    table_handler.drop_table()
    time_sheet_job = definitions.defs.get_job_def("zoom_time_sheet")
    result = time_sheet_job.execute_in_process(
        partition_key="2025-02-05",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        861, ("user_id", "start_time_interval")
    )


def test_recording_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the recording job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, recording._RECORDINGS.data_set_name
    )
    table_handler.drop_table()
    recording_job = definitions.defs.get_job_def("zoom_recording")
    result = recording_job.execute_in_process(
        partition_key="2025-02-04",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        10_709, (assets_common.RECORDING_ID,)
    )


def test_recording_transcript_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the recording transcript job."""
    table_handler = _common.TableHandler(
        snowflake_cursor,
        recording_transcript._RECORDING_TRANSCRIPTS.data_set_name,
    )
    table_handler.drop_table()
    recording_transcript_job = definitions.defs.get_job_def(
        "zoom_recording_transcript"
    )
    result = recording_transcript_job.execute_in_process(
        partition_key="2025-09-03",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        11_776, (assets_common.RECORDING_ID,)
    )


def test_agent_status_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the agent-status job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, agent_status._AGENT_STATUSES.data_set_name
    )
    table_handler.drop_table()
    agent_status_job = definitions.defs.get_job_def("zoom_agent_status")
    result = agent_status_job.execute_in_process(
        partition_key="2024-08-07",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        8260, ("display_name", "start_time")
    )


def test_voice_call_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the voice call job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, voice_call._VOICE_CALLS.data_set_name
    )
    table_handler.drop_table()
    voice_call_job = definitions.defs.get_job_def("zoom_voice_call")
    result = voice_call_job.execute_in_process(
        partition_key="2024-08-07",
        resources=definitions.defs.resources,
    )
    assert result.success
    table_handler.assert_table_has_expected_count(1758, ("engagement_id",))


def test_interaction_train_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the interaction job."""
    interaction_table_handler = _common.TableHandler(
        snowflake_cursor, interaction._INTERACTIONS.data_set_name
    )
    interaction_table_handler.drop_table()
    interaction_detail_table_handler = _common.TableHandler(
        snowflake_cursor, interaction_detail._INTERACTION_DETAILS.data_set_name
    )
    interaction_detail_table_handler.drop_table()
    interaction_job = definitions.defs.get_job_def("zoom_interaction_train")
    result = interaction_job.execute_in_process(
        partition_key="2025-08-24",
        resources=definitions.defs.resources,
    )
    assert result.success
    expected_row_count = 1_862
    primary_key = ("interaction_id",)
    interaction_table_handler.assert_table_has_expected_count(
        expected_row_count, primary_key
    )
    interaction_detail_table_handler.assert_table_has_expected_count(
        expected_row_count, primary_key
    )


def test_user_train_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the user job."""
    snowflake_cursor.execute("DROP STAGE IF EXISTS the_stage;")
    profile_table_handler = _common.TableHandler(
        snowflake_cursor,
        user_profile._USER_PROFILES.data_set_name,
    )
    profile_table_handler.drop_table()
    skill_table_handler = _common.TableHandler(
        snowflake_cursor,
        user_skill._USER_SKILLS.data_set_name,
    )
    skill_table_handler.drop_table()
    queue_table_handler = _common.TableHandler(
        snowflake_cursor,
        user_queue._USER_QUEUES.data_set_name,
    )
    queue_table_handler.drop_table()
    user_job = definitions.defs.get_job_def("zoom_user_train")
    result_1 = user_job.execute_in_process(
        resources=definitions.defs.resources
    )
    assert result_1.success
    user_count: Final = 1_375
    profile_table_handler.assert_table_has_expected_count(
        user_count, (_constants.USER_ID,)
    )
    user_skill_count: Final = 7_538
    skill_id: Final = "skill_id"
    skill_table_handler.assert_table_has_expected_count(
        user_skill_count, (_constants.USER_ID, skill_id)
    )
    user_queue_count: Final = 12_166
    queue_id: Final = "queue_id"
    queue_table_handler.assert_table_has_expected_count(
        user_queue_count, (_constants.USER_ID, queue_id)
    )
    result_2 = user_job.execute_in_process(
        resources=definitions.defs.resources
    )
    assert result_2.success
    run_count: Final = 2
    loaded_at: Final = "_loaded_at"
    profile_table_handler.assert_table_has_expected_count(
        user_count * run_count, (_constants.USER_ID, loaded_at)
    )
    skill_table_handler.assert_table_has_expected_count(
        user_skill_count * run_count,
        (_constants.USER_ID, skill_id, loaded_at),
    )
    queue_table_handler.assert_table_has_expected_count(
        user_queue_count * run_count,
        (_constants.USER_ID, queue_id, loaded_at),
    )


def _test_config_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
    job_name: str,
    data_set_name: str,
    primary_key_column: str,
) -> None:
    """Tests one configuration-data-set job.

    Runs the job twice: a snapshot must append on the second run even
    though the configuration has not changed.

    Snowflake skips a file it has already loaded, and these exports
    carry identical rows on such a day, so what makes the second load
    happen is that the file is not byte-identical: `gzip.compress`
    stamps the current time into the header, so each run uploads a
    different object. Were the compression ever made reproducible, this
    test would fail rather than the snapshots silently stopping.
    """
    snowflake_cursor.execute("DROP STAGE IF EXISTS the_stage;")
    table_handler = _common.TableHandler(snowflake_cursor, data_set_name)
    table_handler.drop_table()
    job = definitions.defs.get_job_def(job_name)
    result_1 = job.execute_in_process(resources=definitions.defs.resources)
    assert result_1.success
    # The count comes from the first run rather than a constant. These
    # endpoints describe live configuration, so a pinned number goes
    # stale the next time an administrator adds a queue, and would fail
    # this suite for everyone until somebody edited it.
    snowflake_cursor.execute(f"SELECT COUNT(*) FROM {data_set_name};")
    first_row = snowflake_cursor.fetchone()
    assert first_row is not None
    first_count = first_row[0]
    assert first_count > 0
    table_handler.assert_table_has_expected_count(
        first_count, (primary_key_column,)
    )
    result_2 = job.execute_in_process(resources=definitions.defs.resources)
    assert result_2.success
    run_count: Final = 2
    loaded_at: Final = "_loaded_at"
    table_handler.assert_table_has_expected_count(
        first_count * run_count, (primary_key_column, loaded_at)
    )


def test_queue_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the queue job."""
    _test_config_job(
        snowflake_cursor,
        "zoom_queue",
        str(queue._QUEUES.data_set_name),
        "cc_queue_id",
    )


def test_flow_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the flow job."""
    _test_config_job(
        snowflake_cursor,
        "zoom_flow",
        str(flow._FLOWS.data_set_name),
        "flow_id",
    )


def test_disposition_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the disposition job."""
    _test_config_job(
        snowflake_cursor,
        "zoom_disposition",
        str(disposition._DISPOSITIONS.data_set_name),
        "disposition_id",
    )


def test_system_status_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the system-status job.

    This is the only configuration data set whose array key differs from
    its name, so a wrong key would load nothing rather than fail.
    """
    _test_config_job(
        snowflake_cursor,
        "zoom_system_status",
        str(system_status._SYSTEM_STATUSES.data_set_name),
        "status_id",
    )


def test_business_hour_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the business-hour job.

    This is the only configuration data set that flattens a nested
    object, and the only one loading an integer enum and an array of
    objects into typed columns.
    """
    _test_config_job(
        snowflake_cursor,
        "zoom_business_hour",
        str(business_hour._BUSINESS_HOURS.data_set_name),
        "business_hour_id",
    )


def test_variable_log_job(
    snowflake_cursor: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    """Tests the variable-log job."""
    table_handler = _common.TableHandler(
        snowflake_cursor, variable_log._VARIABLE_LOGS.data_set_name
    )
    table_handler.drop_table()
    job = definitions.defs.get_job_def("zoom_variable_log")
    result = job.execute_in_process(
        partition_key="2025-04-30", resources=definitions.defs.resources
    )
    assert result.success
    table_handler.assert_table_has_expected_count(
        263_250, (variable_log._VARIABLE_LOG_ID,)
    )
