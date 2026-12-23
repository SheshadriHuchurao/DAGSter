"""In this module are tests for the automation the SFTP families share."""

from typing import Final, Union
from unittest import mock

import dagster
from sharkninja.third_party_logistics import _sftp_automation

_RUNNING: Final = (
    "sharkninja.third_party_logistics._sftp_automation.utils"
    ".skip_reason_if_job_running"
)


def test_the_run_key_is_the_partition_by_default() -> None:
    """Every family built before the suffix keys runs as it did."""
    result = _sftp_automation.sensor_result(
        dagster.build_sensor_context(), "report", ["2026-06-12"]
    )

    assert isinstance(result, dagster.SensorResult)
    assert [request.run_key for request in result.run_requests or []] == [
        "loading_report__2026-06-12"
    ]


def test_a_run_key_suffix_is_appended_per_partition() -> None:
    """Tests a family can key each partition by what it now holds."""
    result = _sftp_automation.sensor_result(
        dagster.build_sensor_context(),
        "report",
        ["2026-06-11", "2026-06-12"],
        run_key_suffix=lambda partition_key: partition_key[-2:],
    )

    assert isinstance(result, dagster.SensorResult)
    assert [request.run_key for request in result.run_requests or []] == [
        "loading_report__2026-06-11__11",
        "loading_report__2026-06-12__12",
    ]


def _requested(
    requested: set[str], partition_keys: list[str]
) -> Union[dagster.SensorResult, dagster.SkipReason]:
    """A tick's result, with runs already taking some partitions' keys."""
    with dagster.DagsterInstance.ephemeral() as instance:
        for partition_key in requested:
            instance.add_run(
                dagster.DagsterRun(
                    job_name="job",
                    run_id=partition_key,
                    tags={
                        _sftp_automation.RUN_KEY_TAG: (
                            f"loading_report__{partition_key}"
                        )
                    },
                )
            )
        context = dagster.build_sensor_context(instance=instance)
        return _sftp_automation.oldest_unrequested(
            context,
            "report",
            _sftp_automation.sensor_result(context, "report", partition_keys),
        )


def test_only_the_oldest_unrequested_partition_is_requested() -> None:
    """Tests a tick asks for one partition, passing over requested ones."""
    result = _requested(
        {"2026-06-11"}, ["2026-06-11", "2026-06-12", "2026-06-13"]
    )

    assert isinstance(result, dagster.SensorResult)
    assert [
        request.partition_key for request in result.run_requests or []
    ] == ["2026-06-12"]


def test_every_partition_requested_is_a_skip() -> None:
    """Tests a tick with nothing new to ask for skips."""
    result = _requested({"2026-06-11"}, ["2026-06-11"])

    assert isinstance(result, dagster.SkipReason)


def test_no_partition_is_a_skip() -> None:
    """Tests an empty listing skips the tick."""
    result = _sftp_automation.sensor_result(
        dagster.build_sensor_context(), "report", [], run_key_suffix=str
    )

    assert isinstance(result, dagster.SkipReason)


def test_an_account_registers_each_job_once() -> None:
    """Tests registering twice, e.g. on a re-import, adds nothing."""
    for _ in range(2):
        _sftp_automation.register_account_jobs("test_account", ["a", "b"])

    assert _sftp_automation.account_jobs("test_account") == ["a", "b"]


def test_an_account_is_busy_while_any_registered_job_runs() -> None:
    """Tests the guard asks after every job on the account."""
    _sftp_automation.register_account_jobs("busy_account", ["x", "y"])
    asked = []

    def job_running(
        _context: dagster.SensorEvaluationContext, job_name: str
    ) -> None:
        asked.append(job_name)

    with mock.patch(_RUNNING, side_effect=job_running):
        skip = _sftp_automation.skip_reason_if_account_busy(
            dagster.build_sensor_context(), "busy_account"
        )

    assert skip is None
    assert asked == [
        "third_party_logistics_x",
        "third_party_logistics_y",
    ]


def test_an_unknown_account_has_no_jobs() -> None:
    """Tests a guard on an account nobody registered never skips."""
    assert not _sftp_automation.account_jobs("nobody")
