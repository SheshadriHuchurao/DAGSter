"""Unit tests for the TEEXMA Dagster definitions, Snowflake helper, and assets."""

# pylint: disable=protected-access

import datetime
import json
import pathlib
from typing import Any, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.teexma import _api, _constants, definitions
from sharkninja.teexma.assets import teexma_assets

_COUNTS = {data_set: 2 for data_set in _constants.DATA_SETS}
_NOW = datetime.datetime.now(datetime.timezone.utc)
_OLD = _NOW - datetime.timedelta(hours=_constants.S3_KEEP_RECENT_HOURS + 1)


def test_definitions_expose_job_and_schedule() -> None:
    """``defs`` has the ingest job and a daily schedule."""
    job_names = {job.name for job in definitions.defs.jobs or []}
    schedules = list(definitions.defs.schedules or [])
    assert "teexma_ingest" in job_names
    assert len(schedules) == 1
    schedule = schedules[0]
    assert isinstance(schedule, dagster.ScheduleDefinition)
    assert schedule.cron_schedule == _constants.SCHEDULE_CRON
    assert schedule.execution_timezone == _constants.TIMEZONE
    assert schedule.default_status == env_id.default_schedule_status


def test_schedule_skips_while_a_run_is_in_progress() -> None:
    """The schedule skips a tick while a previous run is still active."""
    context = dagster.build_schedule_context()
    with mock.patch.object(
        definitions.utils, "skip_reason_if_job_running"
    ) as skip:
        skip.return_value = dagster.SkipReason("running")
        result = definitions.teexma_schedule(context)
    assert isinstance(result, dagster.SkipReason)


def test_files_in_s3_uploads_run_folder_then_removes_old_runs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """The asset uploads files to an env-scoped run folder.

    It deletes only the files of old runs and removes the local files.
    """
    monkeypatch.setattr(
        teexma_assets.common_constants, "NEW_AWS_BUCKET", "bucket"
    )
    prefix = teexma_assets.s3_prefix(_constants.OBJECTS)
    s3_resource = mock.MagicMock()
    s3_client = s3_resource.get_client.return_value
    s3_client.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {"Key": f"{prefix}/old-run/p.json.gz", "LastModified": _OLD},
                {"Key": f"{prefix}/other-run/p.json.gz", "LastModified": _NOW},
            ]
        }
    ]
    s3_client.delete_objects.return_value = {}
    local_dir = tmp_path / "snap"
    local_dir.mkdir()

    manifest = _run_files_in_s3(s3_resource, local_dir)

    run_folder = manifest["run_folder"]
    assert manifest["counts"] == _COUNTS
    s3_client.upload_file.assert_any_call(
        str(local_dir / "objects" / "part_0000.json.gz"),
        "bucket",
        f"{prefix}/{run_folder}/part_0000.json.gz",
    )
    assert prefix.startswith(f"{env_id.path}/")
    deleted = [
        d["Key"]
        for call in s3_client.delete_objects.call_args_list
        for d in call.kwargs["Delete"]["Objects"]
    ]
    assert f"{prefix}/old-run/p.json.gz" in deleted
    assert all("other-run" not in key for key in deleted)
    assert all(run_folder not in key for key in deleted)
    assert not local_dir.exists()


def test_files_in_s3_fails_when_s3_reports_delete_errors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A delete that S3 reports as failed stops the asset."""
    monkeypatch.setattr(
        teexma_assets.common_constants, "NEW_AWS_BUCKET", "bucket"
    )
    prefix = teexma_assets.s3_prefix(_constants.OBJECTS)
    s3_resource = mock.MagicMock()
    s3_client = s3_resource.get_client.return_value
    s3_client.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {"Key": f"{prefix}/old/p.json.gz", "LastModified": _OLD}
            ]
        }
    ]
    s3_client.delete_objects.return_value = {
        "Errors": [{"Key": f"{prefix}/old/p.json.gz", "Code": "AccessDenied"}]
    }
    local_dir = tmp_path / "snap"
    local_dir.mkdir()
    with pytest.raises(_api.TeexmaError, match="AccessDenied"):
        _run_files_in_s3(s3_resource, local_dir)
    assert not local_dir.exists()


def test_files_in_s3_refuses_an_incomplete_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A data set without files stops before anything in S3 changes."""
    monkeypatch.setattr(
        teexma_assets.common_constants, "NEW_AWS_BUCKET", "bucket"
    )

    def extract_without_units(
        client: Any, output_dir: pathlib.Path, log: Any
    ) -> dict[str, int]:
        del client, log
        _snapshot(output_dir)
        for file in (output_dir / _constants.UNITS).glob("*"):
            file.unlink()
        return _COUNTS

    s3_resource = mock.MagicMock()
    local_dir = tmp_path / "snap"
    local_dir.mkdir()
    with pytest.raises(_api.TeexmaError, match="units"):
        _run_files_in_s3(s3_resource, local_dir, extract_without_units)
    s3_resource.get_client.return_value.upload_file.assert_not_called()
    s3_resource.get_client.return_value.delete_objects.assert_not_called()
    assert not local_dir.exists()


def test_files_in_s3_removes_local_files_when_extraction_fails(
    tmp_path: pathlib.Path,
) -> None:
    """A failed extraction leaves no local files and touches no S3 file."""

    def failing_extract(
        client: Any, output_dir: pathlib.Path, log: Any
    ) -> dict[str, int]:
        del client, log
        _snapshot(output_dir)
        raise _api.TeexmaError("extraction failed")

    s3_resource = mock.MagicMock()
    local_dir = tmp_path / "snap"
    local_dir.mkdir()
    with pytest.raises(_api.TeexmaError, match="extraction failed"):
        _run_files_in_s3(s3_resource, local_dir, failing_extract)
    assert not local_dir.exists()
    s3_resource.get_client.return_value.upload_file.assert_not_called()


def test_files_in_s3_fails_when_local_cleanup_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A failed removal of the local files fails the asset."""
    monkeypatch.setattr(
        teexma_assets.common_constants, "NEW_AWS_BUCKET", "bucket"
    )
    s3_resource = mock.MagicMock()
    s3_client = s3_resource.get_client.return_value
    s3_client.get_paginator.return_value.paginate.return_value = []
    local_dir = tmp_path / "snap"
    local_dir.mkdir()
    # Patch only the module's own shutil name: a global rmtree patch would also
    # break Dagster's cleanup of its test instance.
    with mock.patch.object(
        teexma_assets, "shutil"
    ) as fake_shutil, pytest.raises(OSError, match="busy"):
        fake_shutil.rmtree.side_effect = OSError("busy")
        _run_files_in_s3(s3_resource, local_dir)


def test_stages_asset_creates_schema_tables_and_stages() -> None:
    """Every data set gets a table and a stage under its own S3 prefix."""
    manifest = {"run_folder": "run", "counts": _COUNTS}
    with mock.patch.object(teexma_assets._snowflake, "Client") as client_cls:
        result = teexma_assets.teexma_snowflake_stages(
            context=dagster.build_asset_context(),
            manifest=manifest,
            snowflake=mock.MagicMock(),
        )
    client = client_cls.return_value
    assert result == manifest
    client.create_and_set_schema.assert_called_once()
    assert client.create_table.call_count == len(_constants.DATA_SETS)
    client.create_stage_from_env_vars.assert_any_call(
        teexma_assets.s3_prefix(_constants.OBJECTS),
        _constants.stage_name(_constants.OBJECTS),
    )


def test_load_asset_passes_run_folder_and_counts() -> None:
    """The load uses the run folder and counts from the manifest."""
    manifest = {"run_folder": "run-1", "counts": _COUNTS}
    with mock.patch.object(teexma_assets._snowflake, "Client") as client_cls:
        client_cls.return_value.load_snapshot.return_value = _COUNTS
        teexma_assets.teexma_load_to_snowflake(
            context=dagster.build_asset_context(),
            manifest=manifest,
            snowflake=mock.MagicMock(),
        )
    client_cls.return_value.load_snapshot.assert_called_once_with(
        "run-1", _COUNTS
    )


def test_job_runs_all_steps_in_one_process() -> None:
    """The job runs its steps in one process, in order."""
    assert definitions.teexma_job.executor_def is dagster.in_process_executor


def _snapshot(tmp_path: pathlib.Path) -> pathlib.Path:
    for data_set in _constants.DATA_SETS:
        (tmp_path / data_set).mkdir(parents=True, exist_ok=True)
        (tmp_path / data_set / "part_0000.json.gz").write_bytes(b"x")
    (tmp_path / _constants.MANIFEST_FILE).write_text(json.dumps(_COUNTS))
    return tmp_path


def _run_files_in_s3(
    s3_resource: mock.MagicMock,
    local_dir: pathlib.Path,
    extract: Any = None,
) -> dict[str, Any]:
    """Runs the S3 asset with a fake API client and a fake extraction."""

    def fake_extract(
        client: Any, output_dir: pathlib.Path, log: Any
    ) -> dict[str, int]:
        del client, log
        _snapshot(output_dir)
        return _COUNTS

    with mock.patch.object(teexma_assets._api, "Client"), mock.patch.object(
        teexma_assets.dagster, "EnvVar"
    ), mock.patch.object(
        teexma_assets.tempfile, "mkdtemp", return_value=str(local_dir)
    ), mock.patch.object(
        teexma_assets._extract,
        "extract_all",
        side_effect=extract or fake_extract,
    ):
        return cast(
            dict[str, Any],
            teexma_assets.teexma_files_in_s3(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            ),
        )
