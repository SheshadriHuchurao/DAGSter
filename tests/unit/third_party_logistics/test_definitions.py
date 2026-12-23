"""In this module are tests for the module `definitions`."""

import stat
from collections.abc import Iterator
from typing import cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import definitions as common_definitions
from sharkninja.third_party_logistics import _constants, definitions
from sharkninja.third_party_logistics.assets import (
    motivational_inventory as motivational_inventory_assets,
)
from tests.unit import _utils

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_barrett_inventory_sensor_returns_latest_run_request() -> None:
    """Tests that the sensor returns a run request for the latest timestamp."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "random_file.txt",
            "2350_InventorySync_20250925000758360.csv",
            "2350_InventorySync_20250926000758328.csv",
            "another_file.csv",
        ]
    )

    result = definitions.barrett_inventory(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert len(result.run_requests) == 1
    run_request = result.run_requests[0]
    assert run_request.run_key == "20250926000758328"
    assert run_request.partition_key == "20250926000758328"

    assert result.dynamic_partitions_requests
    assert len(result.dynamic_partitions_requests) == 1
    add_request = result.dynamic_partitions_requests[0]
    assert add_request.partition_keys == [
        "20250925000758360",
        "20250926000758328",
    ]


def test_barrett_inventory_sensor_raises_for_unexpected_file_name() -> None:
    """Tests that an unexpected file name causes the sensor to raise an error."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "2350_InventorySync_20250925000758360.csv",
            "2350_InventorySync_2024_extra_T040506.csv",
        ]
    )

    with pytest.raises(
        ValueError,
        match="Unexpected file name format: 2350_InventorySync_2024_extra_T040506.csv",
    ):
        definitions.barrett_inventory(context, multiple_sftp_resource=resource)


def test_unis_inventory_sensor_yields_run_request() -> None:
    """Tests that the sensor yields a run request for the most recent file."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "shark_ninja_daily_inventory_report_2025-07-04_.xlsx",
            "shark_ninja_daily_inventory_report_2025-07-05_.xlsx",
        ]
    )
    run_requests = list(
        cast(
            Iterator[dagster.RunRequest],
            definitions.unis_inventory(context, unis_sftp_resource=resource),
        )
    )
    assert len(run_requests) == 1
    run_request = run_requests[0]
    assert run_request.run_key == "2025-07-05"
    assert run_request.partition_key == "2025-07-05"


def test_motivational_inventory_sensor_yields_run_requests() -> None:
    """Tests that the sensor yields run requests for each merchant."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "142-ClientInventory-20250809.txt",
            "142-ClientInventory-20250810.txt",
            "2502-ClientInventory-20250810.txt",
            "2502-ClientInventory-20250811.txt",
        ]
    )
    run_requests = list(
        cast(
            Iterator[dagster.RunRequest],
            definitions.motivational_inventory(
                context, multiple_sftp_resource=resource
            ),
        )
    )
    assert len(run_requests) == 2
    assert run_requests[0].run_key == "142-ClientInventory-20250810.txt"
    assert run_requests[0].partition_key == dagster.MultiPartitionKey(
        {
            motivational_inventory_assets.DATE: "2025-08-10",
            motivational_inventory_assets.MERCHANT_ID: "142",
        }
    )
    assert run_requests[1].run_key == "2502-ClientInventory-20250811.txt"
    assert run_requests[1].partition_key == dagster.MultiPartitionKey(
        {
            motivational_inventory_assets.DATE: "2025-08-11",
            motivational_inventory_assets.MERCHANT_ID: "2502",
        }
    )


def test_barrett_inventory_sensor_skips_when_no_files_found() -> None:
    """Tests that the sensor yields a SkipReason when no matching files exist."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "some_file.txt",
            "another_file.csv",
        ]
    )
    result = definitions.barrett_inventory(
        context, multiple_sftp_resource=resource
    )
    assert isinstance(result, dagster.SensorResult)
    assert result.skip_reason is not None
    assert result.skip_reason.skip_message == _constants.NO_FILE_FOUND
    assert not result.run_requests


def test_motivational_inventory_sensor_skips_when_no_files_found() -> None:
    """Tests that the sensor yields a SkipReason when no matching files exist."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        [
            "random_file.txt",
            "unrelated_inventory.csv",
        ]
    )
    results = list(
        cast(
            Iterator[dagster.SkipReason],
            definitions.motivational_inventory(
                context, multiple_sftp_resource=resource
            ),
        )
    )
    assert len(results) == 1
    skip_reason = results[0]
    assert isinstance(skip_reason, dagster.SkipReason)
    assert skip_reason.skip_message == _constants.NO_FILE_FOUND


def test_unis_inventory_sensor_skips_when_no_files_found() -> None:
    """Tests that the sensor yields a SkipReason when no files exist."""
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource([])
    results = list(
        cast(
            Iterator[dagster.SkipReason],
            definitions.unis_inventory(context, unis_sftp_resource=resource),
        )
    )
    assert len(results) == 1
    skip_reason = results[0]
    assert isinstance(skip_reason, dagster.SkipReason)
    assert skip_reason.skip_message == _constants.NO_FILE_FOUND


def test_unis_inventory_assets_loaded() -> None:
    """Tests that the UNIS inventory assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._unis_inventory_assets
    }
    assert {
        "unis_inventory_archived",
        "unis_inventory_local",
        "unis_inventory_gzipped",
        "unis_inventory_in_s3_bucket",
        "unis_inventory_snowflake_table",
    } == asset_names


def _build_barrett_sensor_context(
    cursor: str | None = None,
) -> dagster.SensorEvaluationContext:
    """A sensor context carrying an instance, which `barrett_cyclecount` needs.

    That sensor calls `utils.skip_reason_if_job_running`, which reads
    `context.instance`; `build_sensor_context` leaves that unset unless an
    instance is supplied, and touching it then raises. An ephemeral instance
    has no runs, so the guard never skips and each test exercises the
    behaviour it is actually about.
    """
    return dagster.build_sensor_context(
        instance=dagster.DagsterInstance.ephemeral(), cursor=cursor
    )


_GUARD = (
    "sharkninja.third_party_logistics.definitions."
    "utils.skip_reason_if_job_running"
)


def test_barrett_cyclecount_sensor_skips_while_a_run_is_in_flight() -> None:
    """Tests that an in-flight run stops another from being requested.

    This job is unpartitioned: its download directory, its CSV's name and
    its S3 key are all fixed, so two overlapping runs would overwrite each
    other's files and one could `COPY` the other's after the other's
    `TRUNCATE`. A skipped tick leaves the cursor alone, so the next tick
    still sees the same new file.
    """
    context = _build_barrett_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx"], modified_times=[1755000000]
    )
    skip = dagster.SkipReason("a run is already in progress")

    with mock.patch(_GUARD, return_value=skip) as mock_guard:
        result = definitions.barrett_cyclecount(
            context, multiple_sftp_resource=resource
        )

    assert result is skip
    # Dagster hands the sensor body its own context object, so only the job
    # name is asserted here.
    mock_guard.assert_called_once()
    assert (
        mock_guard.call_args.args[1]
        == "third_party_logistics_barrett_cyclecount"
    )
    # The SFTP server is never even contacted on a skipped tick.
    resource.get_client.assert_not_called()


def test_barrett_cyclecount_schedule_requests_a_run_when_idle() -> None:
    """Tests that the daily backstop fires when no run is in flight."""
    context = dagster.build_schedule_context()

    with mock.patch(_GUARD, return_value=None):
        result = definitions.barrett_cyclecount_additional_schedule(context)

    assert isinstance(result, dagster.RunRequest)
    # Read through `getattr` because pylint will not narrow this union:
    # calling a `@dagster.schedule` yields a type wide enough to include
    # `SkipReason`, and neither the assertion above, nor `cast`, nor
    # excluding `SkipReason` in a raising branch changes that - all three
    # were tried, and each still reported `run_key` as a missing member.
    # Suppressing the check is not an option (`AGENTS.md`), and the
    # assertion above is what actually guarantees the type.
    run_key = getattr(result, "run_key")
    assert run_key
    assert run_key.startswith("loading_barrett_cyclecount__manual__")


def test_barrett_cyclecount_schedule_skips_while_a_run_is_in_flight() -> None:
    """Tests that the daily backstop also refuses to overlap a run.

    The sensor and this schedule are the two triggers that could collide -
    the schedule fires at 13:30 and the sensor every five minutes - so both
    have to hold the same guard for it to mean anything.
    """
    context = dagster.build_schedule_context()
    skip = dagster.SkipReason("a run is already in progress")

    with mock.patch(_GUARD, return_value=skip) as mock_guard:
        result = definitions.barrett_cyclecount_additional_schedule(context)

    assert result is skip
    mock_guard.assert_called_once_with(
        context, "third_party_logistics_barrett_cyclecount"
    )


def test_barrett_cyclecount_sensor_requests_run_for_new_file() -> None:
    """Tests that a newer file mtime produces a run request and cursor."""
    context = _build_barrett_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx"], modified_times=[1755000000]
    )

    result = definitions.barrett_cyclecount(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert len(result.run_requests) == 1
    assert (
        result.run_requests[0].run_key
        == "loading_barrett_cyclecount__1755000000"
    )
    assert result.cursor == "1755000000"


def test_barrett_cyclecount_sensor_skips_when_no_new_file() -> None:
    """Tests that an unchanged mtime yields a skip rather than a run."""
    context = _build_barrett_sensor_context(cursor="1755000000")
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx"], modified_times=[1755000000]
    )

    result = definitions.barrett_cyclecount(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SkipReason)


def test_barrett_cyclecount_sensor_ignores_files_the_loader_would_not_glob() -> (
    None
):
    """Tests that a non-`.xlsx` file in the folder cannot move the cursor.

    The watched folder contains a non-`.xlsx` file alongside the workbooks.
    Considering every entry in `max(st_mtime)` would let touching that file
    alone fire an empty run yet still advance the cursor - permanently
    masking a genuinely new `.xlsx` with an older mtime. The non-matching
    file here has the latest mtime; the result must still be keyed off the
    `.xlsx` file's earlier one.
    """
    context = _build_barrett_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx", "readme.txt"],
        modified_times=[1755000000, 1755999999],
    )

    result = definitions.barrett_cyclecount(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "1755000000"


def test_barrett_cyclecount_sensor_skips_empty_directory() -> None:
    """Tests that an empty directory yields a skip rather than raising."""
    context = _build_barrett_sensor_context()
    resource = _utils.build_mock_sftp_resource([])

    result = definitions.barrett_cyclecount(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SkipReason)


def test_barrett_cyclecount_sensor_tolerates_missing_directory() -> None:
    """A missing/renamed Barrett folder must not fail the sensor.

    `paramiko`'s `chdir` raises `FileNotFoundError` for a missing path; the
    sensor must treat that as "no files", not surface it as an
    infrastructure error on every 5-minute tick.
    """
    context = _build_barrett_sensor_context()
    sftp_client = mock.Mock()
    sftp_client.chdir.side_effect = FileNotFoundError("/barrett/CycleCount")
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client

    result = definitions.barrett_cyclecount(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SkipReason)


def test_barrett_cyclecount_sensor_does_not_fire_for_just_written_file() -> (
    None
):
    """Tests the Barrett sensor skips a file still within the age guard.

    A file the 3PL is still uploading must not fire a run - the loader
    would read a truncated workbook, and the cursor would advance past it.
    """
    context = _build_barrett_sensor_context()
    now = 1_755_000_000.0
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx"],
        modified_times=[
            int(now - _constants.BARRETT_CYCLECOUNT_MINIMUM_AGE + 10)
        ],
    )

    with mock.patch("sharkninja.common.sftp.time.time", return_value=now):
        result = definitions.barrett_cyclecount(
            context, multiple_sftp_resource=resource
        )

    assert isinstance(result, dagster.SkipReason)


def test_barrett_cyclecount_sensor_fires_once_file_settles() -> None:
    """Tests the Barrett sensor fires once a file clears the age guard."""
    context = _build_barrett_sensor_context()
    now = 1_755_000_000.0
    settled_mtime = int(now - _constants.BARRETT_CYCLECOUNT_MINIMUM_AGE - 10)
    resource = _utils.build_mock_sftp_resource(
        ["BDC Cycle Counts 08-19-2026.xlsx"], modified_times=[settled_mtime]
    )

    with mock.patch("sharkninja.common.sftp.time.time", return_value=now):
        result = definitions.barrett_cyclecount(
            context, multiple_sftp_resource=resource
        )

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert result.run_requests[0].run_key == (
        f"loading_barrett_cyclecount__{settled_mtime}"
    )
    assert result.cursor == str(settled_mtime)


def test_barrett_cyclecount_schedule_is_offset_from_shared_slot() -> None:
    """Tests Barrett's daily schedule does not collide with UNIS/Universal.

    All three jobs write into the same `third_party_logistics` Snowflake
    schema over the same warehouse. UNIS and Universal remain on
    "0 13 * * *"; Barrett must stay staggered off that slot, because its
    load truncates its table before copying into it and should not do so
    while the other two are writing.
    """
    assert (
        definitions.barrett_cyclecount_additional_schedule.cron_schedule
        == _constants.BARRETT_CYCLECOUNT_SCHEDULE_CRON
        == "30 13 * * *"
    )
    assert (
        definitions.unis_cyclecount_additional_schedule.cron_schedule
        == "0 13 * * *"
    )
    assert (
        definitions.universal_inventory_additional_schedule.cron_schedule
        == "0 13 * * *"
    )


def test_barrett_cyclecount_assets_loaded() -> None:
    """Tests that the Barrett cycle count assets are loaded."""
    asset_names = {
        asset.key.path[-1] for asset in definitions._barrett_cyclecount_assets
    }

    assert {
        "barrett_cyclecount_local",
        "barrett_cyclecount_csv",
        "barrett_cyclecount_gzipped",
        "barrett_cyclecount_in_s3_bucket",
        "barrett_cyclecount_snowflake_table",
    } == asset_names


def test_barrett_cyclecount_is_registered() -> None:
    """Tests the job, sensor and schedule are wired into the definitions."""
    job_names = {job.name for job in (definitions.defs.jobs or [])}
    sensor_names = {sensor.name for sensor in (definitions.defs.sensors or [])}
    schedule_names = {
        schedule.name for schedule in (definitions.defs.schedules or [])
    }

    # The job carries the domain prefix because it is built with
    # `utils.define_asset_job`, which is also what gives it the `domain` tag.
    assert "third_party_logistics_barrett_cyclecount" in job_names
    assert "barrett_cyclecount" in sensor_names
    assert "barrett_cyclecount_additional_schedule" in schedule_names


def test_definitions_resolve_without_op_name_collisions() -> None:
    """Tests that the full repository resolves without op/graph name clashes.

    Dagster requires op/graph names to be unique across an entire
    repository, not just within one job - and it only checks this when the
    repository itself is resolved (e.g.
    `get_repository_def().get_all_jobs()` or a real deploy), not when a
    single job is looked up in isolation via `Definitions.get_job_def`. An
    earlier revision of this feed named its job the same as one of its own
    ops and failed only at deploy time, which no other test here would
    catch. `common_definitions.defs` is merged in because the shared
    resources these ops require are only provided there, exactly as the
    real `sharkninja.definitions` module merges it; no other domain is
    pulled in, so this does not touch the network the way importing the
    full `sharkninja.definitions` module does.
    """
    merged = dagster.Definitions.merge(
        common_definitions.defs, definitions.defs
    )

    job_names = {
        job.name for job in merged.get_repository_def().get_all_jobs()
    }

    assert "third_party_logistics_barrett_cyclecount" in job_names


def test_unis_cyclecount_sensor_tolerates_missing_directory() -> None:
    """A missing/renamed UNIS CycleCount folder must not fail the sensor."""
    context = dagster.build_sensor_context()
    sftp_client = mock.Mock()
    sftp_client.chdir.side_effect = FileNotFoundError("/CycleCount")
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client

    result = definitions.unis_cyclecount(context, unis_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


def test_unis_cyclecount_sensor_ignores_files_the_loader_would_not_glob() -> (
    None
):
    """Tests that a non-`.xlsx` file in the folder cannot move the cursor.

    The sensor's cursor calculation must stay in sync with the loader's own
    `*.xlsx` glob, or a stray file (e.g. an Excel lock file like
    `~$Book.xlsx`) could fire an empty run that still advances the cursor,
    permanently masking a genuinely new delivery with an older mtime.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["cyclecount.xlsx", "readme.txt"],
        modified_times=[1755000000, 1755999999],
    )

    result = definitions.unis_cyclecount(context, unis_sftp_resource=resource)

    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "1755000000"


def test_unis_cyclecount_sensor_ignores_excel_lock_file() -> None:
    """Tests that an Excel lock file alone yields a skip, not a run.

    A folder containing only an Excel temporary lock file (`~$Book.xlsx`,
    which matches the `*.xlsx` glob but is not a real delivery) must not
    fire an empty run or advance the cursor - `dagster.SkipReason` carries
    no cursor, so a skip here proves the lock file never entered the
    sensor's cursor calculation at all.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["~$Book.xlsx"], modified_times=[100]
    )

    result = definitions.unis_cyclecount(context, unis_sftp_resource=resource)

    assert isinstance(result, dagster.SkipReason)


def test_unis_cyclecount_sensor_ignores_excel_lock_file_alongside_a_real_one() -> (
    None
):
    """Tests that a lock file newer than a real delivery cannot move the cursor.

    Without the exclusion, `~$Book.xlsx`'s later mtime would become the
    sensor's cursor, permanently masking `cyclecount.xlsx` (the genuine,
    older delivery) once it advances past it.
    """
    context = dagster.build_sensor_context()
    resource = _utils.build_mock_sftp_resource(
        ["cyclecount.xlsx", "~$Book.xlsx"],
        modified_times=[1755000000, 1755999999],
    )

    result = definitions.unis_cyclecount(context, unis_sftp_resource=resource)

    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "1755000000"


def _build_directory_aware_sftp_resource(
    attrs_by_directory: dict[str, list[mock.Mock]],
) -> mock.Mock:
    """Returns a mock SFTP resource whose `listdir_attr` depends on `chdir`.

    Unlike `_utils.build_mock_sftp_resource`, this lets each watched
    directory return different entries - needed to prove
    `universal_inventory_sensor` now considers more than one directory.
    """
    sftp_client = mock.Mock()

    def _fake_chdir(directory: str) -> None:
        sftp_client.listdir_attr.return_value = attrs_by_directory.get(
            directory, []
        )

    sftp_client.chdir.side_effect = _fake_chdir
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client
    return resource


def test_universal_inventory_sensor_fires_for_cyclecount_only_delivery() -> (
    None
):
    """A file landing only in `Universal/CycleCount` must still fire a run.

    `_universal_inventory_job` loads both `Universal` and
    `Universal/CycleCount` (see `_constants.UNIVERSAL_CONFIGS`), but the
    sensor used to watch only `Universal`. `_list_attr`'s directory-entry
    exclusion (a correct fix on its own) removed the only thing that used
    to make this work: the `CycleCount` subdirectory entry's own `st_mtime`
    bumping `Universal`'s listing whenever a file was dropped inside it.
    """
    context = dagster.build_sensor_context()
    resource = _build_directory_aware_sftp_resource(
        {
            "/Universal": [],
            "/Universal/CycleCount": [
                mock.Mock(
                    filename="cc_20260821.csv",
                    st_mtime=1755000000,
                    st_mode=stat.S_IFREG | 0o644,
                )
            ],
        }
    )

    result = definitions.universal_inventory_sensor(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert result.run_requests[0].run_key == "loading_universal__1755000000"
    assert result.cursor == "1755000000"


def test_universal_inventory_sensor_tolerates_missing_cyclecount_directory() -> (
    None
):
    """A not-yet-created `CycleCount` subdirectory must not fail the sensor.

    `chdir` into a directory that does not exist on the SFTP server raises
    `FileNotFoundError`; the sensor must treat that the same as an empty
    directory rather than propagating the error, so a real delivery into
    `Universal` still fires normally.
    """
    context = dagster.build_sensor_context()
    sftp_client = mock.Mock()

    def _fake_chdir(directory: str) -> None:
        if directory == "/Universal/CycleCount":
            raise FileNotFoundError(directory)
        sftp_client.listdir_attr.return_value = [
            mock.Mock(
                filename="universal_20260821.csv",
                st_mtime=1755000000,
                st_mode=stat.S_IFREG | 0o644,
            )
        ]

    sftp_client.chdir.side_effect = _fake_chdir
    resource = mock.Mock()
    resource.get_client.return_value = sftp_client

    result = definitions.universal_inventory_sensor(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "1755000000"


def test_universal_inventory_sensor_ignores_files_each_loader_would_not_glob() -> (
    None
):
    """A file that a directory's own loader would not glob cannot move the cursor.

    Each directory in `_constants.UNIVERSAL_CONFIGS` is watched with that
    config's own `.pattern`, not a hardcoded one - a stray non-`.csv` file
    in either `Universal` or `Universal/CycleCount` must not fire an empty
    run that still advances the cursor, permanently masking a genuinely new
    delivery with an older mtime.
    """
    context = dagster.build_sensor_context()
    resource = _build_directory_aware_sftp_resource(
        {
            "/Universal": [
                mock.Mock(
                    filename="inventory.csv",
                    st_mtime=1755000000,
                    st_mode=stat.S_IFREG | 0o644,
                ),
                mock.Mock(
                    filename="readme.txt",
                    st_mtime=1755999999,
                    st_mode=stat.S_IFREG | 0o644,
                ),
            ],
            "/Universal/CycleCount": [],
        }
    )

    result = definitions.universal_inventory_sensor(
        context, multiple_sftp_resource=resource
    )

    assert isinstance(result, dagster.SensorResult)
    assert result.cursor == "1755000000"
