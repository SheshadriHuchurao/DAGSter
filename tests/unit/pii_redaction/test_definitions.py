# pylint: disable=protected-access
"""Definitions smoke tests: adhoc + recurring wiring and a safe schedule.

The domain ``Definitions`` intentionally carries no resources (the ``snowflake``
resource is injected by the root ``Definitions.merge``), so these assert on the
declared objects directly rather than resolving the repository.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import dagster
from sharkninja.common import env_id
from sharkninja.pii_redaction import definitions, sources
from sharkninja.pii_redaction.assets import recurring_redaction, redaction
from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop import definitions as tiktok_definitions
from sharkninja.zoom.assets import interaction_detail

_ZOOM_SENSOR = "recurring_pii_zoom_interaction_details_sensor"


def test_both_jobs_declared() -> None:
    """Both jobs declared."""
    names = {definitions._redaction_job.name, definitions._recurring_job.name}
    assert names == {"pii_redaction_adhoc", "pii_redaction_recurring"}


def test_both_assets_declared() -> None:
    """Both assets declared."""
    assert redaction.pii_redaction.key.to_user_string() == "pii_redaction"
    assert (
        recurring_redaction.recurring_pii_redaction.key.to_user_string()
        == "recurring_pii_redaction"
    )


def test_both_assets_are_source_partitioned() -> None:
    # No distinction between drivers: BOTH are source-partitioned, derived from
    # config. Ad-hoc = enabled keys; recurring = watermark-eligible keys.
    """Both assets are source partitioned."""
    adhoc = redaction.pii_redaction.partitions_def
    rec = recurring_redaction.recurring_pii_redaction.partitions_def
    assert isinstance(adhoc, dagster.StaticPartitionsDefinition)
    assert isinstance(rec, dagster.StaticPartitionsDefinition)
    assert adhoc.get_partition_keys() == redaction.ADHOC_KEYS
    assert rec.get_partition_keys() == recurring_redaction.WATERMARK_KEYS


def test_one_utc_schedule_per_source_with_config_cadence() -> None:
    """One env-aware utc schedule per source with config cadence."""
    scheds = {s.name: s for s in definitions._recurring_schedules}
    # One schedule per source that sets a cadence. Zoom sets none — it is
    # driven by the load sensor — so it must NOT appear here.
    assert set(scheds) == {
        "recurring_pii_sf_email_message_schedule",
        "recurring_pii_sf_ai_agent_message_schedule",
        "recurring_pii_sf_conversation_entry_schedule",
        "recurring_pii_sprout_social_message_schedule",
    }
    for sched in scheds.values():
        assert sched.default_status == env_id.default_schedule_status
        assert sched.execution_timezone == "UTC"
    assert (
        scheds["recurring_pii_sf_email_message_schedule"].cron_schedule
        == "0 * * * *"  # Salesforce: hourly
    )
    assert set(definitions.defs.schedules or []) == set(scheds.values())


def test_each_schedule_fires_its_own_partition_with_hourly_run_key() -> None:
    """Each schedule fires its own partition with hourly run key."""

    ctx = dagster.build_schedule_context(
        scheduled_execution_time=dt.datetime(
            2026, 7, 24, 15, 0, tzinfo=dt.timezone.utc
        )
    )
    req = definitions.recurring_run_request(
        "SF.EMAIL_MESSAGE", ctx.scheduled_execution_time
    )
    assert req.partition_key == "SF.EMAIL_MESSAGE"
    # HOUR-granular run_key so an hourly schedule is not deduped to once/day
    assert req.run_key == "SF.EMAIL_MESSAGE:2026-07-24T15"
    assert (
        req.tags["dagster/concurrency_key"] == "pii_redaction:SF.EMAIL_MESSAGE"
    )


def test_one_load_sensor_per_source_with_config_asset_key() -> None:
    """One load sensor per source with config asset key."""
    sensors = {s.name: s for s in definitions._load_sensors}
    tiktok = {
        f"recurring_pii_tiktok_shop_{shop.region}_{shop.brand}"
        "_messages_cx_sensor"
        for shop in tiktok_constants.SHOPS
    }
    assert set(sensors) == {_ZOOM_SENSOR} | tiktok
    assert set(definitions.defs.sensors or []) == set(sensors.values())
    for sensor in sensors.values():
        assert sensor.default_status == env_id.default_sensor_status
        assert [j.name for j in sensor.jobs] == ["pii_redaction_recurring"]
        # A burst of loads collapses into one tick. One tick makes one run.
        assert (
            sensor.minimum_interval_seconds
            == definitions._constants.LOAD_SENSOR_INTERVAL_SECONDS
        )


def test_load_sensor_fires_one_run_per_load() -> None:
    # Keyed on the LOAD's run id, not on a clock stamp: two loads in the same
    # hour (a retry, or a re-run) must produce two distinct run_keys, or the
    # second batch is deferred to the following load.
    """Load sensor fires one run per load."""
    key = "ZOOM.INTERACTION_DETAILS"
    first = definitions.load_run_request(key, "run-aaa", 1_770_000_000.0)
    second = definitions.load_run_request(key, "run-bbb", 1_770_000_000.0)

    assert first.partition_key == key
    assert first.run_key == "ZOOM.INTERACTION_DETAILS:load-run-aaa"
    assert first.run_key != second.run_key
    assert (
        first.tags["dagster/concurrency_key"]
        == "pii_redaction:ZOOM.INTERACTION_DETAILS"
    )


def test_load_sensor_keys_runless_events_by_timestamp() -> None:
    # A materialisation reported by hand from the UI carries RUNLESS_RUN_ID,
    # the empty string. Without a fallback every one of them would key to
    # "load-" and only the first would ever produce a run.
    """Load sensor keys runless events by timestamp."""
    key = "ZOOM.INTERACTION_DETAILS"
    first = definitions.load_run_request(key, "", 1_770_000_000.5)
    second = definitions.load_run_request(key, "", 1_770_000_001.5)

    assert (
        first.run_key == "ZOOM.INTERACTION_DETAILS:load-manual-1770000000.500"
    )
    assert first.run_key != second.run_key


def test_every_run_request_retries_on_failure() -> None:
    # Neither trigger re-attempts a failed run: a schedule waits for its next
    # tick, and a load sensor waits for the next materialisation, which for a
    # daily source is a day away. Without retries a transient Snowflake failure
    # leaves the window unredacted until then.
    """Every run request retries on failure."""
    scheduled = definitions.recurring_run_request(
        "SF.EMAIL_MESSAGE",
        dt.datetime(2026, 7, 24, 15, 0, tzinfo=dt.timezone.utc),
    )
    sensed = definitions.load_run_request(
        "ZOOM.INTERACTION_DETAILS", "run-aaa", 1_770_000_000.0
    )
    for request in (scheduled, sensed):
        assert request.tags["dagster/max_retries"] == str(
            definitions._constants.RUN_RETRIES
        )
        assert request.tags["dagster/retry_strategy"] == "FROM_FAILURE"


def _tick(
    instance: dagster.DagsterInstance, cursor: "str | None"
) -> "tuple[list[Any], str | None]":
    """The results and cursor from one real tick of the load sensor.

    Drives the sensor's own wrapped evaluation function, which is what
    performs the event fetch and the positional parameter binding.
    ``evaluate_tick`` would additionally validate the partitioned run request
    against a resolved repository, and this domain's ``Definitions`` carries no
    resources by design (the ``snowflake`` resource arrives via the root
    ``Definitions.merge``), so it cannot resolve one here.
    """
    sensor = _zoom_sensor()
    context = dagster.build_sensor_context(
        instance=instance, sensor_name=sensor.name, cursor=cursor
    )
    results = list(sensor._evaluation_fn(context))
    return results, context._cursor


def test_load_sensor_binds_its_parameters_by_position() -> None:
    # Dagster binds an asset sensor's two parameters BY POSITION, not by name
    # or annotation, so swapping them still type-checks and still lints while
    # breaking every tick in production. Every other test here calls the pure
    # helper, which cannot catch that; this one evaluates the sensor for real.
    """Load sensor binds its parameters by position."""
    asset_key = dagster.AssetKey("interaction_details_table")
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=asset_key)
        )
        # The first tick adopts the position instead of redacting, so drive a
        # second one with the cursor it left behind.
        _, cursor = _tick(instance, None)
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=asset_key)
        )
        results, _ = _tick(instance, cursor)

    assert len(results) == 1
    request = results[0]
    assert isinstance(request, dagster.RunRequest)
    assert request.partition_key == "ZOOM.INTERACTION_DETAILS"
    # A runless event carries no run id, so the key falls back to the event
    # timestamp — reaching it at all proves asset_event really was the event
    # and not the context, which is what a swapped parameter order would give.
    assert request.run_key is not None
    assert request.run_key.startswith("ZOOM.INTERACTION_DETAILS:load-manual-")


def test_first_tick_outside_production_adopts_the_position() -> None:
    # A sensor appearing in a new deployment starts with an empty cursor, which
    # Dagster reads as "no after_storage_id" and answers with the newest
    # materialisation EVER recorded. Firing on it would launch a real redaction
    # on every branch deployment minutes after the code location loads, and
    # branch deployments do run sensors (only DEV defaults to STOPPED).
    """First tick outside production adopts the position."""
    asset_key = dagster.AssetKey("interaction_details_table")
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=asset_key)
        )
        results, cursor = _tick(instance, None)

    assert [type(result) for result in results] == [dagster.SkipReason]
    # The cursor still advances, so the pre-existing event is not replayed.
    assert cursor


def test_first_tick_in_production_redacts_instead_of_skipping(
    monkeypatch: Any,
) -> None:
    # Production's cursor is empty exactly at rollout — the day this source
    # still has no working trigger — so adopting the position there would defer
    # that load's rows to the next load, which is the delay this sensor exists
    # to remove. The run is idempotent, so a redundant catch-up is cheap.
    """First tick in production redacts instead of skipping."""
    monkeypatch.setattr(env_id, "environment", env_id.Environment.PROD)
    asset_key = dagster.AssetKey("interaction_details_table")
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=asset_key)
        )
        results, _ = _tick(instance, None)

    assert [type(result) for result in results] == [dagster.RunRequest]
    assert results[0].partition_key == "ZOOM.INTERACTION_DETAILS"


def test_sensor_watches_an_asset_key_that_actually_exists() -> None:
    # The sensor is keyed on an asset owned by the zoom domain. Keying on a
    # string means a rename there would silently stop the redaction from ever
    # being triggered, so fail here instead of in production.
    """Sensor watches an asset key that actually exists."""
    configured = sources.REDACTION_CONFIGS[
        "ZOOM.INTERACTION_DETAILS"
    ].source_asset_key
    assert configured is not None
    assert (
        dagster.AssetKey(configured)
        == interaction_detail.interaction_details_table.key
    )
    assert _zoom_sensor().asset_key == dagster.AssetKey(configured)


def test_tiktok_sensors_watch_the_messages_load_of_their_own_shop() -> None:
    # Each storefront's redaction follows that storefront's messages load, so
    # a renamed load asset would silently stop its redaction.
    """TikTok sensors watch the messages load of their own shop."""
    tiktok_keys = {
        key for asset in tiktok_definitions.all_assets for key in asset.keys
    }
    for shop in tiktok_constants.SHOPS:
        table = shop.tables["messages"].table
        expected = dagster.AssetKey(
            f"{shop.region}_{shop.brand}_load_messages_to_snowflake"
        )
        assert sources.REDACTION_CONFIGS[table].source_asset_key == (
            expected.to_user_string()
        )
        assert expected in tiktok_keys


def _zoom_sensor() -> dagster.AssetSensorDefinition:
    """The Zoom load sensor. The sensor-behaviour tests use it."""
    return next(s for s in definitions._load_sensors if s.name == _ZOOM_SENSOR)
