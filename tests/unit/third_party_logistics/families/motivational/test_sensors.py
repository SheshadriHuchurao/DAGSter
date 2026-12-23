"""In this module are tests for the Motivational sensors."""

import datetime
from unittest import mock

import dagster
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    partitions,
    sensors,
)


def test_the_sensor_window_is_bounded() -> None:
    """Directories accumulate years of files; history is a backfill."""
    earliest = sensors.earliest_date_a_tick_considers()
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()

    assert earliest >= datetime.date.fromisoformat(
        motivational_constants.PARTITION_START_DATE
    )
    assert (today - earliest).days <= (
        motivational_constants.SENSOR_LOOKBACK_DAYS
    )


def test_the_tick_requests_the_oldest_date_whichever_merchant() -> None:
    """Tests a newer delivery of the first merchant waits for an older one
    of the second."""
    config = motivational_constants.CYCLECOUNT_CONFIG
    first, second = config.merchants.accepted
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    delivered = {
        first: {today - datetime.timedelta(days=1)},
        second: {today - datetime.timedelta(days=3)},
    }

    with dagster.DagsterInstance.ephemeral() as instance, mock.patch.object(
        sensors.jobs, "skip_reason_if_either_report_runs", return_value=None
    ), mock.patch.object(
        sensors.deliveries, "undeclared_merchant_ids", return_value=[]
    ), mock.patch.object(
        sensors.deliveries,
        "delivered_dates",
        side_effect=lambda _log, _config, _sftp, merchant_id: delivered[
            merchant_id
        ],
    ):
        result = sensors.motivational_cyclecount_migrated(
            dagster.build_sensor_context(instance=instance),
            multiple_sftp_resource=mock.Mock(),
        )

    assert isinstance(result, dagster.SensorResult)
    assert [
        request.partition_key for request in result.run_requests or []
    ] == [partitions.partition_key(today - datetime.timedelta(days=3), second)]
