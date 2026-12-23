"""Sensors for the SharePoint export module."""

from typing import Any

import dagster_snowflake

import dagster
from sharkninja.common import env_id
from sharkninja.sharepoint_export import _constants


def build_consensus_snapshot_sensor(
    job: Any,
) -> dagster.SensorDefinition:
    """A sensor that triggers the consensus snapshot export when a new period appears."""

    @dagster.sensor(
        name=f"{_constants.DOMAIN}_consensus_snapshot_sensor",
        job=job,
        minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
        default_status=env_id.default_sensor_status,
    )
    def _sensor(
        context: dagster.SensorEvaluationContext,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> dagster.SensorResult:
        """Polls Snowflake for the latest consensus period and triggers on change."""
        sql = (_constants.SQL_DIR / "detect_consensus_period.sql").read_text()
        sql = sql.format(Database=_constants.DATABASE_NAME)
        with snowflake.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(sql)
            row = cursor.fetchone()
        if not row:
            context.log.info("No consensus period found, skipping.")
            return dagster.SensorResult(run_requests=[])
        current_year = int(row[0])
        current_month = int(row[1])
        current_key = f"{current_year}-{current_month:02d}"
        previous_key = context.cursor
        if previous_key == current_key:
            context.log.info(
                f"Consensus period unchanged ({current_key}), skipping."
            )
            return dagster.SensorResult(run_requests=[])
        context.log.info(
            f"New consensus period detected: {current_key}"
            f" (previous: {previous_key or 'none'})"
        )
        run_config = dagster.RunConfig(
            ops={
                "consensus_snapshot_export": {
                    "config": {
                        "consensus_year": current_year,
                        "consensus_month": current_month,
                    }
                }
            }
        )
        return dagster.SensorResult(
            run_requests=[
                dagster.RunRequest(run_key=current_key, run_config=run_config)
            ],
            cursor=current_key,
        )

    return _sensor
