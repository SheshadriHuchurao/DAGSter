"""Dagster definitions for shipments, returns, and refunds export to SFTP."""

from pathlib import Path

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.components import sftp_export_component
from sharkninja.shipments_returns_refunds_export import _constants


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the sql directory."""
    sql_path = Path(__file__).parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")


_reports = [
    sftp_export_component.SftpReportSpec(
        name="D2C Shipments Returns Refunds",
        query=_load_sql("d2c_shipments_returns_refunds.sql"),
        remote_dir="data.in",
        file_name_prefix="Sale_6922",
        use_week_ending_date=True,
    ),
]

_export_job = sftp_export_component.build_sftp_export_job(
    name=_constants.DOMAIN,
    reports=_reports,
    timezone=_constants.TIMEZONE,
    file_format=_constants.DEFAULT_FILE_FORMAT,
)

_export_schedule = dagster.ScheduleDefinition(
    job=_export_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    jobs=[_export_job],
    schedules=[_export_schedule],
    resources={
        f"{_constants.DOMAIN}_sftp": sftp.Resource(
            host=dagster.EnvVar("CIRCANA_SFTP_HOST"),
            username=dagster.EnvVar("CIRCANA_SFTP_USER"),
            password=dagster.EnvVar("CIRCANA_SFTP_PASSWORD"),
        ),
    },
)
