"""Dagster definitions for OMD export to SFTP."""

from pathlib import Path

import dagster
from sharkninja.common import env_id, sftp
from sharkninja.components import sftp_export_component
from sharkninja.omd_export import _constants


def _load_sql(file_name: str) -> str:
    """Loads a SQL query from the sql directory."""
    sql_path = Path(__file__).parent / "sql" / file_name
    return sql_path.read_text(encoding="utf-8")


_reports = [
    sftp_export_component.SftpReportSpec(
        name="OMD Benelux",
        query=_load_sql("omd_benelux.sql"),
        remote_dir="omd_benelux",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Poland",
        query=_load_sql("omd_poland.sql"),
        remote_dir="omd_poland",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Nordic",
        query=_load_sql("omd_nordic.sql"),
        remote_dir="omd_nordic",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Italy/Spain",
        query=_load_sql("omd_italy_spain.sql"),
        remote_dir="omd_italy_spain",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Nordics DA and CVR Data",
        query=_load_sql("omd_nordics_da_cvr.sql"),
        remote_dir="omd_nordics_da_cvr",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Italy/Spain DA and CVR Data",
        query=_load_sql("omd_italy_spain_da_cvr.sql"),
        remote_dir="omd_italy_spain_da_cvr",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Benelux DA and CVR Data",
        query=_load_sql("omd_benelux_da_cvr.sql"),
        remote_dir="omd_benelux_da_cvr",
    ),
    sftp_export_component.SftpReportSpec(
        name="OMD Poland DA and CVR Data",
        query=_load_sql("omd_poland_da_cvr.sql"),
        remote_dir="omd_poland_da_cvr",
    ),
]

_omd_export_job = sftp_export_component.build_sftp_export_job(
    name=_constants.DOMAIN,
    reports=_reports,
    timezone=_constants.TIMEZONE,
    file_format=_constants.DEFAULT_FILE_FORMAT,
)

_omd_export_schedule = dagster.ScheduleDefinition(
    job=_omd_export_job,
    name=f"{_constants.DOMAIN}_schedule",
    cron_schedule=_constants.SCHEDULE_CRON,
    execution_timezone=_constants.TIMEZONE,
    default_status=env_id.default_schedule_status,
)

defs = dagster.Definitions(
    jobs=[_omd_export_job],
    schedules=[_omd_export_schedule],
    resources={
        f"{_constants.DOMAIN}_sftp": sftp.Resource(
            host=dagster.EnvVar("OMD_SFTP_HOST"),
            username=dagster.EnvVar("OMD_SFTP_USER"),
            password=dagster.EnvVar("OMD_SFTP_PASSWORD"),
        ),
    },
)
