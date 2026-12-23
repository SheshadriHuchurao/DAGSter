"""Component for exporting DTC reports to SFTP destinations."""

import dataclasses
import datetime
import logging
from typing import Any, Final

import pandas as pd

import dagster as dg
from sharkninja.common import env_id, sftp
from sharkninja.components import _export_utils

_TIMESTAMP_FORMAT: Final = _export_utils.TIMESTAMP_FORMAT
_DEFAULT_TIMEZONE: Final = "America/New_York"


class SftpReportSpec(dg.Model):
    """Configuration for a single SFTP report export."""

    name: str
    query: str
    remote_dir: str
    file_format: str | None = None
    file_name_prefix: str | None = None
    use_week_ending_date: bool = False


class SftpExportComponent(dg.Component, dg.Resolvable, dg.Model):
    """Component for running DTC report exports to SFTP."""

    name: str
    reports: list[SftpReportSpec]
    schedule: str
    timezone: str
    host: str
    username: str
    password: str
    file_format: str = "xlsx"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Builds definitions for the DTC report export job and schedule."""
        schedule_name = f"{self.name}_schedule"
        sftp_resource_name = f"{self.name}_sftp"

        timestamp_op = _create_timestamp_op(self.name, self.timezone)
        report_ops = [
            _create_report_op(
                report=report,
                default_format=self.file_format,
                sftp_resource_name=sftp_resource_name,
            )
            for report in self.reports
        ]
        job = _export_utils.build_export_job(
            self.name, timestamp_op, report_ops
        )

        schedule = dg.ScheduleDefinition(
            name=schedule_name,
            cron_schedule=self.schedule,
            job=job,
            default_status=env_id.default_schedule_status,
            execution_timezone=self.timezone,
        )

        return dg.Definitions(
            jobs=[job],
            schedules=[schedule],
            resources={
                sftp_resource_name: sftp.Resource(
                    host=_resolve_sftp_value(self.host),
                    username=_resolve_sftp_value(self.username),
                    password=_resolve_sftp_value(self.password),
                )
            },
        )


def build_sftp_export_job(
    name: str,
    reports: list[SftpReportSpec],
    timezone: str,
    file_format: str = "xlsx",
) -> dg.JobDefinition:
    """Builds an SFTP export job for programmatic use.

    Args:
        name: Base name for the job (job will be named {name}_job).
        reports: List of report specifications to export.
        timezone: Timezone for timestamps.
        file_format: Default file format ('xlsx' or 'csv').

    Returns:
        A Dagster JobDefinition that exports reports to SFTP.
    """
    sftp_resource_name = f"{name}_sftp"

    timestamp_op = _create_timestamp_op(name, timezone)
    report_ops = [
        _create_report_op(
            report=report,
            default_format=file_format,
            sftp_resource_name=sftp_resource_name,
        )
        for report in reports
    ]
    return _export_utils.build_export_job(name, timestamp_op, report_ops)


def _slugify(value: str) -> str:
    """Slugified names for filenames."""
    return _export_utils.slugify(value)


def _create_timestamp_op(name: str, timezone: str) -> dg.OpDefinition:
    """Creates an op that generates a consistent timestamp for the job run."""
    op_name = f"{name}_generate_timestamp"

    @dg.op(name=op_name)
    def generate_timestamp() -> str:
        """Generates a timestamp for consistent filenames across all reports."""
        return _export_utils.current_timestamp(timezone)

    return generate_timestamp


def _create_report_op(
    report: SftpReportSpec,
    default_format: str,
    sftp_resource_name: str,
) -> dg.OpDefinition:
    """Creates an op for exporting a single report to SFTP."""

    @dg.op(
        name=f"export_{_slugify(report.name)}",
        required_resource_keys={sftp_resource_name, "snowflake"},
    )
    def report_op(context: dg.OpExecutionContext, timestamp: str) -> None:
        """Exports a single report to SFTP destination."""
        sftp_resource = getattr(context.resources, sftp_resource_name)
        snowflake_resource = context.resources.snowflake
        with snowflake_resource.get_connection() as connection:
            prepared = _prepare_report(
                connection=connection,
                report=report,
                timestamp=timestamp,
                default_format=default_format,
                logger=context.log,
            )
        # Connect only after the query so the SFTP session cannot idle out
        # and get closed by the server while Snowflake is still running.
        sftp_client = sftp_resource.get_client()
        try:
            base_dir = sftp_client.normalize(".")
            _upload_report(sftp_client, base_dir, prepared, context.log)
        finally:
            sftp_client.close()

    return report_op


def _normalize_remote_dir(remote_dir: str) -> str:
    """Normalized remote directory paths for SFTP uploads."""
    cleaned = remote_dir.strip().strip("/")
    return cleaned


def _get_week_ending_saturday() -> str:
    """Gets the most recent Saturday date in YYYYMMDD format."""
    today = datetime.date.today()
    days_since_saturday = (today.weekday() + 2) % 7
    saturday = today - datetime.timedelta(days=days_since_saturday)
    return saturday.strftime("%Y%m%d")


def _build_file_name(
    report: SftpReportSpec, timestamp: str, file_extension: str
) -> str:
    """Builds the filename for the report."""
    if report.file_name_prefix:
        if report.use_week_ending_date:
            date_str = _get_week_ending_saturday()
        else:
            date_str = timestamp.split("_")[0]
        return f"{report.file_name_prefix}_{date_str}.{file_extension}"
    return f"{_slugify(report.name)}_{timestamp}.{file_extension}"


def _build_remote_path(remote_dir: str, file_name: str) -> str:
    """Fully qualified remote path for the SFTP upload."""
    if remote_dir:
        return f"{remote_dir}/{file_name}"
    return file_name


def _resolve_sftp_value(value: str) -> str | dg.EnvVar:
    """Resolved SFTP credential values, supporting env var indirection."""
    return _export_utils.resolve_env_indirection(value)


def _ensure_remote_dir(
    sftp_client: Any,
    base_dir: str,
    remote_dir: str,
    logger: logging.Logger,
) -> None:
    """Ensured SFTP directories for uploads."""
    if not remote_dir:
        return
    parts = [part for part in remote_dir.strip("/").split("/") if part]
    try:
        sftp_client.chdir(base_dir)
    except OSError as error:
        logger.warning("Unable to chdir to base dir %s: %s", base_dir, error)
    for part in parts:
        try:
            sftp_client.chdir(part)
            logger.info("Remote directory exists: %s", part)
            continue
        except OSError:
            logger.info("Creating remote directory: %s", part)
        try:
            sftp_client.mkdir(part)
            sftp_client.chdir(part)
        except OSError as error:
            logger.error(
                "Failed to create remote directory %s: %s", part, error
            )
            if not _remote_path_exists(sftp_client, part):
                raise RuntimeError(
                    f"Unable to create remote directory for {part}"
                ) from error
    try:
        sftp_client.chdir(base_dir)
    except OSError as error:
        logger.warning("Unable to return to base dir %s: %s", base_dir, error)


def _dataframe_to_excel_bytes(dataframe: pd.DataFrame) -> bytes:
    """Excel payload bytes built from a dataframe."""
    payload, _ = _export_utils.build_payload(dataframe, "xlsx")
    return payload


def _dataframe_to_csv_bytes(dataframe: pd.DataFrame) -> bytes:
    """CSV payload bytes built from a dataframe."""
    payload, _ = _export_utils.build_payload(dataframe, "csv")
    return payload


def _dataframe_to_txt_bytes(dataframe: pd.DataFrame) -> bytes:
    """Pipe-delimited text payload bytes built from a dataframe."""
    payload, _ = _export_utils.build_payload(dataframe, "txt")
    return payload


def _remote_path_exists(sftp_client: Any, path: str) -> bool:
    """Checks whether a remote path exists."""
    try:
        sftp_client.stat(path)
        return True
    except FileNotFoundError:
        return False


def _upload_payload(
    sftp_client: Any,
    remote_path: str,
    payload: bytes,
    logger: logging.Logger,
) -> None:
    """Uploaded payloads to SFTP destinations."""
    logger.info("Uploading report to %s", remote_path)
    with sftp_client.file(remote_path, "wb") as remote_file:
        remote_file.write(payload)
    logger.info("Upload complete: %s", remote_path)


@dataclasses.dataclass(frozen=True)
class _PreparedReport:
    """Upload-ready payload and destination paths for a report."""

    payload: bytes
    remote_dir: str
    remote_path: str


def _prepare_report(
    connection: Any,
    report: SftpReportSpec,
    timestamp: str,
    default_format: str,
    logger: logging.Logger,
) -> _PreparedReport:
    """Query results converted into an upload-ready report payload."""
    logger.info("Querying Snowflake for report '%s'", report.name)
    dataframe = pd.read_sql(report.query, connection)
    logger.info("Snowflake query complete for report '%s'", report.name)
    logger.info(
        "Loaded data into dataframe with %s rows and %s columns.",
        dataframe.shape[0],
        dataframe.shape[1],
    )
    file_format = _normalize_file_format(report.file_format, default_format)
    payload, file_extension = _build_payload(dataframe, file_format)
    logger.info(
        "Converted dataframe to %s payload (%s bytes).",
        file_format.upper(),
        len(payload),
    )
    file_name = _build_file_name(report, timestamp, file_extension)
    remote_dir = _normalize_remote_dir(report.remote_dir)
    remote_path = _build_remote_path(remote_dir, file_name)
    return _PreparedReport(
        payload=payload,
        remote_dir=remote_dir,
        remote_path=remote_path,
    )


def _upload_report(
    sftp_client: Any,
    base_dir: str,
    prepared: _PreparedReport,
    logger: logging.Logger,
) -> None:
    """Delivery of a prepared report payload to its SFTP destination."""
    _ensure_remote_dir(sftp_client, base_dir, prepared.remote_dir, logger)
    _clean_remote_dir(sftp_client, base_dir, prepared.remote_dir, logger)
    _upload_payload(
        sftp_client,
        prepared.remote_path,
        prepared.payload,
        logger,
    )


def _normalize_file_format(
    report_format: str | None, default_format: str
) -> str:
    """Normalized file format for export payloads."""
    file_format = (report_format or default_format).strip().lower()
    if file_format not in {"xlsx", "csv", "txt"}:
        raise ValueError(f"Unsupported file format: {file_format}")
    return file_format


def _build_payload(
    dataframe: pd.DataFrame, file_format: str
) -> tuple[bytes, str]:
    """Payload and file extension for the chosen format."""
    if file_format == "csv":
        return _dataframe_to_csv_bytes(dataframe), "csv"
    if file_format == "txt":
        return _dataframe_to_txt_bytes(dataframe), "txt"
    return _dataframe_to_excel_bytes(dataframe), "xlsx"


def _clean_remote_dir(
    sftp_client: Any,
    base_dir: str,
    remote_dir: str,
    logger: logging.Logger,
) -> None:
    """Removes existing files in the remote directory before upload."""
    if not remote_dir:
        return
    target_dir = f"{base_dir}/{remote_dir}".replace("//", "/")
    try:
        sftp_client.chdir(target_dir)
    except OSError as error:
        logger.warning(
            "Unable to chdir to remote dir %s: %s", target_dir, error
        )
        return
    for file_name in sftp_client.listdir():
        if file_name in (".", ".."):
            continue
        try:
            sftp_client.remove(file_name)
            logger.info("Removed existing file: %s", file_name)
        except OSError as error:
            logger.warning("Unable to remove file %s: %s", file_name, error)
    try:
        sftp_client.chdir(base_dir)
    except OSError as error:
        logger.warning("Unable to return to base dir %s: %s", base_dir, error)
