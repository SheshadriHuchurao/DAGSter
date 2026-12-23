"""In this module is the whole asset chain for one CSV report on SFTP.

A family supplies how its delivery is found and read; everything else, from
the download to the `COPY INTO`, is the same for every family.
"""

import dataclasses
import logging
import pathlib
from collections.abc import Callable, Iterator
from typing import Final, Union

import pandas as pd

import dagster
from sharkninja.common import constants, division, sftp, utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    _report_columns,
    _sftp_family,
)

_DOWNLOAD_ROOT: Final = pathlib.Path("./tmp_sftp_reports")

Logger = Union[logging.Logger, dagster.DagsterLogManager]


@dataclasses.dataclass(frozen=True)
class SftpAccount:
    """The SFTP account a report is downloaded from.

    Attributes:
        resource_key: The account's Dagster resource.
        pool: The concurrency pool every download from it takes.
        retry_policy: How a refused session is retried.
    """

    resource_key: str
    pool: str
    retry_policy: dagster.RetryPolicy


# Shared by several 3PLs, so a session refused while another holds it is
# expected.
CAFTP: Final = SftpAccount(
    resource_key="multiple_sftp_resource",
    pool=_constants.CAFTP_SFTP_POOL,
    retry_policy=_constants.CAFTP_RETRY_POLICY,
)


@dataclasses.dataclass(frozen=True)
class ReportSpec:
    """What one family's report needs from the shared chain.

    Attributes:
        identifier: Names every asset and the Snowflake table.
        partitions_def: The report's partitions.
        find_delivered_file: This partition's remote path.
        read_report: One downloaded file as the table's rows.
        columns: The table's declared columns.
        partition_def: Where a partition's S3 object lives; the date layout
          when `None`.
        replacement: The partition's scope, for a load that replaces it.
    """

    identifier: str
    partitions_def: dagster.PartitionsDefinition
    find_delivered_file: Callable[
        [dagster.AssetExecutionContext, sftp.Resource], pathlib.Path
    ]
    read_report: Callable[[Logger, pathlib.Path], pd.DataFrame]
    columns: tuple[str, ...]
    partition_def: _sftp_family.PartitionDefBuilder | None = None
    replacement: _sftp_family.Replacement | None = None


def build_report_assets(
    spec: ReportSpec, account: SftpAccount
) -> list[dagster.AssetsDefinition]:
    """One report's four assets, in dependency order."""
    data_set = division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, spec.identifier
    )
    gzipped_name = f"{spec.identifier}_gzipped"

    def download_dir(context: dagster.AssetExecutionContext) -> pathlib.Path:
        """A directory only this run of this report writes into."""
        return _DOWNLOAD_ROOT / spec.identifier / context.run_id

    @dagster.asset(
        name=f"{spec.identifier}_local",
        compute_kind=constants.SFTP,
        partitions_def=spec.partitions_def,
        pool=account.pool,
        retry_policy=account.retry_policy,
        required_resource_keys={account.resource_key},
    )
    def report_local(context: dagster.AssetExecutionContext) -> pathlib.Path:
        """A delivered report on the local file system."""
        sftp_resource = getattr(context.resources, account.resource_key)
        remote_path = spec.find_delivered_file(context, sftp_resource)
        context.log.info(
            f"Downloading `{remote_path}` for partition "
            f"{context.partition_key}, to load into {target_table(data_set)}"
        )
        return utils.download_file_from_sftp(
            context, remote_path, sftp_resource, download_dir(context)
        )

    @dagster.asset(
        name=gzipped_name,
        partitions_def=spec.partitions_def,
        ins={
            "downloaded_file_path": dagster.AssetIn(f"{spec.identifier}_local")
        },
        check_specs=[_report_columns.columns_are_declared_spec(gzipped_name)],
        output_required=True,
    )
    def report_gzipped(
        context: dagster.AssetExecutionContext,
        downloaded_file_path: pathlib.Path,
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A delivered report as a gzipped CSV file, ready to load."""
        data_frame = _read(context, spec, data_set, downloaded_file_path)
        if data_frame.empty:
            context.log.warning(
                f"`{downloaded_file_path.name}` has no rows; the partition "
                "will hold none."
            )
        csv_file_path = utils.write_data_frame_to_csv(
            data_frame,
            download_dir(context) / f"{data_set.data_set_name.hyphenated}.csv",
        )
        yield _report_columns.columns_are_declared(
            gzipped_name, spec.columns, list(data_frame.columns)
        )
        yield dagster.Output(utils.gzip_file_deterministically(csv_file_path))

    return [
        report_local,
        report_gzipped,
        *_sftp_family.build_downstream_assets(
            spec.identifier,
            spec.partitions_def,
            data_set,
            download_dir,
            _sftp_family.OneFileLoad(
                partition_def=spec.partition_def, replacement=spec.replacement
            ),
        ),
    ]


def target_table(data_set: division.PartitionedDataSetDef) -> str:
    """The table a report loads into, as `SCHEMA.TABLE`. The database comes
    from `SNOWFLAKE_DATABASE`, so it differs per environment."""
    return f"{data_set.domain_name}.{data_set.data_set_name}".upper()


def _read(
    context: dagster.AssetExecutionContext,
    spec: ReportSpec,
    data_set: division.PartitionedDataSetDef,
    file_path: pathlib.Path,
) -> pd.DataFrame:
    """One downloaded file as the table's rows. A read failure names the
    file, the partition and the table, which the pandas error does not.

    Raises:
        dagster.Failure: When the file is empty or cannot be parsed.
    """
    try:
        return spec.read_report(context.log, file_path)
    except (pd.errors.EmptyDataError, pd.errors.ParserError) as error:
        size = file_path.stat().st_size
        raise dagster.Failure(
            description=(
                f"Cannot read `{file_path.name}` ({size} bytes) for partition "
                f"{context.partition_key} of {target_table(data_set)}: "
                f"{error}. {_next_step(error)}"
            ),
            metadata={
                "file_name": file_path.name,
                "file_size_bytes": size,
                "partition": str(context.partition_key),
                "table": target_table(data_set),
            },
        ) from error


def _next_step(error: Exception) -> str:
    """What to do about a read failure. A parse error can come from a layout
    change, which the reader must then follow."""
    if isinstance(error, pd.errors.EmptyDataError):
        return "The 3PL must send the file again. Then re-run this partition."
    return (
        "Compare the file with the expected columns. If the 3PL changed the "
        "layout, update the reader. If not, ask the 3PL to send it again."
    )
