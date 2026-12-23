"""In this module are the assets for the two Universal reports.

Each report's chain is SFTP -> local -> gzipped CSV -> S3 -> Snowflake. A
date can have several files; each is copied from its own object, and one
transaction replaces the partition's rows with all of them.
"""

import dataclasses
import datetime
import functools
import pathlib
from collections.abc import Iterator
from typing import Final, Union

import dagster
from sharkninja.common import constants, division, sftp, utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    _report_columns,
    _sftp_family,
)
from sharkninja.third_party_logistics.families.universal import (
    _constants as universal_constants,
)
from sharkninja.third_party_logistics.families.universal import (
    deliveries,
    partitions,
    report,
)

_DOWNLOAD_ROOT: Final = pathlib.Path("./tmp_universal_family")

_FILE_NAME_COLUMN: Final = "_file_name"


@dataclasses.dataclass(frozen=True)
class DateFile:
    """One file of the date, on its way to Snowflake.

    Attributes:
        delivery: The file as delivered.
        path: Its local copy: the download, then the gzipped CSV.
    """

    delivery: deliveries.Delivery
    path: pathlib.Path


def data_set_def(
    config: universal_constants.UniversalReportConfig,
) -> division.PartitionedDataSetDef:
    """The data set one report's rows land in."""
    return division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, config.identifier
    )


def _download_dir(
    config: universal_constants.UniversalReportConfig,
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """A directory only this run of this report writes into."""
    return _DOWNLOAD_ROOT / config.identifier / context.run_id


def _object(
    data_set: division.PartitionedDataSetDef,
    context: dagster.AssetExecutionContext,
    date_file: DateFile,
) -> partitions.FilePartitionDef:
    """Where one of this date's files lives in S3."""
    return partitions.FilePartitionDef(
        data_set_def=data_set,
        date=datetime.date.fromisoformat(context.partition_key),
        file_name=date_file.delivery.name,
    )


def uploads(
    data_set: division.PartitionedDataSetDef,
    context: dagster.AssetExecutionContext,
    date_files: list[DateFile],
) -> list[tuple[division.PartitionDef, pathlib.Path]]:
    """Each file of the date and the object it is uploaded to."""
    return [
        (_object(data_set, context, date_file), date_file.path)
        for date_file in date_files
    ]


def replacement(
    config: universal_constants.UniversalReportConfig,
) -> _sftp_family.Replacement:
    """A partition's load replacing its date's rows, or for cycle count
    the rows of the files it loads."""
    whole_date = config.identifier in universal_constants.LATEST_DELIVERY_ONLY
    return _sftp_family.Replacement(
        columns=config.columns,
        file_name_column=_FILE_NAME_COLUMN,
        scope=lambda context, names: [
            (
                _sftp_family.name_starts_with_sql(
                    _FILE_NAME_COLUMN,
                    config.date_prefix(
                        datetime.date.fromisoformat(context.partition_key)
                    ),
                )
                if whole_date
                else _sftp_family.name_in_sql(_FILE_NAME_COLUMN, names)
            )
        ],
    )


def load(
    config: universal_constants.UniversalReportConfig,
    data_set: division.PartitionedDataSetDef,
    table_load: _sftp_family.TableLoad,
) -> dagster.MaterializeResult:
    """The partition's rows replaced by every file of the date, and the
    files it loaded, for the backstop."""
    date_files: list[DateFile] = table_load.gzipped
    result = _sftp_family.replace_files(
        table_load,
        data_set,
        replacement(config),
        [
            _sftp_family.ReplacingFile(
                _object(data_set, table_load.context, date_file),
                date_file.delivery.name,
                date_file.path,
            )
            for date_file in date_files
        ],
    )
    return dagster.MaterializeResult(
        metadata={
            **(result.metadata or {}),
            universal_constants.FILES_DIGEST: deliveries.files_digest(
                [date_file.delivery for date_file in date_files]
            ),
            "files": [date_file.delivery.name for date_file in date_files],
        }
    )


def build_report_assets(
    config: universal_constants.UniversalReportConfig,
) -> list[dagster.AssetsDefinition]:
    """One report's four assets, in dependency order."""
    identifier = config.identifier
    report_partitions_def = partitions.partitions_def()
    data_set = data_set_def(config)
    gzipped_name = f"{identifier}_gzipped"

    @dagster.asset(
        name=f"{identifier}_local",
        compute_kind=constants.SFTP,
        partitions_def=report_partitions_def,
        pool=_constants.CAFTP_SFTP_POOL,
        retry_policy=_constants.CAFTP_RETRY_POLICY,
    )
    def report_local(
        context: dagster.AssetExecutionContext,
        multiple_sftp_resource: sftp.Resource,
    ) -> list[DateFile]:
        """A date's delivered reports on the local file system."""
        found = deliveries.find_delivered_files(
            context, config, multiple_sftp_resource
        )
        local_paths = utils.download_files_from_sftp(
            context,
            [delivery.remote_path for delivery in found],
            multiple_sftp_resource,
            _download_dir(config, context) / "delivered",
        )
        return [
            DateFile(delivery, path)
            for delivery, path in zip(found, local_paths)
        ]

    @dagster.asset(
        name=gzipped_name,
        partitions_def=report_partitions_def,
        ins={"date_files": dagster.AssetIn(f"{identifier}_local")},
        check_specs=[_report_columns.columns_are_declared_spec(gzipped_name)],
        output_required=True,
    )
    def report_gzipped(
        context: dagster.AssetExecutionContext,
        date_files: list[DateFile],
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A date's delivered reports as gzipped CSV files, ready to load."""
        gzipped = []
        drifted = None
        for index, date_file in enumerate(date_files):
            data_frame = report.read_report(
                context.log, date_file.path, config
            )
            check = _report_columns.columns_are_declared(
                gzipped_name, config.columns, list(data_frame.columns)
            )
            drifted = drifted or (None if check.passed else check)
            csv_file_path = utils.write_data_frame_to_csv(
                data_frame,
                _download_dir(config, context) / "gzipped" / f"{index}.csv",
            )
            gzipped.append(
                dataclasses.replace(
                    date_file,
                    path=utils.gzip_file_deterministically(csv_file_path),
                )
            )
        # One drift check per asset, so a date reports its first drifted
        # file, or a pass.
        yield drifted or _report_columns.columns_are_declared(
            gzipped_name, config.columns, list(config.columns)
        )
        yield dagster.Output(gzipped)

    loading_assets = _sftp_family.build_loading_assets(
        identifier,
        report_partitions_def,
        data_set,
        functools.partial(_download_dir, config),
        _sftp_family.Loading(
            uploads=functools.partial(uploads, data_set),
            load=functools.partial(load, config, data_set),
        ),
    )
    return [report_local, report_gzipped, *loading_assets]


UNIVERSAL_MIGRATED_ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset
    for config in universal_constants.CONFIGS
    for asset in build_report_assets(config)
]
