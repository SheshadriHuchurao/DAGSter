"""In this module are the assets for the three Metro reports.

Each report's chain is SFTP -> local -> gzipped CSV -> S3 -> Snowflake. A
date can have several files; each is its own object, and one transaction
replaces the rows of the files being loaded, so every row keeps the name of
its file.
"""

import dataclasses
import pathlib
from collections.abc import Iterator
from typing import Any, Final, Union

import dagster
from sharkninja.common import constants, division, sftp, utils
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    _report_columns,
    _sftp_family,
)
from sharkninja.third_party_logistics.families.metro import (
    _constants as metro_constants,
)
from sharkninja.third_party_logistics.families.metro import (
    deliveries,
    loads,
    partitions,
    report,
)

_DOWNLOAD_ROOT: Final = pathlib.Path("./tmp_metro_family")

LOADED_FILES_ARE_DELIVERED_CHECK: Final = "loaded_files_are_delivered"


@dataclasses.dataclass(frozen=True)
class LocalFile:
    """One delivered file's local copy.

    Attributes:
        delivery: The file as listed on the SFTP site.
        path: The local copy.
    """

    delivery: deliveries.Delivery
    path: pathlib.Path


@dataclasses.dataclass(frozen=True)
class DateFiles:
    """A date's files on their way to Snowflake.

    Attributes:
        files: The files being loaded now.
        kept: The loaded files not being loaded now, whose rows are kept.
        orphaned: The kept files no longer anywhere on the SFTP site.
    """

    files: list[LocalFile]
    kept: loads.Files
    orphaned: list[str]


def data_set_def(
    config: metro_constants.MetroReportConfig,
) -> division.PartitionedDataSetDef:
    """The data set one report's rows land in."""
    return division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, config.identifier
    )


def build_report_assets(
    config: metro_constants.MetroReportConfig,
) -> list[dagster.AssetsDefinition]:
    """One report's four assets, in dependency order."""
    identifier = config.identifier
    report_partitions_def = partitions.partitions_def()
    data_set = data_set_def(config)
    gzipped_name = f"{identifier}_gzipped"
    table_name = f"{identifier}_snowflake_table"

    @dagster.asset(
        name=f"{identifier}_local",
        compute_kind=constants.SFTP,
        partitions_def=report_partitions_def,
        pool=_constants.CAFTP_SFTP_POOL,
        output_required=False,
        retry_policy=_constants.CAFTP_RETRY_POLICY,
    )
    def report_local(
        context: dagster.AssetExecutionContext,
        multiple_sftp_resource: sftp.Resource,
    ) -> Iterator[dagster.Output]:
        """A date's delivered reports on the local file system.

        Cycle counts are not taken every day, so a date with neither a file
        nor earlier rows skips the rest of the chain rather than failing a
        backfill.
        """
        date_files = fetch(context, config, multiple_sftp_resource)
        if date_files.files or date_files.kept:
            yield dagster.Output(date_files)

    @dagster.asset(
        name=gzipped_name,
        partitions_def=report_partitions_def,
        ins={"date_files": dagster.AssetIn(f"{identifier}_local")},
        check_specs=[_report_columns.columns_are_declared_spec(gzipped_name)],
        output_required=True,
    )
    def report_gzipped(
        context: dagster.AssetExecutionContext,
        date_files: DateFiles,
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A date's delivered reports as gzipped CSV files, in the table's
        column order, ready to load."""
        checks = []
        gzipped = []
        for index, local_file in enumerate(date_files.files):
            data_frame = report.read_report(
                context.log, local_file.path, config
            )
            delivered = list(data_frame.columns)
            checks.append(
                _report_columns.columns_are_declared(
                    gzipped_name, config.shape_of(delivered), delivered
                )
            )
            csv_file_path = utils.write_data_frame_to_csv(
                data_frame.reindex(columns=list(config.columns)),
                _download_dir(config, context) / "gzipped" / f"{index}.csv",
            )
            gzipped.append(
                dataclasses.replace(
                    local_file,
                    path=utils.gzip_file_deterministically(csv_file_path),
                )
            )
        # The asset declares one drift check, so a run reports its first
        # drifted file, or a pass.
        yield next(
            (check for check in checks if not check.passed),
            _report_columns.columns_are_declared(
                gzipped_name, config.columns, list(config.columns)
            ),
        )
        yield dagster.Output(dataclasses.replace(date_files, files=gzipped))

    return [
        report_local,
        report_gzipped,
        *_sftp_family.build_loading_assets(
            identifier,
            report_partitions_def,
            data_set,
            lambda context: _download_dir(config, context),
            _sftp_family.Loading(
                uploads=lambda context, date_files: [
                    (
                        file_object(data_set, context, local.delivery),
                        local.path,
                    )
                    for local in date_files.files
                ],
                load=lambda table_load: replace(config, data_set, table_load),
                check_specs=[
                    dagster.AssetCheckSpec(
                        name=LOADED_FILES_ARE_DELIVERED_CHECK,
                        asset=table_name,
                        blocking=False,
                        description=(
                            "Every file the table holds rows of is still "
                            "delivered"
                        ),
                    )
                ],
            ),
        ),
    ]


def replace(
    config: metro_constants.MetroReportConfig,
    data_set: division.PartitionedDataSetDef,
    table_load: _sftp_family.TableLoad,
) -> dagster.MaterializeResult:
    """A date's rows replaced by the files being loaded, and the files the
    partition now holds."""
    context = table_load.context
    date_files: DateFiles = table_load.gzipped
    replaced_metadata: dict[str, Any] = {}
    if date_files.files:
        table_load.client.create_table_declare_schema()
        objects = [
            file_object(data_set, context, gzipped_file.delivery)
            for gzipped_file in date_files.files
        ]
        fields = replace_fields(
            config,
            objects,
            _names_to_replace(context, config.identifier, date_files),
        )
        replaced = _sftp_family.Replaced(
            _sftp_family.destination_table(table_load.client, data_set),
            [local.delivery.file_name for local in date_files.files],
            [_sftp_family.s3_uri(object_) for object_ in objects],
            f"_file_name IN ({fields['file_names']})",
        )
        replaced.log_start(context)
        replaced_metadata = replaced.metadata(
            context,
            *_sftp_family.rows_changed(
                _sftp_family.run_in_transaction(
                    table_load, [("replace_metro_files", fields)]
                )[0]
            ),
        )
    if date_files.orphaned:
        context.log.warning(
            f"{context.partition_key} keeps the rows of files no longer "
            f"delivered: {date_files.orphaned}. Delete them by hand if they "
            "were withdrawn."
        )
    return dagster.MaterializeResult(
        check_results=[
            dagster.AssetCheckResult(
                check_name=LOADED_FILES_ARE_DELIVERED_CHECK,
                passed=not date_files.orphaned,
                severity=dagster.AssetCheckSeverity.ERROR,
                metadata={"orphaned": date_files.orphaned},
            )
        ],
        metadata={
            metro_constants.LOADED_FILES: dagster.MetadataValue.json(
                {
                    **date_files.kept,
                    **loads.as_files(
                        [local.delivery for local in date_files.files]
                    ),
                }
            ),
            **replaced_metadata,
        },
    )


def fetch(
    context: dagster.AssetExecutionContext,
    config: metro_constants.MetroReportConfig,
    multiple_sftp_resource: sftp.Resource,
) -> DateFiles:
    """This partition's files, listed and downloaded over one connection,
    and the loaded files it keeps."""
    loaded = loads.loaded_files(
        context.instance, config.identifier, context.partition_key
    )
    with deliveries.one_connection(
        context.log, multiple_sftp_resource
    ) as session:
        listing = deliveries.list_deliveries(context.log, config, session)
        found = listing.by_date.get(partitions.partition_date(context), [])
        context.log.info(
            f"{config.identifier} files for {context.partition_key}: "
            f"{[str(delivery.remote_path) for delivery in found]}"
        )
        local_paths = (
            utils.download_files_from_sftp(
                context,
                [delivery.remote_path for delivery in found],
                session,
                _download_dir(config, context) / "delivered",
            )
            if found
            else []
        )
    kept = {
        key: record
        for key, record in loaded.items()
        if key not in {delivery.key for delivery in found}
    }
    return DateFiles(
        files=[
            LocalFile(delivery, local_path)
            for delivery, local_path in zip(found, local_paths)
        ],
        kept=kept,
        orphaned=[
            kept[key][0] for key in loads.orphaned(kept, listing.present)
        ],
    )


def file_object(
    data_set: division.PartitionedDataSetDef,
    context: dagster.AssetExecutionContext,
    delivery: deliveries.Delivery,
) -> partitions.DeliveryPartitionDef:
    """Where one delivered file of this partition lives in S3."""
    return partitions.DeliveryPartitionDef(
        data_set_def=data_set,
        date=partitions.partition_date(context),
        file_name=delivery.file_name,
    )


def replace_fields(
    config: metro_constants.MetroReportConfig,
    objects: list[partitions.DeliveryPartitionDef],
    file_names: list[str],
) -> dict[str, str]:
    """The fields of `replace_metro_files.sql`."""
    return {
        "table_name": config.identifier,
        "stage_name": config.identifier,
        "columns": ", ".join(config.columns),
        "positions": ", ".join(
            f"${position}" for position in range(1, len(config.columns) + 1)
        ),
        "file_names": _sftp_family.sql_literals(file_names),
        "object_list": _sftp_family.sql_literals(
            [str(object_.path_relative_to_data_set) for object_ in objects]
        ),
    }


def _names_to_replace(
    context: dagster.AssetExecutionContext,
    identifier: str,
    date_files: DateFiles,
) -> list[str]:
    """The `_file_name`s whose rows the load replaces: only the files being
    loaded, under their current name and any name they last loaded under.

    A file merely missing from this listing keeps its rows.
    """
    loaded = loads.loaded_files(
        context.instance, identifier, context.partition_key
    )
    names = set()
    for local_file in date_files.files:
        names.add(local_file.delivery.file_name)
        if local_file.delivery.key in loaded:
            names.add(loaded[local_file.delivery.key][0])
    return sorted(names)


def _download_dir(
    config: metro_constants.MetroReportConfig,
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """A directory only this run of this report writes into."""
    return _DOWNLOAD_ROOT / config.identifier / context.run.run_id


REPORT_ASSETS: Final[dict[str, list[dagster.AssetsDefinition]]] = {
    config.identifier: build_report_assets(config)
    for config in metro_constants.CONFIGS
}

METRO_MIGRATED_ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset for assets in REPORT_ASSETS.values() for asset in assets
]
