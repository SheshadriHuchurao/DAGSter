"""In this module are the assets for the two Motivational reports.

Each report's chain is SFTP -> local -> gzipped CSV -> S3 -> Snowflake, and a
partition's load replaces the rows of its merchant's date.
"""

import functools
from typing import Final

import dagster
from sharkninja.common import division
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import (
    _sftp_family,
    _sftp_report_chain,
)
from sharkninja.third_party_logistics.families.motivational import (
    _constants as motivational_constants,
)
from sharkninja.third_party_logistics.families.motivational import (
    deliveries,
    partitions,
    report,
)

_FILE_NAME_COLUMN: Final = "_file_name"


def data_set_def(
    config: motivational_constants.MotivationalReportConfig,
) -> division.PartitionedDataSetDef:
    """The data set one report's rows land in."""
    return division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, config.identifier
    )


def replacement(
    config: motivational_constants.MotivationalReportConfig,
) -> _sftp_family.Replacement:
    """A partition's load replacing every row whose name starts with its
    merchant's stem and date, e.g. `735_cycle_counts_20260925`."""
    return _sftp_family.Replacement(
        columns=config.columns,
        file_name_column=_FILE_NAME_COLUMN,
        scope=lambda context, _names: [
            _sftp_family.name_starts_with_sql(
                _FILE_NAME_COLUMN,
                config.date_prefix(
                    partitions.partition_merchant_id(context),
                    partitions.partition_date(context),
                ),
            )
        ],
        delivered_name=deliveries.delivered_name,
    )


def _spec(
    config: motivational_constants.MotivationalReportConfig,
) -> _sftp_report_chain.ReportSpec:
    """What the shared chain needs to load one report."""
    return _sftp_report_chain.ReportSpec(
        identifier=config.identifier,
        partitions_def=partitions.partitions_def(config),
        find_delivered_file=lambda context, sftp_resource: (
            deliveries.find_delivered_file(context, config, sftp_resource)
        ),
        read_report=lambda logger, file_path: report.read_report(
            logger, file_path, config
        ),
        columns=config.columns,
        # One object per merchant per date, so one merchant never
        # overwrites another's rows.
        partition_def=functools.partial(
            partitions.build_partition_def, data_set_def(config)
        ),
        replacement=replacement(config),
    )


def build_report_assets(
    config: motivational_constants.MotivationalReportConfig,
) -> list[dagster.AssetsDefinition]:
    """One report's four assets, in dependency order."""
    return _sftp_report_chain.build_report_assets(
        _spec(config), _sftp_report_chain.CAFTP
    )


MOTIVATIONAL_MIGRATED_ASSETS: Final[list[dagster.AssetsDefinition]] = [
    asset
    for config in motivational_constants.CONFIGS
    for asset in build_report_assets(config)
]
