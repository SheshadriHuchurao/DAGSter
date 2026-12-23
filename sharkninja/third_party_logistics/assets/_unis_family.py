"""In this module is the loading shared by the two UNIS reports.

UNIS delivers a cycle count workbook to `/CycleCount` and an inventory
workbook to `/Inventory`, and the two differ only in the sheet they use, the
shape of the date in the file name and the columns they carry - so
everything except the config list is shared here. `build_report_assets`
generates one report's whole asset chain and `unis_assets_migrated` does
nothing but call it for each config.

The shape of the load is SFTP -> local -> CSV -> gzip -> S3 -> `COPY INTO`,
one Snowflake table per report, daily partitioned.

A partition's load replaces, in one transaction, the rows whose `_file_name`
starts with the report's stem and the partition's date, so a re-run or a changed resend
replaces rows rather than duplicating them.

Three deliberate differences from `unis_inventory`, the module this
replaces:

- Nothing is archived here. `unis_inventory` and `unis_assets` both call
  `sftp.archive` and both still run, so a third pipeline moving the same
  files would race them and leave whichever lost unable to find the
  delivery. This reads the inbox first and the report's archive second,
  which is also what makes a backfill of a past date work.
- Columns are declared rather than inferred. The deprecated pipeline creates
  its table from whatever header it finds, which is how the cycle count
  report changed shape unnoticed and left `UNIS_CYCLECOUNT` almost entirely
  NULL. `columns_are_declared` compares each delivery against the column
  list and reports drift.
- A file still being written is excluded by age rather than by a sleep, so a
  workbook mid-upload is never read.
"""

import datetime
import logging
import pathlib
import re
from collections.abc import Iterator
from typing import Final, Union

import pandas as pd

import dagster
from sharkninja.common import (
    constants,
    division,
    sftp,
    utils,
)
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_family

COLUMNS_ARE_DECLARED_CHECK: Final = "columns_are_declared"

_NON_ALPHANUMERIC: Final = re.compile(r"[^0-9a-z]+")

_DOWNLOAD_ROOT: Final = pathlib.Path("./tmp_unis_family")

_FILE_NAME_COLUMN: Final = "_file_name"


def partitions_def(
    config: _constants.UNISReportConfig,
) -> dagster.DailyPartitionsDefinition:
    """One report's daily partitions."""
    return dagster.DailyPartitionsDefinition(
        start_date=config.file_dates.first_partition,
        # The delivery for a date arrives on that date, so the current day's
        # partition has to exist for the sensor to have anything to request.
        end_offset=1,
    )


def replacement(
    config: _constants.UNISReportConfig,
) -> _sftp_family.Replacement:
    """A partition's load replacing every row whose name starts with the
    report's stem and the partition's date."""
    return _sftp_family.Replacement(
        columns=config.columns,
        file_name_column=_FILE_NAME_COLUMN,
        scope=lambda context, _names: [
            _sftp_family.name_starts_with_sql(
                _FILE_NAME_COLUMN,
                datetime.date.fromisoformat(context.partition_key).strftime(
                    config.file_dates.prefix
                ),
            )
        ],
    )


def data_set_def(
    config: _constants.UNISReportConfig,
) -> division.PartitionedDataSetDef:
    """The data set one report's rows land in.

    Args:
        config: The report's config, whose `identifier` names the table.

    Returns:
        The definition, whose `path` is the S3 prefix the partition's key
        hangs off.
    """
    return division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, config.identifier
    )


def normalize_column_name(name: str) -> str:
    """A workbook header's column name as the Snowflake table declares it.

    Snake casing is forced rather than stylistic. These reports deliver
    headers with spaces and dots in them (`Count Qty`, `Lot No.`), and
    `snowflake.Client._assemble_copy_into` joins the target column names
    into the `COPY INTO` UNQUOTED, so a table declaring `Count Qty` emits
    invalid SQL. Matching the spaced name instead is not an option either:
    `Client._normalize_column_name` only lowercases, so a spaced header
    would not match a snake cased column and would load as NULL.

    `utils.to_snake_case` leaves punctuation behind - `Lot No.` becomes
    `lot no.` - so this collapses any remaining run of non-alphanumeric
    characters into one underscore and trims the ends.

    Args:
        name: The column name as the workbook's header row spells it.

    Returns:
        The name in the form the table declares, so `Count Qty` becomes
        `count_qty` and `# Pallets` becomes `pallets`.
    """
    return _NON_ALPHANUMERIC.sub("_", utils.to_snake_case(name)).strip("_")


def delivery_date(file_name: str, date_pattern: str) -> Union[str, None]:
    """The delivery date a file name carries, as a partition key.

    Args:
        file_name: The delivered file's name.
        date_pattern: The report's `file_dates.pattern`, which captures the
          year, month and day in that order.

    Returns:
        The date as `yyyy-mm-dd`, or `None` when the name carries none -
        which is how the archives' several malformed names are skipped.
    """
    match = re.match(date_pattern, file_name)
    if not match:
        return None
    return "-".join(match.groups())


def read_report(
    logger: logging.Logger,
    file_path: pathlib.Path,
    config: _constants.UNISReportConfig,
) -> pd.DataFrame:
    """One delivered workbook as a frame the target table's columns name.

    Every column is read as text. Left to infer, pandas types a column of
    whole numbers that has one blank cell as `float64` and would write
    `12.0` where the workbook says `12`, and would strip the leading zero
    off an item code. Both tables' business columns are all `VARCHAR`, so
    typing is deferred to dbt, where an unparseable value can be dropped
    visibly.

    Pandas' own NA vocabulary is left on, unlike `_gxo_family`, so a
    delivered `NA`, `N/A` or `NULL` becomes a Snowflake NULL. That is what
    the deprecated pipeline does: it converts the workbook to CSV with
    pandas before loading, so the whole vocabulary is already NULL by the
    time the rows land, and `UNIS_INVENTORY` holds no such literal in any
    column of its history. GXO's source is a CSV its deprecated pipeline
    hands to Snowflake unparsed, which is why that family keeps the text.

    Values are stripped and a blank one becomes NULL for the same reason.
    Between them these two are what let the inventory report be compared
    against `UNIS_INVENTORY` row for row; anything a reader would rather
    have kept is a dbt question, not a landing one.

    Args:
        logger: Logger used to record what was read.
        file_path: The downloaded workbook.
        config: The report's config, for its sheet and its renames.

    Returns:
        The report's rows under `normalize_column_name`d column names, any
        rename in `_constants.UNIS_HEADER_RENAMES` applied, and every value
        stripped with a blank value as NULL. Nothing is added to the row.
    """
    logger.info(
        f"Reading sheet `{config.sheet_name}` of `{file_path.name}` "
        f"({file_path.stat().st_size:,} bytes)"
    )
    data_frame = pd.read_excel(
        file_path,
        sheet_name=config.sheet_name,
        dtype=str,
    )
    data_frame.columns = pd.Index(
        [normalize_column_name(str(column)) for column in data_frame.columns]
    )
    renames = _constants.UNIS_HEADER_RENAMES.get(config.identifier, {})
    present = {
        source: target
        for source, target in renames.items()
        if source in data_frame.columns
    }
    if present:
        # `WHTitle` is the only one, and it is a `to_snake_case` bug rather
        # than a rename by the 3PL. See `UNIS_HEADER_RENAMES`.
        logger.info(f"Mapping `{present}` onto the declared names")
        data_frame = data_frame.rename(columns=present)
    stripped = data_frame.apply(
        lambda column: (
            column.str.strip() if column.dtype == object else column
        )
    )
    data_frame = stripped.mask(stripped == "")
    logger.info(
        f"Parsed {len(data_frame):,} rows and "
        f"{len(data_frame.columns)} columns from `{file_path.name}`"
    )
    return data_frame


def columns_are_declared(
    context: dagster.AssetExecutionContext,
    identifier: str,
    delivered: list[str],
) -> dagster.AssetCheckResult:
    """Whether a delivery carries exactly the columns the table declares.

    Not blocking. A column the report gained or lost has to be visible, but
    every row that does map still lands correctly, so there is nothing to
    gain by holding those rows back.

    Args:
        context: The executing asset's context, for its logger.
        identifier: The table's name, for its declared column list.
        delivered: The delivery's columns, already normalized.

    Returns:
        The check's result, carrying both kinds of drift as metadata.
    """
    declared = _constants.unis_columns(identifier)
    undeclared = [name for name in delivered if name not in declared]
    absent = [name for name in declared if name not in delivered]
    if undeclared or absent:
        context.log.warning(
            f"`{identifier}` delivery does not match the table: "
            f"undeclared_in_table={undeclared}, absent_from_report={absent}"
        )
    return dagster.AssetCheckResult(
        check_name=COLUMNS_ARE_DECLARED_CHECK,
        passed=not undeclared and not absent,
        metadata={
            "undeclared_in_table": undeclared,
            "absent_from_report": absent,
        },
    )


def _matching_file_names(
    logger: Union[logging.Logger, dagster.DagsterLogManager],
    config: _constants.UNISReportConfig,
    unis_sftp_resource: sftp.Resource,
    directory: pathlib.Path,
    partition_key: str,
) -> list[str]:
    """The names in a directory belonging to this report and partition.

    Takes a logger and a partition key rather than an asset's context,
    because the backstop schedule asks the same question from a schedule
    context.

    Ordered oldest delivered first by `st_mtime`, so a caller wanting the
    newest of several can take the last. A name sort would be wrong rather
    than merely arbitrary: cycle count delivers both
    `comparisonReport_2026_09_01.xlsx` and
    `comparisonReport_2026_09_01-20260901154207.xlsx`, and `-` sorts before
    `.`, so it would hand back the plain file whichever of the two the 3PL
    actually sent later. The filename breaks an `st_mtime` tie, so the order
    stays deterministic when a resend copies the mtime across.
    """
    file_attributes = sftp.list_attr_tolerating_missing_directory(
        logger,
        unis_sftp_resource,
        directory,
        name_pattern=config.pattern,
        # Excludes a file the 3PL is still uploading, so a truncated
        # workbook is never read. Applied to the archive too, which costs
        # nothing: a move preserves mtime, so an archived file's age is
        # still measured from when it was uploaded.
        minimum_age_seconds=_constants.UNIS_MINIMUM_AGE,
    )
    matching = [
        attributes
        for attributes in file_attributes
        if delivery_date(attributes.filename, config.file_dates.pattern)
        == partition_key
    ]
    return [
        attributes.filename
        for attributes in sorted(
            matching,
            # `st_mtime` is optional on an SFTP listing. A file without one
            # sorts oldest, so a dateless entry never displaces a delivery
            # whose age is known.
            key=lambda attributes: (
                attributes.st_mtime or 0,
                attributes.filename,
            ),
        )
    ]


def searched_directories(
    config: _constants.UNISReportConfig,
) -> tuple[pathlib.Path, pathlib.Path]:
    """The inbox and then the archive, in the order they are searched.

    Args:
        config: The report's config.

    Returns:
        The inbox first, because a delivery sits there until
        `unis_inventory` or `unis_assets` moves it, and the archive second.
    """
    return (
        pathlib.Path("/") / config.remote_directory,
        pathlib.Path("/") / config.archive_directory,
    )


def delivery_exists(
    logger: Union[logging.Logger, dagster.DagsterLogManager],
    config: _constants.UNISReportConfig,
    unis_sftp_resource: sftp.Resource,
    partition_key: str,
) -> bool:
    """Whether a delivery for this date can be found at all.

    The backstop schedule asks this before requesting a partition, unlike
    GXO's equivalent, which requests its date unconditionally. Cycle count
    does not deliver every day, so a schedule that did not check would be
    red on every day it has not, and a job that is regularly red trains
    everyone to ignore it.

    Args:
        logger: Logger used to record what was searched.
        config: The report's config.
        unis_sftp_resource: The UNIS SFTP account.
        partition_key: The date to look for.

    Returns:
        Whether the inbox or the archive holds a delivery for that date.
    """
    return any(
        _matching_file_names(
            logger, config, unis_sftp_resource, directory, partition_key
        )
        for directory in searched_directories(config)
    )


def find_delivered_file(
    context: dagster.AssetExecutionContext,
    config: _constants.UNISReportConfig,
    unis_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """The remote path of the file this report delivered for this partition.

    The inbox is searched first and the report's archive second. The
    archive is not a nicety: `unis_inventory` and `unis_assets` move a
    delivery out of the inbox once they have read it and both still run, so
    by the time this pipeline looks the file has usually gone. It is also
    what makes a backfill over past partitions work.

    Args:
        context: The executing asset's context, for its logger and partition.
        config: The report's config.
        unis_sftp_resource: The UNIS SFTP account.

    Returns:
        The remote path, in whichever of the two directories held it.

    Raises:
        ValueError: When neither directory holds the partition's delivery.
          Failing the partition is deliberate: the run is visible as a
          failed partition and can be re-run once the delivery lands.
    """
    return _sftp_family.select_delivered_file(
        context,
        searched_directories(config),
        lambda directory: _matching_file_names(
            context.log,
            config,
            unis_sftp_resource,
            directory,
            context.partition_key,
        ),
        pattern=config.pattern,
        not_found_hint=(
            "Either the delivery has not landed or it never will; re-run "
            "this partition once it has."
        ),
    )


def _download_dir(
    config: _constants.UNISReportConfig,
    context: dagster.AssetExecutionContext,
) -> pathlib.Path:
    """A directory only this run of this report writes into.

    Keyed on the run id as well as the report, because a backfill runs many
    partitions of one report and they must not overwrite each other's
    workbook.
    """
    return _DOWNLOAD_ROOT / config.identifier / context.run_id


def build_report_assets(
    config: _constants.UNISReportConfig,
) -> list[dagster.AssetsDefinition]:
    """One report's whole asset chain, from the SFTP site to Snowflake.

    Generated rather than written out twice: the two reports differ only in
    their config, so a factory is what stops the two drifting apart.
    `dagster.load_assets_from_modules` discovers a module level list of
    assets, which is how `unis_assets_migrated` publishes these.

    Args:
        config: The report's config, whose `identifier` names every asset
          and the Snowflake table.

    Returns:
        The report's four assets, in dependency order.
    """
    identifier = config.identifier
    data_set = data_set_def(config)
    daily_partitions_def = partitions_def(config)

    @dagster.asset(
        name=f"{identifier}_local",
        compute_kind=constants.SFTP,
        partitions_def=daily_partitions_def,
        retry_policy=_constants.UNIS_RETRY_POLICY,
        # One pool across both reports, because they share one SFTP
        # account. See `UNIS_SFTP_POOL`.
        pool=_constants.UNIS_SFTP_POOL,
    )
    def report_local(
        context: dagster.AssetExecutionContext,
        unis_sftp_resource: sftp.Resource,
    ) -> pathlib.Path:
        """A delivered report on the local file system."""
        return utils.download_file_from_sftp(
            context,
            find_delivered_file(context, config, unis_sftp_resource),
            unis_sftp_resource,
            _download_dir(config, context),
        )

    @dagster.asset(
        name=f"{identifier}_gzipped",
        partitions_def=daily_partitions_def,
        ins={"downloaded_file_path": dagster.AssetIn(f"{identifier}_local")},
        check_specs=[
            dagster.AssetCheckSpec(
                name=COLUMNS_ARE_DECLARED_CHECK,
                asset=f"{identifier}_gzipped",
                blocking=False,
                description=(
                    "Whether the report carries exactly the columns the "
                    "landing table declares"
                ),
            )
        ],
        output_required=True,
    )
    def report_gzipped(
        context: dagster.AssetExecutionContext,
        downloaded_file_path: pathlib.Path,
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A delivered report as a gzipped CSV file, ready to load."""
        data_frame = read_report(context.log, downloaded_file_path, config)
        if data_frame.empty:
            # A delivered workbook with a header and no rows is a real
            # outcome - a day with no cycle counts - so it clears the
            # partition rather than failing it.
            context.log.warning(
                f"`{downloaded_file_path.name}` has no rows; the partition "
                "will hold none."
            )
        # `utils.write_data_frame_to_csv` rather than `to_csv`, because
        # only that quotes every present value while leaving a missing one
        # bare - which stops a trailing backslash shifting a row's columns
        # along, and stops a NULL becoming an empty string.
        csv_file_path = utils.write_data_frame_to_csv(
            data_frame,
            _download_dir(config, context)
            / f"{data_set.data_set_name.hyphenated}.csv",
        )
        # A check result and the path have to be yielded together, so this
        # asset is a generator rather than a plain return.
        yield columns_are_declared(
            context, identifier, list(data_frame.columns)
        )
        yield dagster.Output(utils.gzip_file_deterministically(csv_file_path))

    return [
        report_local,
        report_gzipped,
        *_sftp_family.build_downstream_assets(
            identifier,
            daily_partitions_def,
            data_set,
            lambda context: _download_dir(config, context),
            _sftp_family.OneFileLoad(replacement=replacement(config)),
        ),
    ]
