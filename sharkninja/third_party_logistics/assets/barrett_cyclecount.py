"""This module contains Barrett cycle count assets.

Barrett Distribution Centers delivers a weekly cycle count workbook to
`/barrett/CycleCount` on the shared SFTP site. Two things about that folder
shape this pipeline:

Nothing here may move, rename or delete a file in it. The inventory team
browses the folder by hand and the shared SFTP account has write access, so
the archiving that `barrett_inventory`, `unis_assets` and `universal_assets`
rely on to keep their inboxes small is not available here. Every conforming
workbook therefore stays in the folder forever.

The workbooks cannot be selected by file name. The 31 conforming files span
six unrelated naming schemes (`BDC Cycle Counts 04-22-26.xlsx`,
`BDC Cycle Counts 05-06-2026.xlsx`, `AV2610WA.xlsx`, ...), so no glob
expresses the set. What they do share is a `CC Report` sheet, which the four
legacy `Sheet1` workbooks in the same folder lack. Requiring that sheet is
what separates the two, and `_constants.BARRETT_CYCLECOUNT_FILE_PATTERN`
excludes a fifth file that is not valid xlsx at all.

Together those two facts make a full reload the natural shape: the folder is
the system of record, so every run reads all of it and replaces the table's
contents rather than tracking which files it has already seen. That is
idempotent - a re-run, a backfill and a retry all produce the same table -
and it self-heals, because a failed run leaves nothing behind for the next
run to have to skip.
"""

import pathlib
import shutil
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.third_party_logistics import _constants

DATA_SET_DEF: Final = division.UnpartitionedDataSetDef(
    _constants.THIRD_PARTY_LOGISTICS,
    "barrett_cyclecount",
)
INITIAL_SFTP_DIRECTORY: Final = (
    pathlib.Path("/") / _constants.BARRETT_CYCLECOUNT_REMOTE_DIRECTORY
)
_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_barrett_cyclecount")
# Gzipping this name yields `DATA_SET_DEF.path.name`, which is both the S3
# key's last part and the file the `COPY INTO` names.
_CSV_FILE_NAME: Final = f"{DATA_SET_DEF.data_set_name.hyphenated}.csv"


def _download_dir(context: dagster.AssetExecutionContext) -> pathlib.Path:
    """This run's own subdirectory of the download directory.

    Scoped to the run rather than shared, because two runs of this job can
    overlap - the sensor and `barrett_cyclecount_additional_schedule` are
    independent triggers - and every run downloads the same fixed set of
    file names. Sharing one directory would let one run read a workbook the
    other was still writing, which is the one interleaving no downstream
    step can repair. See `overwrite_barrett_cyclecount.sql` for how the
    Snowflake side of the same overlap is handled.
    """
    return _DOWNLOAD_DIR / context.run_id


@dagster.asset(compute_kind=constants.SFTP)
def barrett_cyclecount_local(
    context: dagster.AssetExecutionContext,
    multiple_sftp_resource: sftp.Resource,
) -> list[pathlib.Path]:
    """The Barrett cycle count workbooks on the local file system."""
    file_attributes = sftp.list_attr_tolerating_missing_directory(
        context.log,
        multiple_sftp_resource,
        INITIAL_SFTP_DIRECTORY,
        # Matches the glob the sensor watches with, so the two never
        # disagree on what counts as a delivery.
        name_pattern=_constants.BARRETT_CYCLECOUNT_FILE_PATTERN,
        # Excludes a file the 3PL is still uploading, so a truncated
        # workbook is never read. Unlike an incremental load, skipping one
        # here loses nothing: the next run reads the whole folder again.
        minimum_age_seconds=_constants.BARRETT_CYCLECOUNT_MINIMUM_AGE,
    )
    context.log.info(f"Found {len(file_attributes)} workbooks to download")
    return utils.download_files_from_sftp(
        context,
        [
            INITIAL_SFTP_DIRECTORY / attributes.filename
            # Sorted so both the logs and the CSV's row order are
            # reproducible.
            for attributes in sorted(
                file_attributes, key=lambda attributes: attributes.filename
            )
        ],
        multiple_sftp_resource,
        _download_dir(context),
    )


@dagster.asset(
    ins={"workbook_paths": dagster.AssetIn("barrett_cyclecount_local")}
)
def barrett_cyclecount_csv(
    context: dagster.AssetExecutionContext,
    workbook_paths: list[pathlib.Path],
) -> pathlib.Path:
    """The Barrett cycle count workbooks' rows as one CSV file."""
    data_frame = utils.read_excel_sheets(
        context.log,
        workbook_paths,
        sheet_name=_constants.BARRETT_CYCLECOUNT_SHEET_NAME,
        header_line=_constants.BARRETT_CYCLECOUNT_HEADER_LINE,
    )
    if data_frame.empty:
        # The folder always holds at least one conforming workbook, and
        # nothing here can remove one, so an empty read means the feed
        # itself changed - most likely the sheet was renamed, which no
        # file-name or file-count check can detect. Raising is safe here
        # precisely because the load is a full reload: there is no cursor
        # to advance past the files, and the table keeps the contents of
        # the last good run because it is only replaced downstream of this
        # asset. Without the raise, that rename would silently empty the
        # table instead.
        raise ValueError(
            f"No workbook in {INITIAL_SFTP_DIRECTORY} has a "
            f'"{_constants.BARRETT_CYCLECOUNT_SHEET_NAME}" sheet with rows. '
            f"{len(workbook_paths)} workbooks were read. Either the sheet "
            "was renamed or the folder no longer holds a cycle count "
            "report; the Snowflake table is left as the last good run "
            "wrote it."
        )
    context.log.info(
        f"Read {len(data_frame)} rows from "
        f"{data_frame['_raw_filename'].nunique()} of "
        f"{len(workbook_paths)} workbooks"
    )
    return utils.write_data_frame_to_csv(
        data_frame, _download_dir(context) / _CSV_FILE_NAME
    )


@dagster.asset(
    ins={
        "uncompressed_csv_file_path": dagster.AssetIn("barrett_cyclecount_csv")
    }
)
def barrett_cyclecount_gzipped(
    uncompressed_csv_file_path: pathlib.Path,
) -> pathlib.Path:
    """The Barrett cycle count CSV file gzipped."""
    return utils.gzip_file(uncompressed_csv_file_path)


@dagster.asset(
    compute_kind=constants.S3,
    ins={"gzipped_file_path": dagster.AssetIn("barrett_cyclecount_gzipped")},
)
def barrett_cyclecount_in_s3_bucket(
    s3_resource: s3.S3Resource,
    gzipped_file_path: pathlib.Path,
) -> None:
    """The Barrett cycle count CSV file in an S3 bucket."""
    utils.upload_file_to_s3(s3_resource, DATA_SET_DEF, gzipped_file_path)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    deps=[barrett_cyclecount_in_s3_bucket],
    ins={"gzipped_file_path": dagster.AssetIn("barrett_cyclecount_gzipped")},
    retry_policy=_constants.BARRETT_CYCLECOUNT_RETRY_POLICY,
)
def barrett_cyclecount_snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
    gzipped_file_path: pathlib.Path,
) -> None:
    """The Barrett cycle count rows in a Snowflake table."""
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, DATA_SET_DEF, connection
        )
        # `copy_file_into_table` runs the same idempotent
        # `CREATE TABLE IF NOT EXISTS` again, but the table has to exist
        # before this asset can be sure of its columns.
        snowflake_client.create_table_declare_schema()
        # `local_file_path` selects the header-based column mapping, so the
        # workbooks' column order is free to change without silently
        # shifting values into the wrong columns, and a column added or
        # renamed at the source is reported as a warning. The first argument
        # only populates a `_file_name` column, which this table does not
        # have - `_raw_filename` carries each row's own workbook instead,
        # which a single combined CSV's name could not.
        #
        # This appends: nothing archives the workbooks, so every run reads
        # the whole folder, and the table momentarily holds both this
        # snapshot and the last one.
        snowflake_client.copy_file_into_table(
            DATA_SET_DEF.path.name, local_file_path=gzipped_file_path
        )
        # Reducing the table to the newest snapshot is what makes the load a
        # full replace. One atomic statement, rather than a `TRUNCATE`
        # before the copy: see the script for why an empty table, and two
        # overlapping runs, are both impossible this way.
        snowflake_client.execute_domain_script(
            "overwrite_barrett_cyclecount",
            {"table_name": str(DATA_SET_DEF.data_set_name)},
        )
    # Only this run ever reads this directory, and the rows are published by
    # now, so nothing else can want it. Removing it is what keeps a
    # subdirectory per run from accumulating under `_DOWNLOAD_DIR` wherever
    # runs share a file system. A failed run's copy is deliberately left
    # behind, for inspection.
    shutil.rmtree(_download_dir(context), ignore_errors=True)
