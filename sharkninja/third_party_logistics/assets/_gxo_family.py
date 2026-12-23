"""In this module is the loading shared by the GXO and MEMGXO pipelines.

GXO and MEMGXO are two sites of one warehouse operator. They deliver into
the same `/Received` directory on the same SFTP account, and their eight CSV
reports differ only by the prefix in the file name, so everything except the
config list is shared here: `build_report_assets` generates one report's
whole asset chain, and `gxo_assets` and `memgxo_assets` do nothing but call
it for each of their four configs. GDPM-10665 asks for the two to be built
together for exactly that reason.

They remain two sources, two jobs and two sensors rather than one, so that a
malformed file at one site cannot stop the other site's four tables from
loading.

The shape of the load is SFTP -> local -> CSV -> gzip -> S3 -> `COPY INTO`,
one Snowflake table per report, daily partitioned. Three of the four reports
are event logs whose history lives in the table rather than on the SFTP
account, so a full reload of the kind `barrett_cyclecount` does would throw
that history away.

A partition's load replaces, in one transaction, the rows whose `file_name`
starts with the report's stem and the partition's date. So the sensor and the backstop can both
fire for one day, and a changed resend or a backfill over loaded dates
replaces rows rather than duplicating them.

Four deliberate differences from the dlt pipelines in this module
(`unis_assets`, `universal_assets`), which are on their way out:

- Nothing is archived. The deprecated pipeline never moved a GXO file, and
  both sites read the same directory, so an archive step would have to
  filter by prefix or it would carry off the other site's unread
  deliveries. The partition is what stops a file being loaded twice, so
  archiving is not load bearing here.
- There is no `time.sleep`. The dlt pipelines pause fifteen minutes on every
  run so that a file still being uploaded has finished by the time it is
  read. `sftp.list_attr`'s `minimum_age_seconds` does that properly, by
  keeping a young file out of the listing rather than holding a worker idle,
  so `_constants.GXO_MINIMUM_AGE` is passed here and in the sensors instead.
- Each file is downloaded before it is parsed, rather than parsed through an
  open SFTP handle. Holding the handle open for the length of a parse held
  this same account for 7m21s on 2026-08-27, and every other run that tried
  to open anything on it during that parse was refused. Both sites' jobs use
  this one account, so that contention is not hypothetical.
- Rows keep the shape the source CSV has, one column per source column.
  `utils.pivot_dataframe` is deliberately not used even though
  `universal_assets` uses it: it melts a frame into `variable`/`value`
  pairs, and these tables exist to be compared row for row against the wide
  `gxo_*` tables the deprecated pipeline still writes.
"""

import io
import logging
import pathlib
import re
from collections.abc import Iterator
from typing import Final, Union

import chardet
import pandas as pd

import dagster
from sharkninja.common import (
    asset_config,
    constants,
    division,
    sftp,
    utils,
)
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _sftp_family

INITIAL_SFTP_DIRECTORY: Final = (
    pathlib.Path("/") / _constants.GXO_REMOTE_DIRECTORY
)
_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_gxo_family")

# Names the per-report asset check `build_report_assets` declares.
COLUMNS_ARE_DECLARED_CHECK: Final = "columns_are_declared"

# The encoding these reports fall back to. The deprecated pipeline hit
# non-UTF-8 bytes in this 3PL's CSVs often enough to carry a retry for it,
# and `universal_assets` carries the same fallback for the same reason.
_FALLBACK_ENCODING: Final = "windows-1252"

_NON_ALPHANUMERIC: Final = re.compile(r"[^0-9a-z]+")

_TIME_MARKER: Final = "T"

# The date in a delivered name, e.g. the `2026-09-03` of
# `GXO_CCC_Cycle_Count-en_2026-09-03T080014995Z.csv`. Anchored on
# `_constants.GXO_FILE_DATE_SEPARATOR` and on `_TIME_MARKER`, the `T` that
# starts the time, so a digit run elsewhere in a stem cannot match. The time
# itself is not captured: the deprecated pipeline's regex assumed six digits
# and the live account delivers nine and a `Z`, and nothing here needs it.
_DELIVERY_DATE: Final = re.compile(
    re.escape(_constants.GXO_FILE_DATE_SEPARATOR)
    + r"(\d{4}-\d{2}-\d{2})"
    + _TIME_MARKER
)

_FILE_NAME_COLUMN: Final = "file_name"


def build_partitions_def(site: str) -> dagster.PartitionsDefinition:
    """One GXO-family site's daily partitions.

    Per site rather than one definition shared by all eight reports,
    because the two sites' histories do not overlap: see
    `_constants.GXO_FAMILY_PARTITION_START_DATES` for why MEMGXO has to
    start almost three years before GXO, and what a shared date would cost
    it. A site's four reports do share the definition returned here, which
    is what lets that site's job select all four for one partition key.

    Args:
        site: The site's name, a key of
          `_constants.GXO_FAMILY_PARTITION_START_DATES`.

    Returns:
        The site's partitions definition.
    """
    return dagster.DailyPartitionsDefinition(
        start_date=_constants.GXO_FAMILY_PARTITION_START_DATES[site],
        # The delivery for a date arrives on that date, at 08:53 UTC, so
        # the current day's partition has to exist for the sensor to have
        # anything to request. This is the same `end_offset`
        # `unis_inventory` sets, for the same reason.
        end_offset=1,
    )


def build_report_assets(
    config: asset_config.SFTPConfig,
    partitions_def: dagster.PartitionsDefinition,
) -> list[dagster.AssetsDefinition]:
    """One report's whole asset chain, from the SFTP site to Snowflake.

    Generated rather than written out eight times: the two sites' reports
    differ only by the file name prefix and the table name, both of which
    are in `config`, so a factory is what stops the eight from drifting
    apart. `dagster.load_assets_from_modules` discovers a module level list
    of assets, which is how `gxo_assets` and `memgxo_assets` publish these.

    Args:
        config: The report's config, whose `identifier` names every asset
          and the Snowflake table.
        partitions_def: The site's partitions definition, from
          `build_partitions_def`. Passed in rather than read here because
          it is per site and this factory builds both sites' reports.

    Returns:
        The report's four assets, in dependency order.
    """
    identifier = config.identifier
    data_set = data_set_def(config)

    @dagster.asset(
        name=f"{identifier}_local",
        compute_kind=constants.SFTP,
        partitions_def=partitions_def,
        retry_policy=_constants.GXO_RETRY_POLICY,
        # One pool across both sites' eight reports, because they share one
        # SFTP account and its concurrency limit is not known. Four parallel
        # downloads were observed to succeed on it on 2026-09-03, so it is
        # not limited to one session - but the account that refused a second
        # session during the 2026-08-27 incident was UNIS's, and nothing
        # documents what this one allows, so the pool is cheap insurance
        # rather than a fix for a proven limit.
        #
        # It is not the only control, and deliberately not the one the
        # correctness of a run depends on. Within a job run the executor
        # serializes the four reports, and across the two jobs
        # `definitions._skip_reason_if_either_site_runs` makes each site's
        # sensor and schedule skip while the other site's job holds the
        # account - so every automated launch is serialized in code, on any
        # deployment, configured or not.
        #
        # What that leaves is the paths nothing in code can reach: an
        # ad-hoc materialization from the Assets UI, which runs under
        # Dagster's implicit `__ASSET_JOB` and is launched by neither a
        # sensor nor a schedule, and a backfill, which fans out across
        # partitions. A pool is per-op, so it applies whichever job runs
        # the step and covers both. Like `frontrow_ingestion`'s pools it
        # limits nothing until a limit is configured on the deployment,
        # which is why `gxo_sftp = 1` is worth setting before a backfill.
        pool=_constants.GXO_SFTP_POOL,
    )
    def report_local(
        context: dagster.AssetExecutionContext,
        gxo_sftp_resource: sftp.Resource,
    ) -> pathlib.Path:
        """A delivered report on the local file system."""
        return utils.download_file_from_sftp(
            context,
            find_delivered_file(context, config, gxo_sftp_resource),
            gxo_sftp_resource,
            _download_dir(config, context),
        )

    @dagster.asset(
        name=f"{identifier}_gzipped",
        partitions_def=partitions_def,
        ins={"downloaded_file_path": dagster.AssetIn(f"{identifier}_local")},
        check_specs=[
            dagster.AssetCheckSpec(
                name=COLUMNS_ARE_DECLARED_CHECK,
                asset=f"{identifier}_gzipped",
                # Not blocking: a column the report gained or lost has to be
                # visible, but it must not stop the rows that do map from
                # loading. Every mapped row still lands correctly, so there
                # is nothing to hold back.
                blocking=False,
                description=(
                    "Whether the report carries exactly the columns the "
                    "landing table declares"
                ),
            )
        ],
        # A check result and the path have to be yielded together, so this
        # asset is a generator rather than a plain return.
        output_required=True,
    )
    def report_gzipped(
        context: dagster.AssetExecutionContext,
        downloaded_file_path: pathlib.Path,
    ) -> Iterator[Union[dagster.Output, dagster.AssetCheckResult]]:
        """A delivered report as a gzipped CSV file, ready to load."""
        data_frame = read_report(
            context.log,
            downloaded_file_path,
            config.header_line,
            _constants.GXO_HEADER_RENAMES.get(identifier),
        )
        if data_frame.empty:
            # A delivered file with a header and no rows is a real outcome
            # for these reports - a day with no adjustments - so it clears
            # the partition rather than failing it.
            context.log.warning(
                f"`{downloaded_file_path.name}` has no rows; the partition "
                "will hold none."
            )
        # Written by `utils.write_data_frame_to_csv` rather than
        # `to_csv`, because only that quotes every present value while
        # leaving a missing one bare - the two things that stop a trailing
        # backslash shifting a row's columns along, and stop a NULL
        # becoming an empty string. See its docstring.
        csv_file_path = utils.write_data_frame_to_csv(
            data_frame,
            _download_dir(config, context)
            / f"{data_set.data_set_name.hyphenated}.csv",
        )
        yield _columns_are_declared(
            context, identifier, list(data_frame.columns)
        )
        yield dagster.Output(utils.gzip_file_deterministically(csv_file_path))

    return [
        report_local,
        report_gzipped,
        *_sftp_family.build_downstream_assets(
            identifier,
            partitions_def,
            data_set,
            lambda context: _download_dir(config, context),
            _sftp_family.OneFileLoad(replacement=replacement(config)),
        ),
    ]


def replacement(config: asset_config.SFTPConfig) -> _sftp_family.Replacement:
    """A partition's load replacing every row whose name starts with the
    report's stem and the partition's date, e.g.
    `GXO_CCC_Cycle_Count-en_2026-09-03T`."""
    return _sftp_family.Replacement(
        columns=(
            _constants.GXO_SOURCE_COLUMNS[config.identifier]
            + _constants.GXO_LOADER_COLUMNS
        ),
        file_name_column=_FILE_NAME_COLUMN,
        scope=lambda context, _names: [
            _sftp_family.name_starts_with_sql(
                _FILE_NAME_COLUMN, date_prefix(config, context.partition_key)
            )
        ],
    )


def date_prefix(config: asset_config.SFTPConfig, partition_key: str) -> str:
    """How every name delivered for a date starts, built from the report's
    glob and the same separator and time marker `_DELIVERY_DATE` reads."""
    stem = config.pattern.split(_constants.GXO_FILE_DATE_SEPARATOR)[0]
    return (
        f"{stem}{_constants.GXO_FILE_DATE_SEPARATOR}{partition_key}"
        f"{_TIME_MARKER}"
    )


def find_delivered_file(
    context: dagster.AssetExecutionContext,
    config: asset_config.SFTPConfig,
    gxo_sftp_resource: sftp.Resource,
) -> pathlib.Path:
    """The remote path of the file this report delivered for this partition.

    `/Received` is searched first and the report's own archive folder second.
    Both sites deliver into one directory, so the report's own glob is
    applied rather than listing unfiltered, and the partition key is then
    matched against the date in the name. The delivered names run
    `<stem>-en_<date>T<time>.csv`, and the time is not predictable, so the
    name cannot be derived from the partition key the way `unis_inventory`
    derives its own.

    The archive is not a nicety. Something outside both repos moves the day's
    batch out of `/Received`, and it has already gone by the time the
    backstop schedules fire at 14:00 and 14:30 UTC - measured empty at 14:47
    on 2026-09-03 - so without this fallback those schedules fail every day
    and the safety net they provide is imaginary. It also makes a Dagster
    backfill over past partitions work: the archive holds about 3.4 years of
    deliveries.

    Args:
        context: The executing asset's context, for its logger and partition.
        config: The report's config.
        gxo_sftp_resource: The account both sites deliver to.

    Returns:
        The remote path, in whichever of the two directories held it.

    Raises:
        ValueError: When neither directory holds the partition's delivery.
          Failing the partition is deliberate, and it is what
          `unis_inventory` does too: the run is visible as a failed partition
          and can be re-run once the delivery lands.
    """
    archive_directory = (
        pathlib.Path("/")
        / _constants.GXO_ARCHIVE_DIRECTORIES[config.identifier]
    )
    return _sftp_family.select_delivered_file(
        context,
        (INITIAL_SFTP_DIRECTORY, archive_directory),
        lambda directory: _matching_file_names(
            context, config, gxo_sftp_resource, directory
        ),
        pattern=config.pattern,
        not_found_hint=(
            "Either the delivery has not landed yet, or it is older than "
            "the archive keeps."
        ),
    )


def read_report(
    logger: logging.Logger,
    file_path: pathlib.Path,
    header_line: int,
    header_renames: Union[dict[str, str], None] = None,
) -> pd.DataFrame:
    """One delivered report as a frame the target table's columns name.

    Args:
        logger: Logger used to record what was read.
        file_path: The downloaded report.
        header_line: Zero based index of the CSV's header row.
        header_renames: Normalized source names to the name the table
          declares, for a column the 3PL has renamed since these tables were
          created. See `_constants.GXO_HEADER_RENAMES`.

    Returns:
        The report's rows under `normalize_column_name`d column names, any
        rename in `header_renames` applied, and every value stripped with a
        blank value as NULL. Nothing is added to the row: these tables
        mirror the deprecated ones, which carry no row number.

    Every column is read as text (`dtype=str`). Left to infer, pandas types a
    column of whole numbers that has one blank cell as `float64` and would
    write `12.0` where the report says `12`, and would strip the leading zero
    off an item code. The old table's business columns are all
    `TEXT(16777216)`, so typing is deferred to dbt, where an unparseable
    value can be dropped visibly.

    A malformed row is warned about rather than fatal, matching the
    deprecated pipeline's `error_on_column_count_mismatch=false`: it already
    tolerated one, and a row count that silently disagreed with the original
    table would undermine the comparison these tables exist for.
    """
    payload = file_path.read_bytes()
    logger.info(f"Read {len(payload):,} bytes from `{file_path.name}`")
    data_frame = pd.read_csv(
        # The bytes are decoded here rather than handed to `read_csv` as a
        # path with an `encoding`, so that the fallback cannot re-yield rows
        # a first, partially consumed attempt already emitted.
        io.StringIO(_decode(payload, file_path)),
        header=header_line,
        delimiter=",",
        dtype=str,
        # `dtype=str` does not stop pandas reading its own NA vocabulary, so
        # without this a delivered `NA`, `N/A`, `NULL`, `None` or `nan`
        # arrives as a missing value and loads as NULL - while the
        # deprecated pipeline, which lets Snowflake's `COPY` parse the CSV,
        # keeps it as text. That would be a silent divergence in exactly the
        # comparison these tables exist for. No such value appears anywhere
        # in the deprecated tables' two years of history, so this is
        # insurance against a future delivery rather than a fix for a
        # present one. A truly blank field still becomes NULL: it arrives as
        # the empty string and the `mask` below turns it back into NaN.
        keep_default_na=False,
        # Without this, a FIRST data record wider than the header makes
        # pandas take its leading field as the frame's index rather than as
        # data - silently, with no warning, and `on_bad_lines` does not see
        # it because the row is not rejected. `write_data_frame_to_csv`
        # writes no index, so that field is dropped and every value in the
        # row shifts one column left; measured on pandas 2.2.3, the rows
        # AFTER it shift too and gain a trailing blank. The header is
        # untouched, so `columns_are_declared` still passes and the
        # corruption reaches the table unremarked. With `index_col=False`
        # the columns stay aligned, the surplus field is dropped, and pandas
        # warns that header and data lengths disagree.
        index_col=False,
        on_bad_lines="warn",
    )
    # Every value is stripped and a blank one becomes NULL, matching the
    # deprecated pipeline rather than keeping the delivered whitespace. That
    # is what makes the parallel run these tables exist for a row for row
    # comparison: measured on 2026-09-04, keeping the whitespace made the
    # activity report differ from `GXO_ACTIVITY` in all 3,405 of its rows,
    # 1,397 of them only because `CUSTOMER_NAME` was a single space here and
    # NULL there, and the inventory report differ in three descriptions that
    # carried a leading or trailing space. `mask` puts back the NaN that
    # `write_data_frame_to_csv` writes as a bare field, which is what
    # `EMPTY_FIELD_AS_NULL` then loads as NULL - a quoted empty string would
    # load as the empty string instead.
    stripped = data_frame.apply(
        lambda column: (
            column.str.strip() if column.dtype == object else column
        )
    )
    data_frame = stripped.mask(stripped == "")
    normalized = [
        normalize_column_name(str(column)) for column in data_frame.columns
    ]
    data_frame.columns = pd.Index(normalized)
    duplicated = sorted(
        {name for name in normalized if normalized.count(name) > 1}
    )
    if duplicated:
        # Two source headers that differ only in punctuation collapse to one
        # name here, and `Client._build_column_mapper` keys on the name, so
        # the last position would silently win for that column. Warned
        # rather than raised for the reason the module docstring gives for
        # tolerating drift; the report has never delivered such a pair.
        logger.warning(
            f"`{file_path.name}` has columns that convert to the same name: "
            f"{duplicated}. One of each pair will be ignored."
        )
    logger.info(
        f"Parsed {len(data_frame):,} rows and "
        f"{len(data_frame.columns)} columns from `{file_path.name}`"
    )
    # Applied after normalization and before the check, so both the check
    # and the `COPY` see the name the table declares. Without this the
    # renamed column has no target and loads as NULL - which is exactly the
    # loss the deprecated pipeline suffers. See `GXO_HEADER_RENAMES`.
    if header_renames:
        present = {
            source: target
            for source, target in header_renames.items()
            if source in data_frame.columns
        }
        if present:
            logger.info(
                f"`{file_path.name}` carries renamed columns {present}; "
                "mapping them onto the names the table declares."
            )
            data_frame = data_frame.rename(columns=present)
    return data_frame


def normalize_column_name(name: str) -> str:
    """A CSV header's column name as the Snowflake table declares it.

    Snake casing here is forced rather than stylistic. These reports deliver
    headers with spaces and `#` in them (`LOCATION ID`, `ASN#`), and
    `snowflake.Client._assemble_copy_into` joins the target column names
    into the `COPY INTO` UNQUOTED, so a table declaring `LOCATION ID` emits
    invalid SQL. Nor could the spaced name be matched instead of declared:
    `Client._normalize_column_name` only lowercases, so a spaced header
    would not match a snake cased column and would load as NULL.

    So the CSV this module writes carries the converted header and the DDL
    declares the same names, and this function is the single definition both
    sides agree on.

    `utils.to_snake_case` does all of the work except the last step. What it
    leaves behind is punctuation: it converts `ASN#` to `asn#`, and `#` is
    exactly the character that breaks the unquoted SQL. So this collapses
    any remaining run of non-alphanumeric characters into one underscore and
    trims the ends. Verified against all 59 distinct column names the eight
    reports deliver: the two agree on every one except the two carrying `#`.

    Args:
        name: The column name as the CSV's header row spells it.

    Returns:
        The name in the form the table declares - so `WAREHOUSE CHANNEL`
        becomes `warehouse_channel` and `ASN#` becomes `asn`.
    """
    return _NON_ALPHANUMERIC.sub("_", utils.to_snake_case(name)).strip("_")


def delivery_date(file_name: str) -> str | None:
    """The date a delivered file's name carries, as a partition key.

    Shared by the assets and the sensors on purpose: the sensor asks which
    partition a file belongs to and the asset asks which file a partition
    wants, and both have to answer from the same reading of the name or a
    delivery the sensor requests is one the asset cannot find.

    Args:
        file_name: The delivered file's name, without a directory.

    Returns:
        The date as `YYYY-MM-DD`, or `None` when the name does not carry
        one - which is not an error here. `/Received` has held a
        `Bad_*` reject since 2023, and a name this cannot read is simply
        not a delivery either side can act on.
    """
    match = _DELIVERY_DATE.search(file_name)
    return match.group(1) if match else None


def data_set_def(
    config: asset_config.SFTPConfig,
) -> division.PartitionedDataSetDef:
    """The data set one report's config describes.

    The config's `identifier` is the Snowflake table's name, the last part
    of the S3 key, and the stem of the `create_table_*` script, so all three
    follow from the one constant.
    """
    return division.PartitionedDataSetDef(
        _constants.THIRD_PARTY_LOGISTICS, config.identifier
    )


def _columns_are_declared(
    context: dagster.AssetExecutionContext,
    identifier: str,
    header: list[str],
) -> dagster.AssetCheckResult:
    """Whether this delivery carries exactly the declared columns.

    Column drift is the one breakage this feed absorbs silently, and neither
    half of it fails a run. `snowflake.Client._build_column_mapper` maps the
    CSV's header onto the table by name: a column the table does not declare
    is dropped, and a declared column the CSV lacks is loaded as NULL. Both
    are only logged, which is weak visibility for a column the 3PL added -
    its values are discarded on every run until somebody reads a run log.
    Restating it as a check puts it in the asset's own history instead, at
    `WARN` so the feed keeps flowing. This is what
    `barrett_cyclecount_columns_are_declared` does for that feed; it is
    inline here because these assets are generated, and an asset check
    cannot name its parameter after an asset whose name is not known until
    the factory runs.

    A renamed column reads as both halves at once: the old name absent, the
    new name undeclared. Reordering is deliberately not reported, because
    the mapping is by name and so cannot shift a value.

    Args:
        context: The executing asset's context, for its logger.
        identifier: The report's table name, which keys the declared columns.
        header: The columns this delivery's CSV will carry.

    Returns:
        A passing result when the two agree, and a `WARN` result naming both
        differences when they do not.
    """
    expected = (
        _constants.GXO_SOURCE_COLUMNS[identifier]
        + _constants.GXO_LOADER_COLUMNS
    )
    undeclared = [column for column in header if column not in expected]
    absent = [column for column in expected if column not in header]
    if undeclared:
        context.log.warning(
            f"`{identifier}` delivered columns the table does not declare, "
            f"whose values are dropped: {undeclared}"
        )
    if absent:
        context.log.warning(
            f"`{identifier}` did not deliver columns the table declares, "
            f"which load as NULL: {absent}"
        )
    return dagster.AssetCheckResult(
        check_name=COLUMNS_ARE_DECLARED_CHECK,
        passed=not undeclared and not absent,
        severity=dagster.AssetCheckSeverity.WARN,
        metadata={
            "undeclared_in_table": undeclared,
            "absent_from_report": absent,
        },
    )


def _matching_file_names(
    context: dagster.AssetExecutionContext,
    config: asset_config.SFTPConfig,
    gxo_sftp_resource: sftp.Resource,
    directory: pathlib.Path,
) -> list[str]:
    """This partition's delivery names in one directory, oldest name first."""
    file_attributes = sftp.list_attr_tolerating_missing_directory(
        context.log,
        gxo_sftp_resource,
        directory,
        # The same glob the sensor watches with, so the two can never
        # disagree about which files belong to this report.
        name_pattern=config.pattern,
        # Excludes a file the 3PL is still uploading, so a truncated CSV is
        # never read. See the module docstring on why this replaces the dlt
        # pipelines' blind sleep. Applying it to the archive too costs
        # nothing and is not merely harmless: a move preserves mtime, so an
        # archived file's age is still measured from when it was uploaded,
        # and a file archived seconds ago is not mistaken for a young one.
        minimum_age_seconds=_constants.GXO_MINIMUM_AGE,
    )
    return sorted(
        attributes.filename
        for attributes in file_attributes
        if delivery_date(attributes.filename) == context.partition_key
    )


def _download_dir(
    config: asset_config.SFTPConfig, context: dagster.AssetExecutionContext
) -> pathlib.Path:
    """This report's own download directory for this run.

    Scoped to the report and the run, not shared. Two runs of one job can
    overlap - the sensor and the backstop schedule are independent triggers -
    and both would download the same file name, so one run could read a file
    the other was still writing. Scoping by report as well keeps the eight
    reports' identically named intermediate CSVs apart.
    """
    return _DOWNLOAD_DIR / config.identifier / context.run_id


def _decode(payload: bytes, file_path: pathlib.Path) -> str:
    """The report's bytes decoded, tolerating a non-UTF-8 encoding.

    Args:
        payload: The whole file's bytes.
        file_path: The file's local path, for the error message.

    Returns:
        The decoded text.

    Raises:
        RuntimeError: When neither UTF-8 nor `_FALLBACK_ENCODING` decodes the
          payload. The message carries `chardet`'s guess, because the only
          way past this is a person looking at the file.

    Note that windows-1252 leaves only five byte values undefined (`0x81`,
    `0x8D`, `0x8F`, `0x90`, `0x9D`), so it decodes very nearly anything. A
    file in a third encoding will therefore usually decode here rather than
    raise, and reach Snowflake with mangled text in the affected columns
    instead of failing the run. The row count still matches, so a diff
    against the deprecated pipeline's table will not reveal it - the
    `_file_name` column is what identifies which delivery to re-examine.
    This mirrors what the deprecated pipeline and `universal_assets` both
    do; it is recorded here rather than changed because these tables exist
    to reproduce that pipeline's output.
    """
    for encoding in ("utf-8", _FALLBACK_ENCODING):
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue
    detected = chardet.detect(payload)["encoding"]
    raise RuntimeError(
        f"Unable to decode `{file_path.name}` as UTF-8 or "
        f"{_FALLBACK_ENCODING} (chardet detected {detected}). Manual review "
        "required."
    )
