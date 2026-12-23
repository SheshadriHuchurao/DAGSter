"""In this module are utility functions."""

import collections.abc
import csv
import gzip
import io
import logging
import os
import pathlib
import re
import shutil
import zipfile
from types import ModuleType
from typing import Any, Optional, cast

import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, sftp


# pylint: disable=too-few-public-methods
class AssetLoader:
    """Loads Dagster assets."""

    def __init__(self, group_name: division.DomainName) -> None:
        self._group_name = str(group_name)

    def load(self, module: ModuleType) -> list[dagster.AssetsDefinition]:
        """Loads assets from a module."""
        return cast(
            list[dagster.AssetsDefinition],
            dagster.load_assets_from_modules(
                [module], group_name=self._group_name
            ),
        )


# pylint: enable=too-few-public-methods


def convert_to_byte_stream(text_stream: io.StringIO) -> io.BytesIO:
    """Converts a text stream into a compressed byte stream."""
    text = text_stream.getvalue()
    encoded = text.encode()
    compressed = gzip.compress(encoded)
    return io.BytesIO(compressed)


def convert_to_csv(
    json_records: list[dict[str, Any]],
    included_field_names: tuple[str, ...],
) -> io.BytesIO:
    """Converts from JSON to a compresssed CSV byte stream.

    Args:
        json_records: JSON records to convert.
        included_field_names: The names of fields to include in the output.
    """
    text_stream = io.StringIO()
    writer = csv.DictWriter(text_stream, included_field_names)
    writer.writeheader()
    for raw_record in json_records:
        record = {}
        # Per instructions which Teresa James emailed on 2024-10-01,
        # customer PII is omitted. Deprecated fields are also omitted.
        for field_name in included_field_names:
            record[field_name] = raw_record.get(field_name)
        writer.writerow(record)
    return convert_to_byte_stream(text_stream)


def upload_to_s3(
    s3_resource: s3.S3Resource,
    file_def: division.FileDef,
    file_like_object: io.BytesIO,
    bucket: str = constants.BUCKET,
) -> None:
    """Uploads a file-like object to an S3 bucket."""
    key = str(file_def.path)
    s3_client = s3_resource.get_client()
    s3_client.upload_fileobj(file_like_object, bucket, key)


def upload_file_to_s3(
    s3_resource: s3.S3Resource,
    file_def: division.FileDef,
    file_path: pathlib.Path,
    bucket: str = constants.BUCKET,
) -> None:
    """Uploads a file from the file system to an S3 bucket."""
    key = str(file_def.path)
    s3_client = s3_resource.get_client()
    s3_client.upload_file(str(file_path), bucket, key)


def download_file_from_sftp(
    context: dagster.AssetExecutionContext,
    sftp_file_path: pathlib.Path,
    sftp_resource: sftp.Resource,
    download_dir: pathlib.Path,
) -> pathlib.Path:
    """Downloads a file from a SFTP site to a local directory.

    Args:
        context: Dagster execution context.
        sftp_file_path: The path of the file on the SFTP site.
        sftp_resource: Resource used to obtain an SFTP client.
        download_dir: Directory where the file will be stored.
    """
    return download_files_from_sftp(
        context, [sftp_file_path], sftp_resource, download_dir
    )[0]


def download_files_from_sftp(
    context: dagster.AssetExecutionContext,
    sftp_file_paths: collections.abc.Iterable[pathlib.Path],
    sftp_resource: sftp.Resource,
    download_dir: pathlib.Path,
) -> list[pathlib.Path]:
    """The local copies of several SFTP files, fetched over one connection.

    One connection for the whole batch, because `Resource.get_client` builds
    a fresh `paramiko.Transport` per call: a connection per file costs a full
    SSH handshake each, which a caller with dozens of files cannot absorb.
    Measured over the 35 files of `/barrett/CycleCount` against `caftp`, that
    is 168 seconds a connection per file versus 65 seconds sharing one - a
    little under three seconds per file in setup alone. The connection is
    also closed afterwards, which `Resource.get_client` callers otherwise
    have to remember to do; `download_file_from_sftp` delegates here for both
    reasons.

    Args:
        context: Dagster execution context.
        sftp_file_paths: The paths of the files on the SFTP site.
        sftp_resource: Resource used to obtain an SFTP client.
        download_dir: Directory where the files will be stored.

    Returns:
        The local paths, in the order the given paths were in.
    """
    download_dir.mkdir(parents=True, exist_ok=True)
    sftp_client = sftp_resource.get_client()
    try:
        local_paths = []
        for sftp_file_path in sftp_file_paths:
            local_path = download_dir / sftp_file_path.name
            context.log.debug(
                f"Downloading file `{sftp_file_path}` to "
                f"`{download_dir.absolute()}`"
            )
            sftp_client.get(
                str(sftp_file_path),
                str(local_path),
                max_concurrent_prefetch_requests=64,
            )
            local_paths.append(local_path)
        return local_paths
    finally:
        sftp.close_client(context.log, sftp_client)


def gzip_file(file_path: pathlib.Path) -> pathlib.Path:
    """Compresses a file with gzip and returns the new path.

    The output is NOT byte-stable for the same input: `gzip.open` stamps the
    current time into the gzip header's MTIME field and the source file's
    name into FNAME. A caller whose correctness depends on identical input
    producing identical bytes wants `gzip_file_deterministically` instead -
    see that function for what goes wrong otherwise.
    """
    gzipped_path = file_path.with_suffix(f"{file_path.suffix}.gz")
    with file_path.open("rb") as uncompressed, gzip.open(
        gzipped_path, "wb"
    ) as gz:
        shutil.copyfileobj(uncompressed, gz)
    return gzipped_path


def gzip_file_deterministically(file_path: pathlib.Path) -> pathlib.Path:
    """Compresses a file with gzip, writing bytes that depend only on its
    contents, and returns the new path.

    Added alongside `gzip_file` rather than changing it, so that pipelines
    already relying on that function's behaviour are untouched.

    Byte stability is load bearing for a caller that uploads the result to
    S3 and loads it with `snowflake.Client.copy_file_into_table`: Snowflake's
    `COPY` load history keys on the object's ETag, so a partition
    re-uploaded from unchanged input is only skipped - rather than loaded a
    second time - if the compressed bytes are identical.

    `gzip.open` cannot give that. It stamps the current time into the gzip
    header's MTIME field and the source file's name into FNAME, so two
    compressions of identical content one second apart differ in bytes 4-7.
    Observed on 2026-09-04, with `gzip_file`: the GXO 2026-09-03 partition
    loaded four times from one S3 key, 124 rows each at an identical 2,434
    bytes, `copy_history` reporting `Loaded` every time.

    `mtime=0` and an empty `filename` remove both varying fields. The empty
    name also keeps the output independent of the directory the caller
    compressed in, which for these pipelines is a per-run temporary path.
    """
    gzipped_path = file_path.with_suffix(f"{file_path.suffix}.gz")
    with file_path.open("rb") as uncompressed, gzipped_path.open(
        "wb"
    ) as compressed, gzip.GzipFile(
        filename="", mode="wb", fileobj=compressed, mtime=0
    ) as gz:
        shutil.copyfileobj(uncompressed, gz)
    return gzipped_path


def read_excel_sheets(
    logger: logging.Logger,
    file_paths: collections.abc.Iterable[pathlib.Path],
    sheet_name: str,
    header_line: int = 0,
) -> pd.DataFrame:
    """The named sheet of each Excel workbook, concatenated into one frame.

    Every cell is read as text (`dtype=str`). Left to infer, pandas types a
    column of whole numbers that has one blank cell as `float64` and would
    write `12.0` where the workbook says `12`; a date column would arrive as
    `Timestamp` and a mixed column as `object`. Typing is deferred to the
    destination table and to dbt instead, where an unparseable value can be
    dropped visibly rather than guessed at.

    A workbook without `sheet_name` is skipped rather than treated as an
    error: a watched folder can hold legacy workbooks in an unrelated layout
    alongside the current ones, and requiring the sheet is what tells the
    two apart. Membership is tested against `pandas.ExcelFile.sheet_names`
    rather than by catching an exception from `parse`, because openpyxl
    raises a plain `ValueError` for malformed cell content too - catching
    that would silently discard a conforming workbook's real data.

    A file that is not a readable xlsx package at all is skipped the same
    way, and logged as an error. A watched folder the 3PL owns can receive a
    file that only has the extension (an `.xls` or an HTML export named
    `.xlsx`), and one such file must not be able to stop every other
    workbook in the folder from loading - the more so where nothing may
    delete it. The check is structural, so it stays distinguishable from the
    content errors above, which do propagate: a conforming workbook with one
    bad cell is real data that needs fixing, not something to drop quietly.

    Rows are concatenated by column name, so a workbook missing a column
    contributes nulls for it rather than shifting every later column along.
    A workbook whose columns differ from the first one's is logged as a
    warning, because that is how a schema change in the feed becomes
    visible.

    Raises:
        ValueError: A workbook has `sheet_name` but could not be read, or
            two columns snake case to the same name (which would leave the
            CSV with a duplicate header, and one of the two columns' values
            would be dropped silently by whatever loads it). Both fail the
            caller rather than skipping the workbook: unlike a missing sheet
            or a file that is not an xlsx at all, these mean a conforming
            delivery's real data cannot be read, and dropping it from a
            table that is replaced in full would be invisible.

    Two provenance columns are added, named as `pivot_dataframe` names its
    own:
        `_raw_filename`: the workbook's file name.
        `_row_number`: the row's zero-based position within that workbook.

    Column names are converted to snake case so they match the column names
    of a destination table created from `create_table_<data set>.sql`.

    Args:
        logger: Logger used for informational logging.
        file_paths: The workbooks to read.
        sheet_name: The name of the sheet to read from each workbook.
        header_line: Zero-based index of that sheet's header row.

    Returns:
        The concatenated rows, or an empty frame when no workbook has the
        sheet.
    """
    frames = []
    expected_columns: tuple[str, ...] | None = None
    for file_path in file_paths:
        if not _is_ooxml_package(file_path):
            logger.error(
                f'Skipping "{file_path.name}": it is not a readable xlsx '
                "package, despite its name"
            )
            continue
        with pd.ExcelFile(file_path) as excel_file:
            if sheet_name not in excel_file.sheet_names:
                logger.info(
                    f'Skipping "{file_path.name}": it has no sheet '
                    f'"{sheet_name}" (sheets: {excel_file.sheet_names})'
                )
                continue
            try:
                frame = excel_file.parse(
                    sheet_name, header=header_line, dtype=str
                )
            except Exception as error:
                # Deliberately not swallowed: a conforming workbook with a
                # cell openpyxl cannot read is real data, and skipping it
                # would drop a whole delivery from a table that is replaced
                # in full, silently and on every run. Re-raised only to name
                # the workbook, which openpyxl's own errors do not.
                raise ValueError(
                    f'Failed to read sheet "{sheet_name}" of '
                    f'"{file_path.name}": {error}'
                ) from error
        columns = tuple(str(column) for column in frame.columns)
        if expected_columns is None:
            expected_columns = columns
        elif columns != expected_columns:
            logger.warning(
                f'"{file_path.name}" has columns {list(columns)}, which '
                f"differ from {list(expected_columns)}; the rows are "
                "aligned by column name, so a column present in only one "
                "of them is null for the other"
            )
        frames.append(
            frame.assign(
                _raw_filename=file_path.name, _row_number=range(len(frame))
            )
        )
        logger.info(f'Read {len(frame)} rows from "{file_path.name}"')
    if not frames:
        return pd.DataFrame()
    combined = pd.concat(frames, ignore_index=True)
    snake_cased = [to_snake_case(str(column)) for column in combined.columns]
    duplicates = sorted(
        {name for name in snake_cased if snake_cased.count(name) > 1}
    )
    if duplicates:
        # Two source columns can differ only in spacing or case and snake
        # case to one name. Left alone, the CSV would carry a duplicate
        # header, `Client.copy_file_into_table` would map the destination
        # column to whichever came first, and the other column's values
        # would vanish without a word.
        raise ValueError(
            f"Snake casing the columns of {sheet_name} produced duplicate "
            f"names: {duplicates}. Source columns: {list(combined.columns)}"
        )
    combined.columns = pd.Index(snake_cased)
    return combined


def _is_ooxml_package(file_path: pathlib.Path) -> bool:
    """Whether a file is a readable OOXML (xlsx) package.

    An xlsx file is a zip archive that must contain `[Content_Types].xml`.
    Checking for that is what separates "this file is not really an xlsx" -
    an `.xls`, a CSV or an HTML export carrying the extension - from a real
    xlsx whose content is merely malformed, which `pandas` must be allowed
    to raise on.

    Only `BadZipFile` answers `False`. A missing or unreadable file
    propagates as itself: catching `OSError` here would report a vanished
    download directory as "every workbook is not really an xlsx", and the
    caller would then blame a renamed sheet for what is a missing-file
    problem.
    """
    try:
        with zipfile.ZipFile(file_path) as archive:
            return "[Content_Types].xml" in archive.namelist()
    except zipfile.BadZipFile:
        return False


def write_data_frame_to_csv(
    data_frame: pd.DataFrame, file_path: pathlib.Path
) -> pathlib.Path:
    """The path of a CSV file written from a data frame.

    The dialect written is the one `snowflake.Client.copy_file_into_table`
    loads with: one header row (`SKIP_HEADER = 1`), comma separated, double
    quotes around fields with any embedded quote doubled
    (`FIELD_OPTIONALLY_ENCLOSED_BY = '"'`).

    Every present value is quoted, and only a missing one is left as a bare
    empty field. Both halves are load-bearing, and neither is what
    `DataFrame.to_csv` does on its own:

    - Quoting every present value is what makes a backslash safe. Snowflake's
      CSV default is `ESCAPE_UNENCLOSED_FIELD = '\\'` and
      `_assemble_copy_into` does not override it, so in an *unenclosed* field
      a trailing backslash escapes the following comma. Verified against
      Snowflake: `to_csv`'s default `QUOTE_MINIMAL` leaves `ends\\` unquoted,
      and the row `ends\\,b3` loads as a single field `ends,b3` with the next
      column NULL - every later column of that row shifted along, with no
      error raised, because the `COPY` selects positionally.
    - Leaving a missing value bare is what makes it NULL.
      `EMPTY_FIELD_AS_NULL` only applies to an unenclosed empty field, so a
      quoted `""` loads as the empty string instead. `to_csv` cannot express
      this: it renders a missing value as `na_rep` (`""`) *before* the writer
      sees it, so every quoting mode that would fix the backslash also
      quotes that, turning each NULL into an empty string. Hence the
      `csv.writer` here, handed real `None`s.
    """
    file_path.parent.mkdir(parents=True, exist_ok=True)
    # `csv.QUOTE_NOTNULL` quotes every value that is not `None`; `where`
    # turns pandas' NaN/NaT into the `None` it recognises.
    with_nulls = data_frame.astype(object).where(data_frame.notna(), None)
    with file_path.open("w", newline="", encoding="utf-8") as csv_file:
        # `\n`, not `csv`'s default `\r\n`: Snowflake's `RECORD_DELIMITER`
        # accepts either, and this keeps the bytes as `DataFrame.to_csv`
        # wrote them before, so only the quoting changes.
        writer = csv.writer(
            csv_file, quoting=csv.QUOTE_NOTNULL, lineterminator="\n"
        )
        writer.writerow(with_nulls.columns)
        writer.writerows(with_nulls.itertuples(index=False, name=None))
    return file_path


def to_snake_case(name: str) -> str:
    """A ``snake_case`` form of *name*, expected in PascalCase or camelCase."""
    with_most_underscores = re.sub(r"(?<!^)(?<![A-Z])(?=[A-Z])", "_", name)
    underscores_around_numbers = re.sub(
        r"(?<!^)(?<![A-Z])(\d+)(?![A-Z])", r"_\1_", with_most_underscores
    )
    with_underscores_after_acronyms = re.sub(
        r"([A-Z]{2})([a-z])", r"\1_\2", underscores_around_numbers
    )
    with_spaces_replaced = with_underscores_after_acronyms.replace(" ", "_")
    with_double_underscores_removed = with_spaces_replaced.replace("__", "_")
    with_trailing_underscore_removed = with_double_underscores_removed.rstrip(
        "_"
    )
    return with_trailing_underscore_removed.lower()


def replace_non_alpha_numeric(
    text: str,
    replacement: str = "_",
    upper: bool = True,
    symbol_map: Optional[dict[str, str]] = None,
) -> str:
    """A sanitized form of *text* with non-alphanumeric runs replaced by *replacement*.

    Strips leading/trailing whitespace, replaces every run of characters
    outside ``[A-Za-z0-9]`` with *replacement*, and strips edge occurrences
    of *replacement*.  When *upper* is ``True`` (the default), the result is
    uppercased.

    When *symbol_map* is provided, each key is expanded to its value before
    the non-alphanumeric replacement pass.  Pass ``constants.DEFAULT_SYMBOL_MAP``
    for a common set of expansions, or supply a custom dict.
    """
    if replacement and re.search(r"[A-Za-z0-9]", replacement):
        raise ValueError(
            f"replacement must be non-alphanumeric, got {replacement!r}"
        )
    cleaned = text.strip()
    if symbol_map is not None:
        for symbol, word in symbol_map.items():
            cleaned = cleaned.replace(symbol, f" {word} ")
    if upper:
        cleaned = cleaned.upper()
    result = re.sub(r"[^A-Za-z0-9]+", lambda _: replacement, cleaned)
    if replacement:
        while result.startswith(replacement):
            result = result[len(replacement) :]
        while result.endswith(replacement):
            result = result[: -len(replacement)]
    return result


def define_asset_job(
    domain_name: division.DomainName,
    job_name_end: str,
    assets: list[dagster.AssetsDefinition] | dagster.AssetSelection,
    extra_tags: dict[str, str] | None = None,
    executor_def: "dagster.ExecutorDefinition | None" = None,
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """Defines an asset job.

    Args:
        domain_name: The job name start and the value of the tag `domain`.
        job_name_end: The end of the job's name.
        assets: The assets which the job materializes, either as a list or
            as an asset selection.
        extra_tags: Additional run tags merged with the `domain` tag. The
            `domain` tag always reflects `domain_name`.
        executor_def: Optional per-job executor (e.g. a configured
            multiprocess executor for parallel fan-out). Defaults to the
            deployment executor when omitted.
    """
    return dagster.define_asset_job(
        name=f"{domain_name}_{job_name_end}",
        selection=assets,
        tags=(extra_tags or {}) | {"domain": str(domain_name)},
        executor_def=executor_def,
    )


def skip_reason_if_job_running(
    context: (
        dagster.ScheduleEvaluationContext | dagster.SensorEvaluationContext
    ),
    job_name: str,
) -> dagster.SkipReason | None:
    """A ``SkipReason`` when a non-terminal run of ``job_name`` exists,
    otherwise ``None``.

    Lets a frequent (e.g. hourly) schedule or sensor serialize its job by
    skipping a tick whenever a prior run has not yet reached a terminal state,
    preventing overlapping runs of the same job. Only ``context.instance`` is
    used, which both context types provide.
    """
    active_runs = context.instance.get_runs(
        filters=dagster.RunsFilter(
            job_name=job_name,
            # Every non-terminal status, ``MANAGED`` included (a run managed
            # outside the Dagster control plane), as the retailer POS
            # returns module treats it too.
            statuses=[
                dagster.DagsterRunStatus.NOT_STARTED,
                dagster.DagsterRunStatus.QUEUED,
                dagster.DagsterRunStatus.MANAGED,
                dagster.DagsterRunStatus.STARTING,
                dagster.DagsterRunStatus.STARTED,
                dagster.DagsterRunStatus.CANCELING,
            ],
        ),
        limit=1,
    )
    if active_runs:
        return dagster.SkipReason(
            f"A '{job_name}' run is already in progress; skipping this tick."
        )
    return None


def rename_env_vars(
    env_var_mapping: dict,
) -> None:
    """Populates environment with existing variables under names required by dlt"""
    # One annoying thing is doing dlt this way doesn't appear to play nicely
    # with Dagster resources
    # so we need to rename some environment variables
    for key, value in env_var_mapping.items():
        if value in os.environ:
            os.environ[key] = os.environ[value]
        else:
            raise KeyError(
                f"Environment variable '{value}' not found when trying to assign to '{key}'"
            )


def pivot_dataframe(df: pd.DataFrame, file_url: str) -> pd.DataFrame:
    """
    Transforms a DataFrame into a pivoted (melted) format with added metadata columns.
    Adds two columns to the input DataFrame:
        - '_row_number': a unique row number for each record.
        - '_raw_filename': the source file URL for each record.
    The DataFrame is then melted, using these columns as identifier variables.
    Args:
        df (pd.DataFrame): The input tabular data to be transformed.
        file_url (str): The source file URL to be added as metadata.
    Returns:
        pd.DataFrame: The pivoted DataFrame with metadata columns.
    """
    df_copy = df.assign(_row_number=range(len(df)), _raw_filename=file_url)
    return df_copy.melt(id_vars=["_raw_filename", "_row_number"])


def redact_aws_credentials(input_text: str) -> str:
    """Mask AWS credentials in SQL scripts before logging."""
    patterns = [
        (r"(AWS_KEY_ID\s*=\s*')[^']+(')", r"\1<redacted>\2"),
        (r"(AWS_SECRET_KEY\s*=\s*')[^']+(')", r"\1<redacted>\2"),
        (r"([\w]*AWS_SECRET_ACCESS_KEY\s*=\s*')[^']+(')", r"\1<redacted>\2"),
        (r'(AWS_KEY_ID\s*=\s*")[^"]+(")', r"\1<redacted>\2"),
        (r'(AWS_SECRET_KEY\s*=\s*")[^"]+(")', r"\1<redacted>\2"),
        (
            r'([\w]*AWS_SECRET_ACCESS_KEY\s*=\s*")[^"]+(")',
            r"\1<redacted>\2",
        ),
        (r"(AWS_KEY_ID\s*=\s*)([^\s\)\"']+)", r"\1<redacted>"),
        (r"(AWS_SECRET_KEY\s*=\s*)([^\s\)\"']+)", r"\1<redacted>"),
        (
            r"([\w]*AWS_SECRET_ACCESS_KEY\s*=\s*)([^\s\)\"']+)",
            r"\1<redacted>",
        ),
    ]
    redacted = input_text

    for pattern, replacement in patterns:
        redacted = re.sub(pattern, replacement, redacted, flags=re.IGNORECASE)

    return redacted


def log_sql(logger: Any, label: str, sql: str) -> None:
    """Logs a SQL query with a descriptive label for manual execution."""
    logger.info(f"[SQL] {label}:\n{redact_aws_credentials(sql.strip())}")


def quote_snowflake_identifier(identifier: str) -> str:
    """Returns a safely quoted Snowflake identifier."""
    escaped_identifier = identifier.replace('"', '""')
    return f'"{escaped_identifier}"'


def escape_sql_literal(value: str) -> str:
    """Escapes single quotes for Snowflake string literals."""
    return value.replace("'", "''")
