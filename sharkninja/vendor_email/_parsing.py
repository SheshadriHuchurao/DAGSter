"""Turns one delivered file into typed rows for its feed's table.

Cells are never type-inferred. The bytes of a file, not its name, choose
the reader."""

import codecs
import contextlib
import csv
import datetime
import decimal
import fnmatch
import functools
import logging
import lzma
import math
import pathlib
import re
import shutil
import zipfile
import zlib
from collections.abc import Iterator
from typing import IO, Any, Final, NamedTuple, Optional

import pandas as pd
import xlrd
import xlrd.compdoc

import dagster
from sharkninja.seko.assets import _parsing as seko_parsing
from sharkninja.vendor_email import _constants, _feeds

_ZIP_MAGIC: Final = b"PK\x03\x04"
_OLE2_MAGIC: Final = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_BOM_AND_SPACE: Final = b"\xef\xbb\xbf \t\r\n"
# NFI's 607 pick slip report is UTF-16 under a `.csv` name.
_UTF16_BOMS: Final = (codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)
_ENGINES: Final = {"xlsx": "openpyxl", "xls": "xlrd"}
_CHUNK_BYTES: Final = 256 * 1024
_UNNAMED: Final = "unnamed_"
# Control characters only: half a surrogate pair is not UTF-8. Escaped `_`
# (`_x005F_`) matches first, so `_x005F_x001E_` stays literal.
_XLSX_CONTROL_ESCAPE: Final = re.compile(
    r"_x005[Ff]_|_x00(0[1-9A-Fa-f]|1[0-9A-Fa-f])_"
)
# A BIFF sheet holds 65,536 rows, with the banner and header rows. A sender's
# export stops there without an error.
_XLS_ROWS: Final = 65536
_WHOLE: Final = "NUMBER(38,0)"
_WHOLE_DIGITS: Final = 38
_DECIMAL_TEXT: Final = re.compile(
    r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?"
)
# Groups of exactly three digits after the first. Any other comma, such
# as the decimal comma of `1,5`, makes the cell unreadable.
_THOUSANDS: Final = re.compile(r"[+-]?\d{1,3}(?:,\d{3})+(?:\.\d*)?")
# A timestamp keeps its fraction to the microsecond: Fivetran kept the
# milliseconds XPO writes.
_MOMENT_FORMATS: Final = {
    "DATE": "%Y-%m-%d",
    "TIMESTAMP_NTZ": "%Y-%m-%d %H:%M:%S.%f",
}
_ZONED: Final = "TIMESTAMP_TZ"
# `csv.reader` refuses a field over 131,072 characters, which a valid report
# can hold. The limit is process-wide, so it is only ever raised.
csv.field_size_limit(max(csv.field_size_limit(), 2**31 - 1))
_EXCEL_DAY_ZERO: Final = datetime.date(1899, 12, 31)
_WINDOWS_1252_FALLBACK: Final = "vendor_email_windows_1252"
# Year first is never ambiguous, so these are tried for every feed.
_ISO_FORMATS: Final = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
)
_DATE_SEPARATORS: Final = ("/", "-", ".")
_TIME_SUFFIXES: Final = (
    " %H:%M:%S",
    " %H:%M",
    " %I:%M:%S %p",
    " %I:%M %p",
    "",
)
# What the third-party readers raise on damaged or mislabelled bytes.
# Caught only around read calls, so the same error in this code is a bug.
_READ_COMPRESSION: Final = frozenset(
    {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}
)
_UNREADABLE_CONTENT: Final = (
    ValueError,
    csv.Error,
    KeyError,
    zipfile.BadZipFile,
    xlrd.compdoc.CompDocError,
    xlrd.XLRDError,
    RuntimeError,
    zlib.error,
    # Raised from inside a workbook, whose parts can be LZMA.
    lzma.LZMAError,
    SyntaxError,
)


class Rows(NamedTuple):
    """A file's cells as read, before mapping."""

    # The cells under their source headers, as read.
    frame: pd.DataFrame
    # The sheet read, or None for a CSV.
    sheet: Optional[str]
    # The headers that no declared column takes, left unread.
    skipped: tuple[str, ...] = ()
    # Data rows (from 1) with a field past the header, blanked.
    overlong: tuple[int, ...] = ()
    # An .xls sheet at its row limit: the sender may have cut the rest.
    truncated: bool = False


class Parsed(NamedTuple):
    """One file's rows, typed for its feed's table."""

    # Where the rows came from: a zip member's name, or the attachment's.
    file_name: str
    # The sheet read, or None for a CSV.
    sheet: Optional[str]
    # The declared columns in feed order, then `_row_number`.
    frame: pd.DataFrame
    # Reduced headers the feed does not declare.
    undeclared: tuple[str, ...]
    # Declared headers the file did not carry.
    absent: tuple[str, ...]
    # Per column, the count of cells loaded as NULL.
    unreadable: dict[str, int]
    # The rows with more fields than the header, not loaded.
    skipped_rows: tuple[int, ...] = ()
    # The sheet filled the .xls row limit, so rows may be missing.
    truncated: bool = False


def reject(description: str) -> dagster.Failure:
    """A failure that no retry can fix, because the content is wrong."""
    return dagster.Failure(description, allow_retries=False)


def parse_delivery(
    path: pathlib.Path,
    file_name: str,
    feed: _feeds.Feed,
    scratch: pathlib.Path,
    logger: logging.Logger,
) -> list[Parsed]:
    """Every file of one delivery parsed: the attachment itself, or each
    matching member of a zip, opened here and never in the sensor."""
    if feed.file_format != "zip":
        return [parse_file(path, file_name, feed, logger)]
    parsed = []
    try:
        for member_name, member_path in extract_members(
            path, file_name, feed, scratch, logger
        ):
            try:
                parsed.append(
                    parse_file(member_path, member_name, feed, logger)
                )
            except dagster.Failure as error:
                raise reject(
                    f"In {file_name!r}: {error.description or error}"
                ) from error
            finally:
                # A day replay keeps only the gzips until its load.
                member_path.unlink(missing_ok=True)
    finally:
        # A refused zip leaves no member behind: a part-extracted one, or
        # the members after the one that failed.
        shutil.rmtree(scratch, ignore_errors=True)
    return parsed


def parse_file(
    path: pathlib.Path,
    file_name: str,
    feed: _feeds.Feed,
    logger: logging.Logger,
) -> Parsed:
    """One file's rows mapped onto the feed's columns. `file_name` is
    the name it was delivered under, which every refusal names."""
    return map_columns(
        read_rows(path, file_name, feed), file_name, feed, logger
    )


def sniff(path: pathlib.Path) -> str:
    """What a file's first bytes say it is: `xlsx`, `xls`, `markup`,
    `empty` (no bytes, or only a byte order mark and whitespace) or `text`."""
    with path.open("rb") as source:
        head = source.read(512)
        # Content may follow a blank head, so read to the end.
        blank = not head.strip(_BOM_AND_SPACE) and not any(
            chunk.strip(_BOM_AND_SPACE)
            for chunk in iter(lambda: source.read(65536), b"")
        )
    if blank:
        return "empty"
    if head.startswith(_ZIP_MAGIC):
        return "xlsx"
    if head.startswith(_OLE2_MAGIC):
        return "xls"
    if head.lstrip(_BOM_AND_SPACE).startswith(b"<"):
        return "markup"
    return "text"


def read_rows(path: pathlib.Path, file_name: str, feed: _feeds.Feed) -> Rows:
    """A file's cells, and the sheet they came from. A refusal names the
    file by `file_name`, the delivered name, not by `path`.

    Raises:
        dagster.Failure: The file is markup, empty, damaged or mislabelled.
    """
    kind = sniff(path)
    declared = feed.content_format
    formats = (declared, *feed.extra_formats)
    if kind == "empty":
        raise reject(
            f"'{file_name}' is empty: the attachment has no content. Ask the "
            "vendor to resend it."
        )
    if kind == "markup":
        raise reject(
            f"{file_name!r} is an HTML or XML export, not a {declared} file. "
            "No parser for that format exists yet, so it is not loaded."
        )
    # The engine follows the bytes, so xlsx and xls accept each other.
    if not any((form == "csv") == (kind == "text") for form in formats):
        raise reject(
            f"{file_name!r} was declared {' or '.join(formats)} but its content is "
            f"{kind}. The vendor changed format; update the feed record."
        )
    if kind == "text":
        return _read_csv(path, file_name, feed)
    return _read_workbook(path, file_name, _ENGINES[kind], feed)


def map_columns(
    rows: Rows,
    file_name: str,
    feed: _feeds.Feed,
    logger: logging.Logger,
) -> Parsed:
    """A file's rows mapped onto the declared columns by header, after
    the header map.

    Blank rows drop after numbering. A sheet with no cells is zero rows.

    Raises:
        dagster.Failure: A header repeats or is missing, or all rows overrun.
    """
    if _has_no_cells(rows):
        logger.info(
            "%r has no cells at all; loading it as a delivery of zero rows",
            file_name,
        )
        empty, _ = _typed_columns(rows.frame, feed, pd.Series(dtype=int))
        return Parsed(file_name, rows.sheet, empty, (), (), {})
    frame, skipped_keys = _keyed(rows, file_name, feed)
    keys = list(frame.columns)
    blank = frame.map(_is_blank)
    positions = pd.Series(range(1, len(frame) + 1), index=frame.index)
    kept = ~blank.all(axis=1)
    frame, positions, blank = (
        frame.loc[kept],
        positions.loc[kept],
        blank.loc[kept],
    )
    absent = tuple(
        column.header for column in feed.columns if column.header not in frame
    )
    _assert_required_present(feed, absent, file_name)
    if rows.overlong and frame.empty:
        raise reject(
            f"Every data row of {file_name!r} has more fields than its "
            "header. The vendor changed the layout; nothing was loaded."
        )
    out, unreadable = _typed_columns(frame, feed, positions)
    parsed = Parsed(
        file_name,
        rows.sheet,
        out,
        (*_undeclared(keys, blank, feed), *skipped_keys),
        absent,
        unreadable,
        rows.overlong,
        rows.truncated,
    )
    _log_mapping(logger, parsed)
    return parsed


def coerce(
    values: pd.Series, sql_type: str, day_first: bool
) -> tuple[pd.Series, int]:
    """A column's cells as text that Snowflake reads as the declared type.

    A cell that is not a value of the type becomes None, and is counted."""
    text = values.map(lambda value: str(value).strip())
    present = text != ""
    if sql_type == _WHOLE:
        converted = text.map(_without_thousands).map(
            _whole_text, na_action="ignore"
        )
    elif sql_type == "FLOAT":
        converted = text.map(_without_thousands).map(
            _float_text, na_action="ignore"
        )
    elif sql_type == _ZONED:
        converted = parse_instants(text.where(present), day_first)
    elif sql_type in _MOMENT_FORMATS:
        cells = text.where(present)
        walls = pd.Series(None, index=cells.index, dtype=object)
        if sql_type == "TIMESTAMP_NTZ":
            # Snowflake keeps the wall time of a cell naming an offset,
            # which the pattern writes without it.
            walls = cells.map(_offset_moment, na_action="ignore")
        moments = parse_moments(cells.where(walls.isna()), day_first).where(
            walls.isna(), walls
        )
        converted = moments.map(
            functools.partial(_moment_text, pattern=_MOMENT_FORMATS[sql_type])
        )
    else:
        # An Excel error cell such as `#N/A` arrives as NaN.
        cells = values.map(cell_text).where(values.notna())
        converted = cells.where(cells != "", None)
    unreadable = int((present & converted.isna()).sum())
    return converted.astype(object).where(converted.notna(), None), unreadable


def cell_text(value: object) -> str:
    """A cell as text. An Excel date or time is ISO 8601 UTC, as Fivetran
    wrote it (`1899-12-31T08:53:32Z`)."""
    if isinstance(value, datetime.datetime):
        moment = value
    elif isinstance(value, datetime.date):
        moment = datetime.datetime.combine(value, datetime.time())
    elif isinstance(value, datetime.time):
        moment = datetime.datetime.combine(_EXCEL_DAY_ZERO, value)
    else:
        return str(value)
    return f"{moment.replace(tzinfo=None).isoformat()}Z"


def parse_moments(text: pd.Series, day_first: bool) -> pd.Series:
    """Dates and times parsed in the feed's one day-month order.

    The formats are explicit: per-cell inference swaps day and month."""
    parsed = pd.Series(pd.NaT, index=text.index, dtype="datetime64[ns]")
    for pattern in moment_formats(day_first):
        pending = parsed.isna() & text.notna()
        if not pending.any():
            break
        parsed[pending] = pd.to_datetime(
            text[pending], format=pattern, errors="coerce"
        )
    # A year past pandas' range (1677 to 2262), such as a 9999-12-31
    # sentinel, is NaT above and parsed by the standard library instead.
    pending = parsed.isna() & text.notna()
    if pending.any():
        parsed = parsed.astype(object)
        parsed[pending] = text[pending].map(
            functools.partial(_strptime, patterns=moment_formats(day_first))
        )
    return parsed


def parse_instants(text: pd.Series, day_first: bool) -> pd.Series:
    """Zoned timestamps as ISO 8601 text with an offset, so that Snowflake
    does not apply the session zone. A naive cell is UTC."""
    zoned = text.map(_zoned_text, na_action="ignore")
    naive = parse_moments(text.where(zoned.isna()), day_first)
    return zoned.where(zoned.notna(), naive.map(_utc_text, na_action="ignore"))


def moment_formats(day_first: bool) -> list[str]:
    """Every format tried, ISO first and then the feed's order only."""
    order = ("%d", "%m") if day_first else ("%m", "%d")
    return [
        *_ISO_FORMATS,
        *(
            f"{order[0]}{separator}{order[1]}{separator}{year}{suffix}"
            for separator in _DATE_SEPARATORS
            for year in ("%Y", "%y")
            for suffix in _TIME_SUFFIXES
        ),
    ]


def extract_members(
    archive_path: pathlib.Path,
    file_name: str,
    feed: _feeds.Feed,
    scratch: pathlib.Path,
    logger: logging.Logger,
) -> list[tuple[str, pathlib.Path]]:
    """Every member matching the feed's member patterns, on local disk.
    A refusal names the archive by `file_name`, its delivered name.

    Raises:
        dagster.Failure: The archive is unreadable, too big, nested or empty.
    """
    scratch.mkdir(parents=True, exist_ok=True)
    extracted: list[tuple[str, pathlib.Path]] = []
    unpacked = 0
    unreadable = f"{file_name!r} is not a readable zip"
    with _open_zip(archive_path, unreadable) as archive:
        for index, info in enumerate(_members(archive, file_name, unreadable)):
            name = pathlib.PurePosixPath(info.filename).name
            if not _wanted(name, file_name, feed, logger):
                continue
            if info.compress_type not in _READ_COMPRESSION:
                # Damaged bzip2 raises a bare OSError, and LZMA buffers far
                # past a read's size before the caps can count it.
                raise reject(
                    f"{name!r} in {file_name!r} uses compression method "
                    f"{info.compress_type}. Only stored and deflated members "
                    "are read."
                )
            target = scratch / f"member-{index:03d}"
            with _refusing(unreadable):
                source = archive.open(info)
            with source, target.open("wb") as sink:
                unpacked += _copy_capped(
                    source,
                    sink,
                    name,
                    _constants.MAX_ARCHIVE_BYTES - unpacked,
                    unreadable,
                )
            extracted.append((name, target))
    if not extracted:
        raise reject(
            f"No member of {file_name!r} matches "
            f"{list(feed.member_globs)}."
        )
    return extracted


def _typed_columns(
    frame: pd.DataFrame, feed: _feeds.Feed, positions: pd.Series
) -> tuple[pd.DataFrame, dict[str, int]]:
    """The declared columns typed in feed order, then `_row_number`, and
    per column how many cells were unreadable."""
    typed: dict[str, pd.Series] = {}
    unreadable: dict[str, int] = {}
    for column in feed.columns:
        values = (
            frame[column.header]
            if column.header in frame
            else pd.Series("", index=frame.index)
        )
        typed[column.name], bad = coerce(
            values, column.sql_type, feed.day_first
        )
        if bad:
            unreadable[column.name] = bad
    out = pd.DataFrame(typed, index=frame.index).assign(_row_number=positions)
    return out.reset_index(drop=True), unreadable


def _keyed(
    rows: Rows, file_name: str, feed: _feeds.Feed
) -> tuple[pd.DataFrame, list[str]]:
    """The frame relabelled by reduced header through the header map, and
    the skipped headers' keys. Fails when two headers reduce or map to one
    key."""
    # Keyed as pandas keys an empty header, so a whitespace one is
    # decoration too, not a name two such headers collide on.
    keys = [
        _feeds.header_key(
            f"Unnamed: {index}" if _is_unnamed(header) else header
        )
        for index, header in enumerate(rows.frame.columns)
    ]
    skipped_keys = [_feeds.header_key(header) for header in rows.skipped]
    _assert_unique(
        [*keys, *skipped_keys],
        [*(str(header) for header in rows.frame.columns), *rows.skipped],
        file_name,
    )
    mapped = _mapped(keys, feed)
    kept = [key != "" for key in mapped]
    _assert_unique(
        [key for key, keep in zip(mapped, kept) if keep],
        [str(h) for h, keep in zip(rows.frame.columns, kept) if keep],
        file_name,
    )
    # Relabelled without copying the cells: the input is read, never
    # changed, and a large file should not be held twice.
    frame = rows.frame.set_axis(pd.Index(mapped), axis=1, copy=False)
    return (frame if all(kept) else frame.loc[:, kept]), skipped_keys


def _mapped(keys: list[str], feed: _feeds.Feed) -> list[str]:
    """Each header as the map names it, empty when dropped. A dropped
    declared header that nothing replaces stays, so old layouts load."""
    header_map = dict(feed.header_map)
    taken = {header_map[key] for key in keys if header_map.get(key)}
    declared = {column.header for column in feed.columns}
    targets = [header_map.get(key, key) for key in keys]
    return [
        key if not target and key in declared and key not in taken else target
        for key, target in zip(keys, targets)
    ]


def _undeclared(
    keys: list[str], blank: pd.DataFrame, feed: _feeds.Feed
) -> tuple[str, ...]:
    """Reduced headers the feed does not declare, leaving out a
    blank-header column with no values, which is decoration."""
    declared = {column.header for column in feed.columns}
    return tuple(
        key
        for key in keys
        if key not in declared
        and not (key.startswith(_UNNAMED) and bool(blank[key].all()))
    )


def _quoting(feed: _feeds.Feed) -> int:
    """A pipe feed has no quote rule: an unclosed `"` would merge the
    next rows into one field. Every other feed follows RFC 4180."""
    return csv.QUOTE_NONE if feed.delimiter == "|" else csv.QUOTE_MINIMAL


def _read_csv(path: pathlib.Path, file_name: str, feed: _feeds.Feed) -> Rows:
    """The feed's columns of a CSV, as text. UTF-16 on its byte order mark,
    else UTF-8 with Windows-1252 bytes. Rows with extra fields blank."""
    options: dict[str, Any] = {
        "dtype": str,
        "keep_default_na": False,
        "na_filter": False,
        "skip_blank_lines": False,
        "sep": feed.delimiter,
        "quoting": _quoting(feed),
        "skiprows": feed.header_row,
        "encoding": _text_encoding(path),
        # Byte by byte: one stray `ñ` must not garble a whole UTF-8 file.
        "encoding_errors": _WINDOWS_1252_FALLBACK,
        # Extra fields on the first row would otherwise become the index.
        "index_col": False,
    }
    unreadable = f"Could not read {file_name!r} as a CSV"
    try:
        with _refusing(unreadable, besides=(pd.errors.EmptyDataError,)):
            header_frame = pd.read_csv(path, nrows=0, **options)
    except pd.errors.EmptyDataError as error:
        raise reject(f"{file_name!r} is empty.") from error
    sent, overlong = _csv_layout(path, feed, options, unreadable)
    _assert_named_once(sent, file_name)
    headers = [str(header) for header in header_frame]
    declared = {column.header for column in feed.columns}
    declared.update(source for source, _ in feed.header_map)
    wanted = {
        header
        for header in headers
        if _feeds.header_key(header) in declared
        or _feeds.header_key(header).startswith(_UNNAMED)
        or _is_unnamed(header)
    }
    with _refusing(unreadable):
        frame = pd.read_csv(path, usecols=wanted.__contains__, **options)
    # pandas would load the first fields of such a row and drop the rest.
    frame.iloc[[position - 1 for position in overlong]] = ""
    # A blank header is keyed by its place in the file, as pandas keys an
    # empty one, so a skipped column cannot shift it onto another's key.
    places = [
        index for index, header in enumerate(headers) if header in wanted
    ]
    frame.columns = pd.Index(
        f"Unnamed: {place}" if _is_unnamed(header) else header
        for place, header in zip(places, frame.columns)
    )
    return Rows(
        frame,
        None,
        tuple(header for header in headers if header not in wanted),
        overlong,
    )


def _text_encoding(path: pathlib.Path) -> str:
    """UTF-16 when its byte order mark leads the file, else UTF-8."""
    with path.open("rb") as source:
        return "utf-16" if source.read(2) in _UTF16_BOMS else "utf-8-sig"


def _windows_1252_bytes(error: UnicodeError) -> tuple[str, int]:
    """The bytes that a UTF-8 decode failed on, read as Windows-1252. Its
    five undefined bytes become U+FFFD."""
    if not isinstance(error, UnicodeDecodeError):
        raise error
    bad = error.object[error.start : error.end]
    return bytes(bad).decode("cp1252", errors="replace"), error.end


codecs.register_error(_WINDOWS_1252_FALLBACK, _windows_1252_bytes)


def _csv_layout(
    path: pathlib.Path,
    feed: _feeds.Feed,
    options: dict[str, Any],
    unreadable: str,
) -> tuple[list[str], tuple[int, ...]]:
    """The header row as sent, and the data rows (from 1) with a non-blank
    field beyond the header. Blank extra fields are a trailing delimiter."""
    with path.open(
        encoding=options["encoding"],
        errors=options["encoding_errors"],
        newline="",
    ) as source:
        records = csv.reader(
            source, delimiter=feed.delimiter, quoting=options["quoting"]
        )
        with _refusing(unreadable):
            for _ in range(feed.header_row):
                next(records, None)
            header = next(records, [])
            overlong = tuple(
                position
                for position, fields in enumerate(records, start=1)
                if any(field.strip() for field in fields[len(header) :])
            )
    return header, overlong


def _read_workbook(
    path: pathlib.Path, file_name: str, engine: str, feed: _feeds.Feed
) -> Rows:
    """One sheet of a workbook as cells, chosen by the feed's names, read
    from the one open workbook that lists them."""
    unreadable = f"Could not read {file_name!r} as a workbook"
    with _refusing(unreadable):
        opened = pd.ExcelFile(path, engine=engine)
    with opened as workbook:
        with _refusing(unreadable):
            listed = workbook.sheet_names
        available = [str(name) for name in listed]
        if not available:
            raise reject(f"{file_name!r} has no worksheet.")
        if not feed.sheets:
            sheet = available[0]
        else:
            # SEKO's resolver raises ValueError when no sheet matches:
            # the vendor renamed it, which is the content's fault.
            with _refusing(unreadable):
                sheet = seko_parsing.resolve_sheet(
                    available, feed.sheets, "data"
                )
        # The header row as sent: parsed with it, pandas renames a repeat.
        with _refusing(unreadable):
            head = workbook.parse(
                sheet_name=sheet,
                dtype=object,
                keep_default_na=False,
                na_filter=False,
                header=None,
                nrows=feed.header_row + 1,
            )
        if len(head) > feed.header_row:
            _assert_named_once(list(head.iloc[feed.header_row]), file_name)
        # Cells, not text: a date cell is then written as Fivetran wrote it.
        with _refusing(unreadable):
            frame = workbook.parse(
                sheet_name=sheet,
                dtype=object,
                keep_default_na=False,
                na_filter=False,
                header=feed.header_row,
            )
        # BIFF stops at 65,536 rows, header included: DSV's export is cut there.
        full = (
            engine == "xlrd" and len(frame) + feed.header_row + 1 >= _XLS_ROWS
        )
    if engine == "openpyxl":
        _decode_control_escapes(frame)
    return Rows(frame, sheet, truncated=full)


def _open_zip(path: pathlib.Path, unreadable: str) -> zipfile.ZipFile:
    """A zip opened for reading, refused as `unreadable` when its bytes
    are no zip."""
    with _refusing(unreadable):
        return zipfile.ZipFile(path)


def _members(
    archive: zipfile.ZipFile, archive_name: str, unreadable: str
) -> list[zipfile.ZipInfo]:
    """An archive's files, folders left out.

    Raises:
        dagster.Failure: The listing is unreadable or holds too many members.
    """
    with _refusing(unreadable):
        listed = archive.infolist()
    members = [info for info in listed if not info.is_dir()]
    if len(members) > _constants.MAX_ARCHIVE_MEMBERS:
        raise reject(
            f"{archive_name!r} holds {len(members)} members, "
            f"more than {_constants.MAX_ARCHIVE_MEMBERS}."
        )
    return members


def _wanted(
    name: str, archive_name: str, feed: _feeds.Feed, logger: logging.Logger
) -> bool:
    """Whether a member matches the feed's member patterns. One that does
    not is logged and skipped.

    Raises:
        dagster.Failure: The member is itself an archive.
    """
    if name.lower().endswith(".zip"):
        raise reject(
            f"{archive_name!r} holds the nested archive {name!r}. Nested "
            "archives are not opened."
        )
    if any(
        fnmatch.fnmatchcase(name.lower(), glob) for glob in feed.member_globs
    ):
        return True
    logger.info(
        "Skipping member %r of %r: it matches no member pattern",
        name,
        archive_name,
    )
    return False


def _copy_capped(
    source: IO[bytes],
    sink: IO[bytes],
    name: str,
    archive_budget: int,
    unreadable: str,
) -> int:
    """Copies a member, and stops past the member cap or what is left of
    the archive's. Corrupt compressed data is refused, with no retry."""
    copied = 0
    while True:
        with _refusing(unreadable):
            chunk = source.read(_CHUNK_BYTES)
        if not chunk:
            return copied
        copied += len(chunk)
        if copied > _constants.MAX_MEMBER_BYTES:
            raise reject(
                f"{unreadable}: {name!r} unpacks past "
                f"{_constants.MAX_MEMBER_BYTES} bytes. The archive is "
                "malformed or not what it claims to be."
            )
        if copied > archive_budget:
            raise reject(
                f"{unreadable}: it unpacks past {_constants.MAX_ARCHIVE_BYTES} "
                f"bytes in all at {name!r}. It is malformed or not what it "
                "claims to be."
            )
        sink.write(chunk)


@contextlib.contextmanager
def _refusing(
    unreadable: str, besides: tuple[type[Exception], ...] = ()
) -> Iterator[None]:
    """Refuses the content for good when the read call inside fails on its
    bytes. `besides` names the exceptions that the caller handles."""
    try:
        yield
    except besides:
        raise
    except _UNREADABLE_CONTENT as error:
        raise reject(f"{unreadable}: {error}") from error
    except OSError as error:
        # openpyxl raises an OSError with no errno for a zip with no
        # workbook part. One with an errno is the filesystem's, and retried.
        if error.errno is not None:
            raise
        raise reject(f"{unreadable}: {error}") from error


def _assert_unique(
    keys: list[str], headers: list[str], file_name: str
) -> None:
    """Fails when two source headers reduce to the same key."""
    first: dict[str, str] = {}
    for key, header in zip(keys, headers):
        if key in first:
            raise reject(
                f"Headers {first[key]!r} and {header!r} in {file_name!r} both "
                f"reduce to {key!r}; one column's values would be dropped."
            )
        first[key] = header


def _assert_named_once(headers: list[Any], file_name: str) -> None:
    """Fails when a header as sent repeats by reduced key. pandas renames
    a repeat to `a.1`, and its values would load nowhere."""
    named = [str(header) for header in headers if not _is_unnamed(header)]
    _assert_unique(
        [_feeds.header_key(header) for header in named], named, file_name
    )


def _assert_required_present(
    feed: _feeds.Feed, absent: tuple[str, ...], file_name: str
) -> None:
    """Fails when a header the feed requires is missing: the vendor
    dropped or renamed a column, or moved the header row."""
    required = [
        column.header
        for column in feed.columns
        if not column.optional and column.header in absent
    ]
    if required:
        raise reject(
            f"{file_name!r} lacks {len(required)} required header(s) "
            f"{required}. The vendor changed the layout; fix the file or "
            "the feed record, then relaunch."
        )


def _has_no_cells(rows: Rows) -> bool:
    """Whether a file held no header and no row at all."""
    return rows.frame.columns.empty and not rows.skipped


def _is_unnamed(header: object) -> bool:
    """Whether a header cell is empty or whitespace, no name either way.
    Read without NA filtering, an empty cell is "" or None, never NaN."""
    return header is None or _is_blank(header)


def _is_blank(value: object) -> bool:
    """Whether a cell holds nothing but whitespace."""
    return not str(value).strip()


def _without_thousands(text: str) -> Optional[str]:
    """A number's text without its thousands separators, or None when
    it holds a comma that is not one."""
    if "," not in text:
        return text
    if _THOUSANDS.fullmatch(text):
        return text.replace(",", "")
    return None


def _decode_control_escapes(frame: pd.DataFrame) -> None:
    """Decodes xlsx's `_x001E_` escapes in text cells in place, as Fivetran
    did."""
    for position in range(frame.shape[1]):
        # `object`, so a number cell stays `42`, not `42.0`.
        frame.isetitem(
            position,
            pd.Series(
                [
                    (
                        _XLSX_CONTROL_ESCAPE.sub(_decoded_escape, cell)
                        if isinstance(cell, str)
                        else cell
                    )
                    for cell in frame.iloc[:, position]
                ],
                index=frame.index,
                dtype=object,
            ),
        )


def _decoded_escape(match: re.Match[str]) -> str:
    """One xlsx escape's character: `_` for `_x005F_`."""
    return chr(int(match.group(1), 16)) if match.group(1) else "_"


def _whole_text(text: str) -> Optional[str]:
    """A whole number's exact digits, or None for text that is not a whole
    number or that has more digits than NUMBER(38,0) holds."""
    if not _DECIMAL_TEXT.fullmatch(text):
        return None
    try:
        number = decimal.Decimal(text)
        if not number.is_zero() and number.adjusted() >= _WHOLE_DIGITS:
            return None
        if number != number.to_integral_value():
            return None
    # An exponent past the decimal context's range: `1e9999999999999999999`.
    except decimal.InvalidOperation:
        return None
    return str(int(number))


def _float_text(text: str) -> Optional[str]:
    """A finite number's text for Snowflake, or None. `float` rounds as
    Fivetran did, where `pd.to_numeric` can land one bit off."""
    if not text.isascii() or "_" in text:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    if not math.isfinite(number):
        return None
    return repr(number)


def _moment_text(moment: datetime.datetime, pattern: str) -> Optional[str]:
    """A parsed moment as the text Snowflake loads, None when absent."""
    if pd.isna(moment):
        return None
    # Linux's `%Y` drops the zeros of a year below 1000, such as `0001`.
    return moment.strftime(pattern.replace("%Y", f"{moment.year:04d}"))


def _utc_text(moment: datetime.datetime) -> str:
    """A naive moment read as UTC, as ISO 8601 text with its offset."""
    return moment.replace(tzinfo=datetime.timezone.utc).isoformat(
        timespec="microseconds"
    )


def _strptime(text: str, patterns: list[str]) -> Optional[datetime.datetime]:
    """Text parsed by the first pattern that reads it, or None."""
    for pattern in patterns:
        with contextlib.suppress(ValueError):
            return datetime.datetime.strptime(text, pattern)
    return None


def _zoned_text(text: str) -> Optional[str]:
    """ISO 8601 text with its own offset, normalised, or None when it is
    not ISO or names no offset."""
    moment = _offset_moment(text)
    return (
        None if moment is None else moment.isoformat(timespec="microseconds")
    )


def _offset_moment(text: str) -> Optional[datetime.datetime]:
    """ISO 8601 text naming its own offset, parsed, or None when it is
    not ISO or names no offset."""
    try:
        moment = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    return moment if moment.tzinfo is not None else None


def _log_mapping(logger: logging.Logger, parsed: Parsed) -> None:
    """Logs counts and column names, never a cell value: pick slips
    carry consignee names and addresses."""
    logger.info(
        "Parsed %d row(s) from %r; undeclared %s; absent %s",
        len(parsed.frame),
        parsed.file_name,
        list(parsed.undeclared),
        list(parsed.absent),
    )
    if parsed.unreadable:
        logger.warning(
            "Loaded unreadable cells of %r as NULL, per column: %s",
            parsed.file_name,
            parsed.unreadable,
        )
    if parsed.truncated:
        logger.warning(
            "%r fills the .xls row limit: the sender may have cut the rest",
            parsed.file_name,
        )
    if parsed.skipped_rows:
        logger.warning(
            "Skipped %d row(s) of %r holding more fields than the header, "
            "which would load shifted; data rows %s",
            len(parsed.skipped_rows),
            parsed.file_name,
            list(parsed.skipped_rows),
        )
