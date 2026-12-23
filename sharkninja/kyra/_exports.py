"""Kyra's export files in S3. Each is a full snapshot, so files load oldest
first and only once.
"""

import csv
import datetime
import re
from collections.abc import Iterable, Sequence
from typing import Any, Final, NamedTuple

from sharkninja.kyra import _constants

# ASCII: \d alone also matches other scripts' digits, and strptime takes them.
_EXPORT_NAME: Final = re.compile(_constants.EXPORT_FILE_PATTERN, re.ASCII)


class ExportFile(NamedTuple):
    """One export file in S3."""

    name: str  # Also its path inside the stage.
    key: str
    exported_at: datetime.datetime  # The name's time. Daily files are 00:00.
    last_modified: datetime.datetime  # When the file landed in S3.
    size: int


class Listing(NamedTuple):
    """Export files, oldest first, and the keys that fail the pattern."""

    exports: list[ExportFile]
    unexpected: list[str]  # Recent failing keys. The run warns about them.
    ignored: int  # Older failing keys, such as one-off pulls.


def list_exports(
    s3_client: Any, bucket: str, now: datetime.datetime
) -> Listing:
    """The export files in a Kyra bucket, oldest first."""
    exports = []
    unexpected = []
    ignored = 0
    since = now - datetime.timedelta(
        days=_constants.UNEXPECTED_FILE_LOOKBACK_DAYS
    )
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(
        Bucket=bucket, Prefix=_constants.EXPORT_KEY_PREFIX
    )
    for page in pages:
        for obj in page.get("Contents", []):
            export = parse_export(obj)
            if export:
                exports.append(export)
            elif obj["LastModified"] >= since:
                unexpected.append(obj["Key"])
            else:
                ignored += 1
    exports.sort(key=lambda export: (export.exported_at, export.name))
    return Listing(exports=exports, unexpected=unexpected, ignored=ignored)


def parse_export(obj: dict[str, Any]) -> ExportFile | None:
    """An S3 object as an export file, or None if its name is not one."""
    key = obj["Key"]
    folder, _, name = key.rpartition("/")
    exported_at = export_time(name)
    if folder != _constants.EXPORT_PREFIX or exported_at is None:
        return None
    return ExportFile(
        name=name,
        key=key,
        exported_at=exported_at,
        last_modified=obj["LastModified"],
        size=obj["Size"],
    )


def export_time(name: str) -> datetime.datetime | None:
    """The time in an export file's name, or None if it is not one."""
    # fullmatch: $ alone would also accept a trailing newline.
    match = _EXPORT_NAME.fullmatch(name)
    if not match:
        return None
    day, hhmm = match.groups()
    try:
        return datetime.datetime.strptime(
            f"{day} {hhmm or '0000'}", "%Y-%m-%d %H%M"
        )
    except ValueError:
        # A date like 02-30 gives None, so the listing reports it.
        return None


def files_to_load(
    exports: Sequence[ExportFile],
    loaded: Iterable[str],
    is_prod: bool,
) -> list[ExportFile]:
    """The export files not loaded yet, oldest first.

    A failed file is never in ``loaded``, so prod runs retry it. Other runs
    pick only the newest.
    """
    loaded_names = set(loaded)
    pending = [e for e in exports if e.name not in loaded_names]
    if not is_prod:
        # Local and branch runs take only the newest files, never the
        # 2.4 TB of history.
        return pending[-_constants.NON_PROD_MAX_FILES :]
    return pending


def reuploaded(
    exports: Sequence[ExportFile],
    loaded: dict[str, datetime.datetime | None],
) -> list[str]:
    """Loaded files whose S3 copy changed after they loaded.

    The run reports them and does not reload them, so no snapshot loads twice.
    """
    tolerance = datetime.timedelta(
        seconds=_constants.REUPLOAD_TOLERANCE_SECONDS
    )
    return [
        e.name
        for e in exports
        if (modified := loaded.get(e.name)) is not None
        and e.last_modified - modified > tolerance
    ]


def read_header(s3_client: Any, bucket: str, key: str) -> list[str]:
    """A file's column names, upper-cased, from a ranged read of its start."""
    response = s3_client.get_object(
        Bucket=bucket,
        Key=key,
        Range=f"bytes=0-{_constants.HEADER_READ_BYTES - 1}",
    )
    # Split before decoding: the read can end inside a multi-byte character
    # in the post text after the header.
    first_line, newline, _ = response["Body"].read().partition(b"\n")
    if not newline:
        raise ValueError(
            f"No header line in the first {_constants.HEADER_READ_BYTES} "
            f"bytes of s3://{bucket}/{key}"
        )
    header = first_line.decode("utf-8-sig").rstrip("\r")
    # strict: an unclosed quote raises instead of parsing as a name.
    row = next(csv.reader([header], strict=True), [])
    columns = [c.strip().upper() for c in row]
    if not columns or not all(columns):
        # COPY matches by name, so it would lose a nameless column's data.
        raise ValueError(f"A column has no name in s3://{bucket}/{key}")
    return columns


def union_columns(headers: Iterable[Sequence[str]]) -> list[str]:
    """Every column in any of the headers, in first-seen order."""
    return list(dict.fromkeys(c for header in headers for c in header))
