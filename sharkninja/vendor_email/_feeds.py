"""One record per vendor report, with every field that differs between
vendors, so that no other module has a branch for one vendor."""

import dataclasses
import functools
import itertools
import pathlib
import re
from typing import Final, Literal, NamedTuple, cast

from sharkninja.common import division, utils
from sharkninja.vendor_email import _constants

FileFormat = Literal["csv", "xlsx", "xls", "zip"]
MemberFormat = Literal["csv", "xlsx", "xls"]

SQL_TYPES: Final = frozenset(
    {
        "VARCHAR",
        "NUMBER(38,0)",
        "FLOAT",
        "DATE",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_TZ",
    }
)

_CREATE_TABLE_SQL: Final = (
    pathlib.Path(__file__).parent / "sql" / "create_table_feed.sql"
).read_text(encoding="utf-8")

FILE_NAME_COLUMN: Final = "_file_name"
LOADED_AT_COLUMN: Final = "_loaded_at"

# Every table ends with these, in this order. The loader names each
# column it writes, so order matters only to `create_table_sql`.
METADATA_DDL: Final = (
    ("_feed_id", "VARCHAR NOT NULL"),
    ("_attachment_key", "VARCHAR NOT NULL"),
    (FILE_NAME_COLUMN, "VARCHAR NOT NULL"),
    ("_attachment_name", "VARCHAR NOT NULL"),
    ("_sheet_name", "VARCHAR"),
    ("_row_number", "NUMBER(38,0) NOT NULL"),
    # The RFC 5322 `Message-ID`. Only the manifest keeps Graph's own id.
    ("_message_id", "VARCHAR"),
    ("_sender", "VARCHAR"),
    ("_received_at", "TIMESTAMP_TZ NOT NULL"),
    ("_received_date", "DATE NOT NULL"),
    ("_content_sha256", "VARCHAR"),
    ("_source", "VARCHAR NOT NULL"),
    (LOADED_AT_COLUMN, "TIMESTAMP_TZ NOT NULL"),
)

# The metadata the parsed CSV carries. `copy_fields` stamps the other
# two itself: the load time and the file-name literal.
METADATA_COLUMNS: Final = tuple(
    name
    for name, _ in METADATA_DDL
    if name not in (FILE_NAME_COLUMN, LOADED_AT_COLUMN)
)

_NOT_ALPHANUMERIC: Final = re.compile(r"[^a-z0-9]+")
_IDENTIFIER: Final = re.compile(r"[a-z_][a-z0-9_]*")
_SHEET_SEPARATORS: Final = re.compile(r"[_\s]+")
_WHOLE_ADDRESS: Final = re.compile(r"[^@\s]+@[^@\s]+")
_SENDER: Final = re.compile(r"[^@\s]*@[^@\s]+")
_ALIAS: Final = re.compile(
    re.escape(_constants.ALIAS_PREFIX)
    + r"[a-z0-9._-]+"
    + re.escape(_constants.ALIAS_DOMAIN)
)


@dataclasses.dataclass(frozen=True)
class Column:
    """One column of a feed's table, and the header it is read from."""

    # The source header, as `header_key` reduces it.
    header: str
    # The declared type, which the parser coerces to.
    sql_type: str = "VARCHAR"
    # Whether a file can omit the header without a failure.
    optional: bool = False
    _: dataclasses.KW_ONLY
    # The Fivetran column name, so dbt needs no renames.
    name: str = ""
    # The table comment: `PII: ...` or `JUNK: ...`.
    comment: str = ""

    def __post_init__(self) -> None:
        if not self.name:
            object.__setattr__(self, "name", self.header)


class Feed(NamedTuple):
    """One vendor report, and everything that differs about it."""

    # The name of the job, both assets, the table and its pool.
    feed_id: str
    # The vendor, for descriptions and logs.
    vendor: str
    # What one delivery holds.
    description: str
    # `smarketing+<tag>` addresses. Empty: routed by sender.
    aliases: tuple[str, ...]
    # Whole addresses or `@domain` suffixes, in lower case.
    senders: tuple[str, ...]
    # Lower-case `fnmatch` patterns on the file name.
    attachment_globs: tuple[str, ...]
    # What the attachment is.
    file_format: FileFormat
    # The declared columns, in table order.
    columns: tuple[Column, ...]
    # The longest normal gap. None: the vendor stopped.
    max_hours_stale: int | None
    # How often deliveries arrive, for check messages.
    cadence: str
    # Accepted sheet names, in lower case. Empty: the first.
    sheets: tuple[str, ...] = ()
    # The zero-based row with the headers, below banners.
    header_row: int = 0
    # Whether ambiguous numeric dates are day-first.
    day_first: bool = False
    delimiter: str = ","
    # What the matching members of a zip are.
    member_format: MemberFormat | None = None
    # Lower-case `fnmatch` patterns that select a zip's members.
    member_globs: tuple[str, ...] = ()
    # Patterns of the non-data files beside the report.
    ignored_globs: tuple[str, ...] = ()
    # The column whose values tell this feed's renamed file from a sibling
    # feed's with the same columns. Empty: columns alone must decide.
    identity_column: str = ""
    # Names of another site's reports that the vendor still sends. A file
    # named so is never loaded here by its content.
    foreign_globs: tuple[str, ...] = ()
    # Other formats the file can be in, read as the bytes show.
    extra_formats: tuple[MemberFormat, ...] = ()
    # Pairs of an attachment glob and its only senders. A listed glob holds
    # even if another glob matches the name.
    sender_globs: tuple[tuple[str, tuple[str, ...]], ...] = ()
    # Pairs of reduced source header and declared header, empty to drop
    # it. Set from `header_maps.yml` when the catalog loads, never in a record.
    header_map: tuple[tuple[str, str], ...] = ()

    @property
    def data_set_def(self) -> division.PartitionedDataSetDef:
        """The parsed CSVs, and the table and stage they load."""
        return division.PartitionedDataSetDef(
            domain_name=_constants.DOMAIN, raw_data_set_name=self.feed_id
        )

    @property
    def raw_data_set_def(self) -> division.PartitionedDataSetDef:
        """The untouched attachments and their delivery records."""
        return division.PartitionedDataSetDef(
            domain_name=_constants.DOMAIN,
            raw_data_set_name=f"{self.feed_id}_raw",
        )

    @property
    def table_pool(self) -> str:
        """The pool serialising loads into this feed's table."""
        return f"vendor_email_{self.feed_id}"

    @property
    def content_format(self) -> MemberFormat:
        """The format rows are read from: a zip's members, or the file."""
        if self.member_format is not None:
            return self.member_format
        if self.file_format == "zip":
            raise ValueError(f"Zip feed {self.feed_id!r} has no members.")
        return cast(MemberFormat, self.file_format)


def header_key(header: object) -> str:
    """A source header, reduced as the Fivetran connectors named columns.

    Edge underscores stay: dbt reads the `_NAME_` columns of XPO."""
    key = _NOT_ALPHANUMERIC.sub("_", str(header).lower())
    return f"_{key}" if key[:1].isdigit() else key


def create_table_sql(feed: Feed) -> str:
    """The feed's CREATE TABLE IF NOT EXISTS, columns then metadata, from
    `sql/create_table_feed.sql`."""
    lines = [
        f"{column.name} {column.sql_type}"
        + (
            # A backslash would escape the closing quote in Snowflake.
            " COMMENT '"
            + utils.escape_sql_literal(column.comment.replace("\\", "\\\\"))
            + "'"
            if column.comment
            else ""
        )
        for column in feed.columns
    ]
    lines += [f"{name} {ddl}" for name, ddl in METADATA_DDL]
    return _CREATE_TABLE_SQL.format_map(
        {
            "table_name": feed.feed_id,
            "column_definitions": ",\n    ".join(lines),
        }
    )


def validate(feeds: tuple[Feed, ...]) -> None:
    """Fails on any feed record that could not route or load.

    Raises:
        ValueError: Naming the feed and every problem found.
    """
    seen: set[str] = set()
    for feed in feeds:
        if feed.feed_id in seen:
            raise ValueError(f"Feed {feed.feed_id!r} is declared twice.")
        seen.add(feed.feed_id)
        problems = [
            *_identity_problems(feed),
            *_content_check_problems(feed),
            *_format_problems(feed),
            *_sender_glob_problems(feed),
            *_column_problems(feed),
        ]
        if problems:
            raise ValueError(f"Feed {feed.feed_id!r}: " + "; ".join(problems))
    _assert_no_shared_claim(feeds)
    _assert_ignored_apart(feeds)


def _identity_problems(feed: Feed) -> list[str]:
    """What is wrong with how a feed is named and routed."""
    problems = []
    if (
        not _IDENTIFIER.fullmatch(feed.feed_id)
        # The data set name it becomes needs two characters.
        or len(feed.feed_id) < 2
        or feed.feed_id == _constants.QUARANTINE_FEED_ID
    ):
        problems.append(
            "feed_id must be a lower-case identifier of 2+ characters, not "
            f"{_constants.QUARANTINE_FEED_ID!r}"
        )
    for alias in feed.aliases:
        if not _ALIAS.fullmatch(alias):
            problems.append(
                f"alias {alias!r} is not a lower-case "
                f"{_constants.ALIAS_PREFIX}<tag>{_constants.ALIAS_DOMAIN}"
            )
    if not feed.senders:
        problems.append("no sender")
    for sender in feed.senders:
        if (
            sender != sender.lower()
            or not _SENDER.fullmatch(sender)
            or sender == _constants.ALIAS_DOMAIN
        ):
            problems.append(
                f"sender {sender!r} must be a lower-case address or "
                f"@domain, and never all of {_constants.ALIAS_DOMAIN}"
            )
    if not feed.aliases:
        problems.extend(
            f"sender-routed feed's sender {sender!r} must be a whole "
            "address, not a domain"
            for sender in feed.senders
            if not _WHOLE_ADDRESS.fullmatch(sender)
        )
    if not feed.attachment_globs or any(
        not glob or glob != glob.lower() for glob in feed.attachment_globs
    ):
        problems.append("attachment_globs must be non-empty and lower-case")
    if any(glob != glob.lower() for glob in feed.ignored_globs):
        problems.append("ignored_globs must be lower-case")
    patterns = feed.attachment_globs + feed.ignored_globs + feed.foreign_globs
    if any("[" in glob for glob in patterns):
        problems.append("patterns must use only * and ?, not a [ set")
    if feed.max_hours_stale is not None and feed.max_hours_stale <= 0:
        problems.append("max_hours_stale must be positive")
    return problems


def _content_check_problems(feed: Feed) -> list[str]:
    """What is wrong with the fields the content check reads."""
    problems = []
    if feed.identity_column and feed.identity_column not in {
        column.name for column in feed.columns
    }:
        problems.append("identity_column must name a declared column")
    if any(glob != glob.lower() for glob in feed.foreign_globs):
        problems.append("foreign_globs must be lower-case")
    return problems


def _format_problems(feed: Feed) -> list[str]:
    """What is wrong with how a feed's files are read."""
    problems = []
    if feed.file_format == "zip":
        if feed.member_format is None or not feed.member_globs:
            problems.append("a zip feed needs member_format and member_globs")
        if any(glob != glob.lower() for glob in feed.member_globs):
            problems.append("member_globs must be lower-case")
    elif feed.member_format is not None or feed.member_globs:
        problems.append("only a zip feed has members")
    if any(
        extra not in ("csv", "xlsx", "xls") or extra == feed.content_format
        for extra in feed.extra_formats
    ):
        problems.append("extra_formats must be other non-zip formats")
    if feed.header_row < 0:
        problems.append("header_row must not be negative")
    if len(feed.delimiter) != 1:
        problems.append("delimiter must be one character")
    for sheet in feed.sheets:
        if sheet != _SHEET_SEPARATORS.sub(" ", sheet.strip().lower()):
            problems.append(
                f"sheet {sheet!r} must be lower-case words separated by "
                "single spaces"
            )
    return problems


def _sender_glob_problems(feed: Feed) -> list[str]:
    """What is wrong with the senders a generic name is limited to."""
    problems = []
    for glob, senders in feed.sender_globs:
        if glob not in feed.attachment_globs or not senders:
            problems.append(
                f"sender_globs {glob!r} must be an attachment glob with "
                "senders"
            )
        problems.extend(
            f"sender_globs sender {sender!r} is not a feed sender"
            for sender in senders
            if sender not in feed.senders
        )
    return problems


def _column_problems(feed: Feed) -> list[str]:
    """What is wrong with a feed's declared columns."""
    problems = []
    if not feed.columns:
        problems.append("no columns")
    elif all(column.optional for column in feed.columns):
        problems.append("every column is optional, so no layout would fail")
    for label, values in (
        ("columns", [column.name for column in feed.columns]),
        ("headers", [column.header for column in feed.columns]),
    ):
        repeated = sorted(
            {value for value in values if values.count(value) > 1}
        )
        if repeated:
            problems.append(f"duplicate {label} {repeated}")
    reserved = {name for name, _ in METADATA_DDL}
    for column in feed.columns:
        if not _IDENTIFIER.fullmatch(column.name) or column.name in reserved:
            problems.append(
                f"column {column.name!r} is not a usable identifier"
            )
        if column.sql_type not in SQL_TYPES:
            problems.append(
                f"column {column.name!r} has type {column.sql_type!r}; "
                f"allowed {sorted(SQL_TYPES)}"
            )
        if column.header != header_key(column.header):
            problems.append(
                f"header {column.header!r} is not reduced by header_key"
            )
    return problems


def _assert_no_shared_claim(feeds: tuple[Feed, ...]) -> None:
    """Fails when two feeds can claim one file, which a run quarantines:
    a shared alias or none, and senders and patterns that meet."""
    for index, feed in enumerate(feeds):
        for other in feeds[index + 1 :]:
            shared_route = set(feed.aliases) & set(other.aliases) or not (
                feed.aliases or other.aliases
            )
            if not shared_route or not _senders_meet(feed, other):
                continue
            glob, other_glob = _meeting_globs(
                feed.attachment_globs, other.attachment_globs
            )
            if glob:
                raise ValueError(
                    f"Feeds {feed.feed_id!r} and {other.feed_id!r} can both "
                    f"claim one file: {glob!r} and {other_glob!r}."
                )


def _assert_ignored_apart(feeds: tuple[Feed, ...]) -> None:
    """Fails when an ignored pattern and an attachment pattern can match
    one name, so that a report is never ignored as a non-data file."""
    for feed in feeds:
        for other in feeds:
            ignored, glob = _meeting_globs(
                feed.ignored_globs, other.attachment_globs
            )
            if ignored:
                raise ValueError(
                    f"Feed {feed.feed_id!r}: ignored_globs {ignored!r} "
                    f"overlaps {other.feed_id!r}'s attachment pattern "
                    f"{glob!r}."
                )


def _senders_meet(feed: Feed, other: Feed) -> bool:
    """Whether one address can match a sender of each feed."""
    return any(
        sender == allowed
        or (allowed.startswith("@") and sender.endswith(allowed))
        for pair in itertools.product(feed.senders, other.senders)
        for sender, allowed in (pair, pair[::-1])
    )


def _meeting_globs(
    globs: tuple[str, ...], others: tuple[str, ...]
) -> tuple[str, str]:
    """The first pair of patterns that one name can match, else blanks."""
    return next(
        (
            (glob, other)
            for glob, other in itertools.product(globs, others)
            if globs_meet(glob, other)
        ),
        ("", ""),
    )


@functools.cache
def globs_meet(glob: str, other: str) -> bool:
    """Whether one name can match both patterns.

    Only `*` and `?` are wildcards: `validate` refuses a `[` set."""
    if not glob or not other:
        return set(glob + other) <= {"*"}
    if "*" in (glob[0], other[0]):
        star, rest = (glob, other) if glob[0] == "*" else (other, glob)
        return globs_meet(star[1:], rest) or globs_meet(star, rest[1:])
    return (glob[0] == other[0] or "?" in (glob[0], other[0])) and (
        globs_meet(glob[1:], other[1:])
    )
