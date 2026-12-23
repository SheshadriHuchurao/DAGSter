"""Turning one carrier workbook into rows ready for Snowflake.

Every function here is pure: it takes a path or a frame and returns
data, so each parsing rule can be tested without Dagster, Graph or
Snowflake. The rules themselves come from reading every invoice the
mailbox holds, and each one exists because a real workbook breaks the
obvious implementation.
"""

import datetime
import logging
import pathlib
import re
from collections.abc import Sequence
from typing import Final, Optional

import pandas as pd

from sharkninja.seko import _constants

# A sheet name is matched loosely: one Canadian workbook spells both its
# sheets with an underscore where every other uses a space.
_SHEET_SEPARATORS: Final = re.compile(r"[_\s]+")

# Marks a header that carried nothing, so its column is dropped after
# the frame has been renamed by position.
_BLANK: Final = ""


def normalise_column(name: str) -> str:
    """A source header as a Snowflake identifier.

    `Client._normalize_column_name` matches a CSV header to a table
    column on `strip().lower()` alone, so the header written here has to
    be the column name exactly. `utils.to_snake_case` cannot be used: it
    handles spacing and camel case but leaves punctuation, turning
    `C-City` into `c-_city` and `Tax %` into `tax_%`, neither of which
    is a legal identifier.

    Args:
        name: The header as the carrier wrote it.

    Returns:
        The header reduced to lower-case words joined by underscores,
        with `#` and `%` spelled out so they survive as meaning rather
        than being dropped as punctuation, and never beginning with a
        digit.
    """
    spelled = (
        name.strip().lower().replace("#", "number").replace("%", "percent")
    )
    identifier = re.sub(r"[^a-z0-9]+", "_", spelled).strip("_")
    # Snowflake will not accept an unquoted identifier that starts with
    # a digit, and a carrier naming a charge `2 Man Delivery` is not far
    # fetched. Prefixed rather than dropped, so the name still reads as
    # what the carrier wrote.
    if identifier[:1].isdigit():
        identifier = f"_{identifier}"
    return identifier


def resolve_sheet(
    available: list[str], accepted: tuple[str, ...], role: str
) -> str:
    """The workbook's name for one of the sheets we need.

    Args:
        available: Sheet names the workbook actually has.
        accepted: Names we accept, already normalised.
        role: What the sheet is for, used in the error message.

    Returns:
        The matching name, as the workbook spells it.

    Raises:
        ValueError: No sheet matched. A renamed sheet means the layout
            changed, and loading part of an invoice would be worse than
            stopping.
    """
    for name in available:
        if _normalise_sheet(name) in accepted:
            return name
    raise ValueError(
        f"No {role} sheet found. Accepted {list(accepted)}, workbook "
        f"has {available}."
    )


def read_sheet(
    path: pathlib.Path, engine: str, sheet: str, header: Optional[int] = 0
) -> pd.DataFrame:
    """One sheet, read as text throughout.

    Nothing is type-inferred. A column of whole numbers with one blank
    cell would otherwise arrive as floats and write `12.0` where the
    workbook says `12`, and a postcode would lose its leading zero.
    Typing is left to the destination table.
    """
    return pd.read_excel(
        path,
        sheet_name=sheet,
        engine=engine,
        dtype=str,
        keep_default_na=False,
        na_filter=False,
        header=header,
    )


def prepare_headers(
    frame: pd.DataFrame,
    max_unlabelled: int,
    logger: logging.Logger,
    aliases: Sequence[tuple[str, str]] = (),
) -> pd.DataFrame:
    """The frame with its headers normalised and blank ones named.

    A header listed in `aliases` is renamed to the column it maps to,
    which is how a carrier's new spelling of a charge it already bills
    lands in that charge's column instead of being dropped.

    A column whose header cell is empty is a charge when it holds any
    value: NAFF bills that way, and thirteen such columns across the
    Canadian invoices carry real money. Dropping them as unnamed would
    leave the invoice total correct while its breakdown silently failed
    to add up. One that is empty throughout carries nothing and is
    dropped.

    Raises:
        ValueError: Two headers normalise to one name, which would make
            the loader map the first and discard the second without
            reporting it.
    """
    alias_map = dict(aliases)
    renamed: list[str] = []
    unlabelled = 0
    blank_headers = 0
    for position, header in enumerate(frame.columns):
        text = str(header)
        normalised = (
            _BLANK
            if text.startswith(_constants.UNNAMED_COLUMN_PREFIX)
            else normalise_column(text)
        )
        if normalised:
            target = alias_map.get(normalised, normalised)
            if target != normalised:
                logger.info(
                    "Header %r is the carrier's spelling of %r; loading it "
                    "there.",
                    text,
                    target,
                )
            renamed.append(target)
            continue
        # Either the header cell was empty, or it held only punctuation
        # and normalised away. Both are a column with no usable name, and
        # both have to be captured when they hold money rather than
        # dropped as decoration.
        blank_headers += 1
        if not _column_has_value(frame.iloc[:, position]):
            renamed.append(_BLANK)
            continue
        unlabelled += 1
        # Numbered by position among the unnamed columns, not by how many
        # of them happen to be populated. Counting only populated ones
        # means an invoice that leaves the first spacer empty loads its
        # second unnamed charge into the first column's slot, mixing two
        # charge types in one Snowflake column.
        name = _constants.UNLABELLED_CHARGE_TEMPLATE.format(
            number=blank_headers
        )
        logger.warning(
            "Column %d has no header but holds values; loading it as %r. "
            "Ask the carrier to name it.",
            position,
            name,
        )
        renamed.append(name)
    if unlabelled > max_unlabelled:
        logger.warning(
            "Found %d unlabelled charge column(s) but the table reserves "
            "%d; the surplus will not load until a column is added.",
            unlabelled,
            max_unlabelled,
        )
    _assert_unique(renamed, frame.columns)
    frame = frame.copy()
    frame.columns = pd.Index(renamed)
    return frame.loc[:, [name != _BLANK for name in renamed]]


def drop_non_shipment_rows(
    frame: pd.DataFrame, key_column: str, logger: logging.Logger
) -> pd.DataFrame:
    """Only the rows describing a shipment.

    Rows are kept on the presence of the tracking number, never on the
    presence of a charge. One Canadian invoice ends its detail sheet
    with a totals line whose only populated cell is the invoice total:
    keeping it would add a shipment that does not exist and double the
    invoice.
    """
    if key_column not in frame.columns:
        raise ValueError(
            f"Detail sheet has no {key_column!r} column; found "
            f"{list(frame.columns)}."
        )
    kept = frame[frame[key_column].map(_has_text)]
    dropped = len(frame) - len(kept)
    if dropped:
        logger.info(
            "Dropped %d non-shipment row(s) with no %s", dropped, key_column
        )
    return kept


def nullify_placeholders(frame: pd.DataFrame) -> pd.DataFrame:
    """The frame with every absent value made a real `None`.

    Two things are turned into NULL here. A blank cell, because the
    sheets are read with `na_filter=False` and so arrive as empty
    strings. And the carriers' stand-ins for blank: two Canadian rows
    carry a literal `-` where the tax should be, on zero-rated
    shipments, which reaches a NUMBER column and fails the whole COPY
    rather than the one cell.

    `None` rather than an empty string is what makes the difference:
    `utils.write_data_frame_to_csv` leaves a missing value as a bare
    empty field, which Snowflake reads as NULL, but quotes a present
    one, and a quoted empty field loads as the empty string instead.
    """
    return frame.map(
        lambda value: (
            None
            if str(value).strip().lower()
            in _constants.NULL_PLACEHOLDERS | {_BLANK}
            else value
        )
    )


def summary_text(frame: pd.DataFrame) -> list[str]:
    """Every non-empty cell of a summary sheet, in reading order.

    A summary sheet is a free-form block rather than a table, so values
    are found by their label's position in this sequence.
    """
    return [
        str(value).replace(" ", " ").strip()
        for _, row in frame.iterrows()
        for value in row
        if _has_text(value)
    ]


def value_after_label(cells: list[str], label: str) -> Optional[str]:
    """The cell following a label, wherever the label appears."""
    for position, cell in enumerate(cells[:-1]):
        if cell.lower().rstrip(":") == label:
            return cells[position + 1]
    return None


def account_number(cells: list[str]) -> Optional[str]:
    """The account the invoice bills, from its summary sheet."""
    for cell in cells:
        match = re.search(
            rf"{_constants.ACCOUNT_LABEL}\s*([A-Z0-9]+)", cell, re.IGNORECASE
        )
        if match:
            return match.group(1)
    return None


def to_number(value: object) -> Optional[float]:
    """A cell as a number, or None when it does not hold one.

    Parentheses mean a negative amount, as they do on any invoice: a
    carrier writing `(120.00)` is crediting the shipment, not writing
    something unreadable. Read as None it would have been dropped and
    the row would then have summed a hundred and twenty dollars too
    high, which the reconciliation check would report without saying
    why.
    """
    text = str(value).strip().replace(",", "").replace("$", "")
    if not text or text.lower() in _constants.NULL_PLACEHOLDERS:
        return None
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1].strip()
    try:
        amount = float(text)
    except ValueError:
        return None
    return -amount if negative else amount


# Every spelling of a date seen across both carriers. ISO first,
# because that is what almost every cell holds; the rest are what NAFF
# writes when a human has typed the cell by hand. Day-first is the only
# numeric fallback: admitting month-first as well would make `03-04-2026`
# ambiguous, and the one file that deviates writes `19-02-2026`, which
# can only be day-first.
_DATE_FORMATS: Final = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
    "%d-%b-%y",
    "%d-%b-%Y",
    "%d-%m-%Y",
    "%B-%d-%Y",
    "%b-%d-%Y",
)


def to_date(value: object) -> Optional[str]:
    """A carrier's date cell as an ISO date, or None if it is not one.

    Returning None rather than guessing matters: one Canadian invoice
    bills a delivery on `06-31-2026`, a day that does not exist, and a
    lenient reader would turn that into a real date and hide it.
    """
    text = str(value).strip()
    if not text or text.lower() in _constants.NULL_PLACEHOLDERS:
        return None
    for pattern in _DATE_FORMATS:
        try:
            return datetime.datetime.strptime(text, pattern).date().isoformat()
        except ValueError:
            continue
    return None


def charge_columns(
    frame: pd.DataFrame, non_charge: frozenset[str]
) -> list[str]:
    """Every column of the frame that holds a charge.

    Defined by exclusion so that a charge type the carrier has never
    billed before is summed by the reconciliation check the first time
    it appears, rather than being missed until someone updates a list.
    """
    return [name for name in frame.columns if name not in non_charge]


def _normalise_sheet(name: str) -> str:
    """A sheet name reduced for comparison."""
    return _SHEET_SEPARATORS.sub(" ", str(name).strip().lower())


def _has_text(value: object) -> bool:
    """Whether a cell holds anything but whitespace."""
    return bool(str(value).strip())


def _column_has_value(column: pd.Series) -> bool:
    """Whether any cell in a column holds anything."""
    return bool(column.map(_has_text).any())


def _assert_unique(normalised: list[str], original: pd.Index) -> None:
    """Fails when two source headers reduce to the same name."""
    seen: dict[str, str] = {}
    for name, source in zip(normalised, original):
        if name == _BLANK:
            continue
        if name in seen:
            raise ValueError(
                f"Headers {seen[name]!r} and {source!r} both normalise to "
                f"{name!r}; one column's values would be dropped silently."
            )
        seen[name] = str(source)
