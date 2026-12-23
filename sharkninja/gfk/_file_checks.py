"""This module checks GfK report files and puts them in a canonical schema.

Small layout changes that do not change the data pass. All others fail.
"""

import dataclasses
import io
from collections.abc import Iterable, Mapping, Sequence
from typing import Final

import pandas as pd

import dagster

# StarTrack does not declare a charset. The files seen so far are cp1252
# (e.g. "ERIKSSØN"), which is not valid UTF-8.
_SOURCE_ENCODINGS: Final = ("utf-8-sig", "cp1252")


@dataclasses.dataclass(frozen=True)
class PeriodRule:
    """Contains the column and the format of the period in a file."""

    column: str
    pattern: str
    # A valid value, for error messages.
    example: str


@dataclasses.dataclass(frozen=True)
class FileRules:
    """Contains the expected schema and value rules for one type of file."""

    # "monthly" or "weekly", for error messages.
    cadence: str
    # "BRAND" or "ITEM".
    data_key: str
    rename_map: Mapping[str, str]
    canonical_columns: Sequence[str]
    required_columns: Sequence[str]
    period: PeriodRule
    # The first of these columns marks the end of the descriptive columns.
    # Blank-header repair does not move values past it.
    numeric_columns: Sequence[str]


def read_report(content: bytes) -> pd.DataFrame:
    """Returns a tab-delimited GfK report file as a DataFrame of text cells."""
    # Blank-header repair needs text cells to tell blanks from shifted values.
    return pd.read_csv(
        io.StringIO(_decode_report(content)),
        sep="\t",
        quotechar='"',
        engine="python",
        dtype=str,
        keep_default_na=False,
    )


def check_and_normalize(
    logger: dagster.DagsterLogManager,
    df: pd.DataFrame,
    rules: FileRules,
    report_label: str,
) -> pd.DataFrame:
    """Returns the data with canonical column names, in canonical order.

    Raises ValueError for a schema or a value that is not valid.
    """
    normalized_rename_map = {
        _normalize_header(source): target
        for source, target in rules.rename_map.items()
    }
    renamed_df = df.rename(
        columns=lambda header: normalized_rename_map.get(
            _normalize_header(header), header
        )
    )
    renamed_df = _drop_trailing_empty_columns(renamed_df)
    try:
        renamed_df = _repair_blank_header_block(logger, renamed_df, rules)
    except ValueError as error:
        raise ValueError(f"{report_label}: {error}") from error

    schema_errors = _find_schema_errors(renamed_df.columns, rules)
    if schema_errors:
        raise ValueError(
            f"{report_label} does not match the expected schema. "
            f"{'. '.join(schema_errors)}"
        )

    # The monthly COPY INTO is positional, so the column order must be exact.
    normalized_df = renamed_df.loc[:, list(rules.canonical_columns)]

    value_errors = _find_value_errors(normalized_df, rules)
    if value_errors:
        raise ValueError(
            f"{report_label} has values that are not valid. "
            f"{'. '.join(value_errors)}"
        )
    return normalized_df


def _drop_trailing_empty_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Returns the data without empty blank-header columns at the row end.

    A GfK export can end each line with an extra tab.
    """
    keep_count = len(df.columns)
    while (
        keep_count > 0
        and _is_no_header(df.columns[keep_count - 1])
        and _is_blank(df.iloc[:, keep_count - 1]).all()
    ):
        keep_count -= 1
    return df.iloc[:, :keep_count]


def _repair_blank_header_block(
    logger: dagster.DagsterLogManager,
    df: pd.DataFrame,
    rules: FileRules,
) -> pd.DataFrame:
    """Returns the data with blank-header values moved to their columns.

    GfK can shift rows to the right. Each row must have one value for each
    target.
    """
    block = _find_blank_header_block(df.columns, rules)
    if block is None:
        return df
    start, end, targets = block

    block_values = df.iloc[:, start:end].to_numpy(dtype=object)
    named_offsets = {
        offset: column
        for offset, column in enumerate(df.columns[start:end])
        if not _is_no_header(column)
    }
    row_values = [
        [value for value in row if not _is_blank_value(value)]
        for row in block_values
    ]
    bad_rows = [
        index
        for index, row in enumerate(block_values)
        if not _row_fits_targets(row, targets, named_offsets)
    ]
    if bad_rows:
        raise ValueError(
            f"Cannot repair the columns with no header in positions "
            f"{start} to {end - 1}: {len(bad_rows)} of {len(row_values)} rows "
            f"do not have exactly {len(targets)} adjacent values for "
            f"{targets} that agree with the named headers. "
            f"First such row: {df.iloc[bad_rows[0]].tolist()}"
        )

    other_positions = [
        position
        for position in range(len(df.columns))
        if not start <= position < end
    ]
    repaired = df.iloc[:, other_positions].copy()
    repaired[targets] = pd.DataFrame(
        row_values, columns=targets, index=df.index
    )

    shifted_rows = sum(
        1
        for row in block_values
        if not _is_blank_value(row[-1]) and _is_blank_value(row[0])
    )
    logger.info(
        f"Repaired columns with no header: moved values in positions {start} "
        f"to {end - 1} to {targets}. {shifted_rows} of {len(row_values)} rows "
        "were shifted to the right."
    )
    return repaired


def _find_schema_errors(columns: pd.Index, rules: FileRules) -> list[str]:
    """Returns one message for each way the columns differ from the schema."""
    canonical_columns = rules.canonical_columns
    missing_columns = [
        column for column in canonical_columns if column not in columns
    ]
    extra_columns = [
        column for column in columns if column not in canonical_columns
    ]
    no_header_columns = [
        column for column in extra_columns if _is_no_header(column)
    ]
    unexpected_columns = [
        column for column in extra_columns if column not in no_header_columns
    ]
    # Two source headers can map to one canonical name (e.g. BRAND and brand).
    duplicate_columns = list(dict.fromkeys(columns[columns.duplicated()]))

    cadence = rules.cadence
    data_key = rules.data_key
    schema_errors = []
    if missing_columns:
        schema_errors.append(
            f"Missing {cadence} columns for {data_key}: {missing_columns}"
        )
    if no_header_columns:
        schema_errors.append(
            f"Columns with no header for {data_key}: {no_header_columns} "
            "('Unnamed: N' is a blank header at 0-based column position N)"
        )
    if unexpected_columns:
        schema_errors.append(
            f"Unexpected {cadence} columns for {data_key}: "
            f"{unexpected_columns}"
        )
    if duplicate_columns:
        schema_errors.append(
            f"Duplicate {cadence} columns for {data_key} after renaming: "
            f"{duplicate_columns}"
        )
    return schema_errors


def _find_value_errors(df: pd.DataFrame, rules: FileRules) -> list[str]:
    """Returns one message for each column that has values that are not valid."""
    row_count = len(df)
    value_errors = []
    for column in rules.required_columns:
        blank_count = int(_is_blank(df[column]).sum())
        if blank_count:
            value_errors.append(
                f"{blank_count} of {row_count} rows have no value for {column}"
            )

    period = rules.period
    period_values = df[period.column]
    periods = period_values.astype(str).str.strip()
    bad_periods = ~_is_blank(period_values) & ~periods.str.match(
        period.pattern, case=False
    )
    if bad_periods.any():
        value_errors.append(
            f"{int(bad_periods.sum())} of {row_count} rows have a "
            f"{period.column} that is not like '{period.example}' "
            f"(e.g. {periods[bad_periods].iloc[0]!r})"
        )

    for column in rules.numeric_columns:
        has_value = ~_is_blank(df[column])
        numbers = pd.to_numeric(df[column].where(has_value), errors="coerce")
        bad_numbers = has_value & (
            numbers.isna() | numbers.isin([float("inf"), float("-inf")])
        )
        if bad_numbers.any():
            value_errors.append(
                f"{int(bad_numbers.sum())} of {row_count} rows have a {column} "
                f"that is not a number "
                f"(e.g. {df[column][bad_numbers].iloc[0]!r})"
            )
    return value_errors


def _find_blank_header_block(
    columns: pd.Index, rules: FileRules
) -> tuple[int, int, list[str]] | None:
    """Returns the start, end and targets of a repairable block, or None.

    The block ends before the first numeric column.
    """
    canonical_columns = rules.canonical_columns
    blank_positions = [
        position
        for position, column in enumerate(columns)
        if _is_no_header(column)
    ]
    missing_columns = [
        column for column in canonical_columns if column not in columns
    ]
    numeric_positions = [
        position
        for position, column in enumerate(columns)
        if column in rules.numeric_columns
    ]
    if not blank_positions or not missing_columns or not numeric_positions:
        return None

    start = blank_positions[0]
    end = min(numeric_positions)
    block_columns = list(columns[start:end])
    named_block_columns = [
        column for column in block_columns if not _is_no_header(column)
    ]
    if (
        blank_positions[-1] >= end
        or len(set(columns)) != len(columns)
        or any(
            column not in canonical_columns for column in named_block_columns
        )
    ):
        return None

    targets = [
        column
        for column in canonical_columns
        if column in missing_columns or column in named_block_columns
    ]
    # The targets must be the canonical columns between the block neighbours.
    # Thus a value cannot fill a missing column from another part of the row.
    before = columns[start - 1] if start else None
    if before not in canonical_columns or targets != list(
        canonical_columns[
            canonical_columns.index(before)
            + 1 : canonical_columns.index(columns[end])
        ]
    ):
        return None
    # The repair puts values in target order. Thus named headers in another
    # order, or a missing metric header, could put a value in a wrong column.
    if (
        len(targets) > len(block_columns)
        or any(column in rules.numeric_columns for column in targets)
        or named_block_columns
        != [column for column in targets if column in named_block_columns]
    ):
        return None
    return start, end, targets


def _row_fits_targets(
    row: Iterable[object],
    targets: Sequence[str],
    named_offsets: Mapping[int, str],
) -> bool:
    """Returns True if the row values can go to the targets in their order."""
    filled = [
        offset
        for offset, value in enumerate(row)
        if not _is_blank_value(value)
    ]
    if len(filled) != len(targets):
        return False
    # A shift moves the values as one group. A gap means another layout.
    if filled and filled[-1] - filled[0] != len(filled) - 1:
        return False
    return all(
        targets[filled.index(offset)] == column
        for offset, column in named_offsets.items()
        if offset in filled
    )


def _decode_report(content: bytes) -> str:
    """Returns the report text, decoded with the first encoding that fits."""
    for encoding in _SOURCE_ENCODINGS:
        try:
            return content.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise ValueError(
        "The report file is not in one of the expected encodings: "
        f"{list(_SOURCE_ENCODINGS)}"
    )


def _normalize_header(header: object) -> str:
    """Returns the header in upper case, with single spaces and no end dot."""
    return " ".join(str(header).split()).rstrip(".").rstrip().upper()


def _is_no_header(column: object) -> bool:
    """Returns True if pandas named the column because its header is blank."""
    # Pandas names a blank header "Unnamed: N", where N is the 0-based
    # column position.
    return str(column).startswith("Unnamed: ")


def _is_blank(values: pd.Series) -> pd.Series:
    """Returns True for each value that is NULL or only white space."""
    return values.isna() | (values.astype(str).str.strip() == "")


def _is_blank_value(value: object) -> bool:
    """Returns True if the value is NULL or only white space."""
    return bool(pd.isna(value)) or str(value).strip() == ""
