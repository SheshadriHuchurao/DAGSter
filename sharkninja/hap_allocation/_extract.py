"""One HAP extract in S3, and its rows parsed into typed columns."""

import dataclasses
import datetime
import io
import warnings

import pandas as pd

from sharkninja.common import utils
from sharkninja.hap_allocation import _constants

# HAP ends every line with a comma. Pandas reads it as a last column with no
# header. The parser drops that column when it holds nothing.
_NO_HEADER_PREFIX = "Unnamed: "


def parse(csv_bytes: bytes, extract: "Extract") -> pd.DataFrame:
    """The extract's rows, typed and with upper-case column names to match
    the staging table the load script reads.
    """
    # With index_col=False, pandas drops an extra field and only warns.
    # Without it, pandas shifts the key. Both cases must fail the file.
    with warnings.catch_warnings():
        warnings.simplefilter("error", pd.errors.ParserWarning)
        try:
            raw_df = pd.read_csv(
                io.BytesIO(csv_bytes),
                dtype=str,
                keep_default_na=False,
                encoding="utf-8-sig",
                index_col=False,
            )
        except pd.errors.ParserWarning as warning:
            raise RuntimeError(
                f"{extract.file_name} has a row with extra fields: {warning}"
            ) from warning
    last = raw_df.columns[-1]
    if last.startswith(_NO_HEADER_PREFIX) and (raw_df[last] == "").all():
        raw_df = raw_df.drop(columns=[last])
    raw_df.columns = pd.Index([_column_name(c) for c in raw_df.columns])
    _check_columns(raw_df, extract)

    raw_df = raw_df.apply(lambda column: column.str.strip())
    raw_df = raw_df[(raw_df != "").any(axis=1)]

    blank_keys = int(
        (raw_df[list(_constants.KEY_COLUMNS)] == "").any(axis=1).sum()
    )
    if blank_keys:
        raise RuntimeError(
            f"{extract.file_name} has {blank_keys} rows with a blank key"
        )

    extract_df = raw_df[list(_constants.KEY_COLUMNS)].copy()
    extract_df["start_date"] = _parse_start_dates(
        raw_df["start_date"], extract
    )
    extract_df[_constants.QUANTITY_COLUMN] = _parse_quantities(
        raw_df[_constants.QUANTITY_COLUMN], extract
    )
    extract_df[_constants.LAST_UPDATED_COLUMN] = _parse_last_updated(
        raw_df[_constants.LAST_UPDATED_COLUMN], extract
    )
    extract_df[_constants.SOURCE_FILE_COLUMN] = extract.file_name
    extract_df[_constants.SOURCE_FILE_AT_COLUMN] = extract.extracted_at

    extract_df.columns = pd.Index([c.upper() for c in extract_df.columns])
    return extract_df.reset_index(drop=True)


@dataclasses.dataclass(frozen=True)
class Extract:
    """One HAP extract in S3."""

    key: str
    etag: str
    extracted_at: datetime.datetime
    last_modified: datetime.datetime

    @property
    def name_is_plausible(self) -> bool:
        """Whether the name's time is not far after the S3 upload time.

        A late upload is normal after a sync outage. Only a late name is wrong.
        """
        uploaded_at = self.last_modified.astimezone(datetime.UTC)
        return (
            self.extracted_at - uploaded_at.replace(tzinfo=None)
            <= _constants.MAX_NAME_CLOCK_SKEW
        )

    @property
    def file_name(self) -> str:
        """The file name, without the S3 prefix."""
        return self.key.rsplit("/", maxsplit=1)[-1]


def _column_name(header: str) -> str:
    """The load's name for a header, matched ignoring case, spaces and
    underscores, so "allocation type" and "lastUpdatedAt" both match.
    """
    name = utils.replace_non_alpha_numeric(header, upper=False).lower()
    by_letters = {k.replace("_", ""): k for k in _constants.REQUIRED_COLUMNS}
    return by_letters.get(name.replace("_", ""), name)


def _check_columns(raw_df: pd.DataFrame, extract: "Extract") -> None:
    """Fails on a missing, repeated or unknown column.

    An unknown column can be a new key column. Pandas renames a repeated one.
    """
    if raw_df.columns.duplicated().any():
        raise RuntimeError(
            f"{extract.file_name} repeats columns "
            f"{raw_df.columns[raw_df.columns.duplicated()].unique().tolist()}"
        )
    missing = [c for c in _constants.REQUIRED_COLUMNS if c not in raw_df]
    if missing:
        raise RuntimeError(
            f"{extract.file_name} is missing columns {missing}; "
            f"found {raw_df.columns.tolist()}"
        )
    unknown = [
        c for c in raw_df.columns if c not in _constants.REQUIRED_COLUMNS
    ]
    if unknown:
        raise RuntimeError(
            f"{extract.file_name} has unknown columns {unknown}"
        )


def _parse_start_dates(values: pd.Series, extract: "Extract") -> pd.Series:
    """Start dates in any of HAP's accepted formats, as ``datetime.date``.

    The parser reads each distinct value once, as an extract repeats few dates.
    """
    dates = {value: _parse_date(value) for value in values.unique()}
    parsed = values.map(dates)
    _raise_on_unparsed(values, parsed, "start_date", extract)
    return parsed


def _parse_date(value: str) -> datetime.date | None:
    """The date in the first format that reads it, or None."""
    for date_format in _constants.START_DATE_FORMATS:
        try:
            return datetime.datetime.strptime(value, date_format).date()
        except ValueError:
            continue
    return None


def _parse_quantities(values: pd.Series, extract: "Extract") -> pd.Series:
    """Quantities as the text HAP sent, once checked to be plain decimals.

    Snowflake casts the text exactly. A pandas float would round it.
    """
    parsed = values.where(values.str.match(_constants.QUANTITY_PATTERN))
    _raise_on_unparsed(values, parsed, _constants.QUANTITY_COLUMN, extract)
    return values


def _parse_last_updated(values: pd.Series, extract: "Extract") -> pd.Series:
    """UTC update times. A blank fails the file: downstream orders keys by it.

    HAP writes UTC without an offset. The parser converts a value with one.
    """
    parsed = pd.to_datetime(
        values, utc=True, format="ISO8601", errors="coerce"
    )
    _raise_on_unparsed(values, parsed, _constants.LAST_UPDATED_COLUMN, extract)
    return parsed


def _raise_on_unparsed(
    values: pd.Series, parsed: pd.Series, column: str, extract: "Extract"
) -> None:
    """Fails the load if any value did not parse, naming a few of them."""
    bad = values[parsed.isna()]
    if not bad.empty:
        raise RuntimeError(
            f"{extract.file_name} has {len(bad)} unreadable {column} values, "
            f"e.g. {bad.unique()[:5].tolist()}"
        )
