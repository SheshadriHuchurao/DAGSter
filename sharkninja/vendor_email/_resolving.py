"""The feed that a held file's content fits. It must fit one feed of the
catalog alone, or one table alone must hold its identity values."""

import logging
import pathlib
from collections.abc import Callable, Mapping, Sequence
from typing import Any, NamedTuple

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.vendor_email import (
    _constants,
    _feeds,
    _manifest,
    _matching,
    _parsing,
    _snowflake,
)

# The identity values each named feed's table holds, by feed id.
Histories = Callable[[Sequence[_feeds.Feed]], Mapping[str, frozenset[str]]]


class Resolution(NamedTuple):
    """The feed a file belongs to, or None, and why."""

    feed: _feeds.Feed | None
    reason: str


class _Fit(NamedTuple):
    """A feed whose columns the file fits, and the parsed files."""

    feed: _feeds.Feed
    parsed: list[_parsing.Parsed]


def resolve(
    path: pathlib.Path,
    file_name: str,
    candidates: Sequence[_feeds.Feed],
    feeds: Sequence[_feeds.Feed],
    histories: Histories,
) -> Resolution:
    """The one candidate that the file's columns, then values, identify.
    A candidate never takes a name that it calls another site's."""
    candidates = [
        feed
        for feed in candidates
        if not _matching.named_foreign(feed, file_name)
    ]
    scratch = path.parent / "members"
    logger = dagster.get_dagster_logger()
    fits = [
        fit
        for feed in feeds
        if (fit := _fit(path, file_name, feed, scratch, logger)) is not None
    ]
    names = ", ".join(fit.feed.feed_id for fit in fits) or "no feed"
    if len(fits) == 1:
        return _candidate(fits[0].feed, candidates, f"its columns fit {names}")
    if not fits:
        return Resolution(None, "its columns fit no feed")
    columns = {fit.feed.identity_column for fit in fits}
    if len(columns) != 1 or "" in columns:
        return Resolution(
            None, f"its columns fit {names}, which share no identity column"
        )
    known = histories([fit.feed for fit in fits])
    matches = [
        fit.feed
        for fit in fits
        if _values_fit(fit, known, [o.feed for o in fits if o is not fit])
    ]
    column = columns.pop()
    if len(matches) != 1:
        return Resolution(
            None,
            f"its columns fit {names}; its {column} values fit "
            f"{len(matches)} of them",
        )
    return _candidate(
        matches[0],
        candidates,
        f"its columns fit {names}; its {column} values fit only "
        f"{matches[0].feed_id}",
    )


def identity_values(
    snowflake: dagster_snowflake.SnowflakeResource,
    s3_resource: s3.S3Resource,
    logger: logging.Logger,
) -> Histories:
    """Reads feed tables' identity values over the lookback. It connects
    only when called: a file that one feed's columns settle needs none."""

    def read(feeds: Sequence[_feeds.Feed]) -> Mapping[str, frozenset[str]]:
        with snowflake.get_connection() as connection:
            client = _snowflake.Client(
                logger, s3_resource, _manifest.DATA_SET, connection
            )
            client.create_and_set_schema()
            return {
                feed.feed_id: frozenset(
                    str(_manifest.row_values(row)[0]).strip()
                    for row in client.execute_domain_script(
                        "select_identity_values",
                        {
                            "table": feed.feed_id,
                            "column": feed.identity_column,
                            "lookback_days": str(
                                _constants.IDENTITY_LOOKBACK_DAYS
                            ),
                        },
                    )
                )
                for feed in feeds
            }

    return read


def _candidate(
    feed: _feeds.Feed, candidates: Sequence[_feeds.Feed], why: str
) -> Resolution:
    """The resolution to `feed` when the mail could reach it. A file that
    fits only a feed on another route stays held: it was mailed wrong."""
    if feed.feed_id in {candidate.feed_id for candidate in candidates}:
        return Resolution(feed, why)
    return Resolution(None, f"{why}, which this mail cannot reach")


def _fit(
    path: pathlib.Path,
    file_name: str,
    feed: _feeds.Feed,
    scratch: pathlib.Path,
    logger: logging.Logger,
) -> _Fit | None:
    """The parsed file when it parses, has only declared headers, and has a
    row. A file of headers alone, such as a closed site's report, never
    fits."""
    try:
        parsed = _parsing.parse_delivery(
            path, file_name, feed, scratch / feed.feed_id, logger
        )
    except dagster.Failure as error:
        logger.debug(
            "%r does not fit %s: %s",
            file_name,
            feed.feed_id,
            error.description or error,
        )
        return None
    if any(one.undeclared for one in parsed):
        return None
    if not any(len(one.frame) for one in parsed):
        return None
    logger.info("%r fits %s", file_name, feed.feed_id)
    return _Fit(feed, parsed)


def _values_fit(
    fit: _Fit,
    known: Mapping[str, frozenset[str]],
    others: Sequence[_feeds.Feed],
) -> bool:
    """Whether every identity value of the file is in this feed's table
    and in no other fitting feed's."""
    values = {
        text
        for one in fit.parsed
        for value in one.frame[fit.feed.identity_column]
        if (text := _text(value))
    }
    theirs = frozenset().union(*(known[other.feed_id] for other in others))
    return (
        bool(values)
        and values <= known[fit.feed.feed_id]
        and not (values & theirs)
    )


def _text(value: Any) -> str:
    """A cell as stripped text, or empty for a blank or missing one."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return ""
    return str(value).strip()
