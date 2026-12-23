"""Unit tests for the incremental TikTok Shop orders and returns pipelines.

Both transactional datasets resume from the newest ``update_time`` their own
table holds rather than walking the whole history, so these cover the window
that resume derives, the filter body the window becomes, the frozen upper
bound the resume actually depends on, and the loads that can no longer be
rebuilds.

The resolver cases run against both datasets from one parametrisation,
because the two share ``_resolve_update_time_lookback`` -- a case that held
for orders but not returns would mean the generalisation had a seam in it.
"""

from __future__ import annotations

import datetime
import pathlib
from typing import Any, Callable, Optional, cast
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import (
    _transactional_assets,
    _transactional_download,
)
from sharkninja.tiktok_shop.assets import main as assets
from sharkninja.tiktok_shop.assets import (
    utils,
)

_SO = "sharkninja.tiktok_shop.assets._snowflake_ops"
_TA = "sharkninja.tiktok_shop.assets._transactional_assets"
_UT = "sharkninja.tiktok_shop.assets.utils"
_SHOP = "us_ninja_kitchen"

# ``(dataset, download function, VARIANT column)`` for each dataset that sizes
# its window from a stored ``update_time``. Every resolver test runs over both.
_WINDOWED = [
    ("orders", "download_orders", "order_data"),
    ("returns", "download_returns", "return_data"),
]
_DATASETS = [case[0] for case in _WINDOWED]


def _creds() -> utils.ApiCredentials:
    return utils.ApiCredentials("tok", "key", "secret", "cipher")


def _watermark_days_ago(days: float) -> int:
    """An ``update_time`` epoch second that far behind now."""

    now = datetime.datetime.now(datetime.timezone.utc)
    return int((now - datetime.timedelta(days=days)).timestamp())


def _connection(watermark: Optional[int], *, table_exists: bool) -> Any:
    """A connection answering the two queries the watermark read runs.

    The existence check comes first, then the ``MAX(...)`` itself, which is
    what separates a table nobody has created from one holding no rows.
    """

    conn = MagicMock()
    answers: list[tuple] = [(1 if table_exists else 0,)]
    if table_exists:
        answers.append((watermark,))
    conn.cursor.return_value.execute.return_value.fetchone.side_effect = (
        answers
    )
    return conn


def _resolver(dataset: str) -> Callable[..., int]:
    """The window a dataset's files asset derives for a stored watermark."""

    download_name = dict((d, fn) for d, fn, _ in _WINDOWED)[dataset]

    def resolved_window(
        watermark: Optional[int],
        *,
        table_exists: bool = True,
        override: int = 0,
    ) -> int:
        snowflake = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = (
            _connection(watermark, table_exists=table_exists)
        )
        context = MagicMock()
        context.op_config = {"lookback_days": override}
        with patch(f"{_SO}._snowflake.Client"):
            with patch(
                f"{_TA}._transactional_download.{download_name}"
            ) as mock_download:
                with patch(f"{_TA}.EnvVar") as mock_envvar:
                    mock_envvar.return_value.get_value.return_value = "val"
                    compute_fn: Any = (
                        assets.SHOP_BUILDS[_SHOP]
                        .pipelines[dataset]
                        .files.op.compute_fn.decorated_fn  # type: ignore[union-attr]
                    )
                    compute_fn(cast(Any, context), "tok", snowflake)
        return mock_download.call_args.kwargs["lookback_days"]

    return resolved_window


# ── window resolution ─────────────────────────────────────────────────────


@pytest.mark.parametrize("dataset", _DATASETS)
def test_absent_table_downloads_the_full_history(dataset: str) -> None:
    """A first run has nothing to resume from, so it takes everything."""

    assert _resolver(dataset)(None, table_exists=False) == 0


@pytest.mark.parametrize("dataset", _DATASETS)
def test_empty_table_downloads_the_full_history(dataset: str) -> None:
    """A table exists before the first load, so emptiness is not history.

    The stage-and-table asset creates the table upstream of the load, so an
    empty one may be a first load that failed rather than a shop with no
    records. Reading it as a watermark would narrow every later run to the
    overlap and strand the history behind it.
    """

    assert _resolver(dataset)(None) == 0


@pytest.mark.parametrize("dataset", _DATASETS)
def test_current_table_still_refetches_the_overlap(dataset: str) -> None:
    """Resuming from the watermark exactly would leave a blind spot.

    Records updated while the previous walk was in flight carry timestamps
    past the watermark that walk produced, and TikTok itself warns that
    update times may exceed the requested range.
    """

    # The window starts a full overlap before the watermark, so half a day of
    # gap plus a three-day overlap rounds up to four.
    assert (
        _resolver(dataset)(_watermark_days_ago(0.5))
        == tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS + 1
    )


@pytest.mark.parametrize("dataset", _DATASETS)
def test_a_missed_run_widens_the_window_to_close_the_gap(
    dataset: str,
) -> None:
    """After an outage the overlap alone would leave the gap unfilled.

    The overlap is added to the gap rather than compared against it. Taking
    the larger of the two would resume half a day before a 30.5-day-old
    watermark instead of three days before it, skipping the amendments the
    overlap exists to catch.
    """

    assert _resolver(dataset)(_watermark_days_ago(30.5)) == 34


@pytest.mark.parametrize("dataset", _DATASETS)
def test_a_positive_override_wins_outright(dataset: str) -> None:
    """A deliberate one-off pull is not narrowed back to the overlap."""

    assert _resolver(dataset)(_watermark_days_ago(0.5), override=90) == 90


@pytest.mark.parametrize(("dataset", "_fn", "column"), _WINDOWED)
def test_the_watermark_is_read_from_the_dataset_s_own_column(
    dataset: str, _fn: str, column: str
) -> None:
    """Each dataset reads its own VARIANT column, not the orders one.

    The resolver takes ``column_name`` precisely so the shared code can serve
    ``order_data`` and ``return_data``; a wrong column would silently read
    ``NULL``, look like an empty table, and put the walk back on the full
    history every single run.
    """

    snowflake = MagicMock()
    conn = _connection(_watermark_days_ago(0.5), table_exists=True)
    snowflake.get_connection.return_value.__enter__.return_value = conn
    context = MagicMock()
    context.op_config = {"lookback_days": 0}

    with patch(f"{_SO}._snowflake.Client"):
        _transactional_assets._resolve_update_time_lookback(
            context,
            tiktok_constants.NINJA_KITCHEN,
            snowflake,
            _transactional_assets._UpdateTimeWindowSpec(
                dataset=dataset, column_name=column
            ),
        )

    statements = [
        call.args[0]
        for call in conn.cursor.return_value.execute.call_args_list
    ]
    assert any(
        f"MAX({column}:update_time" in statement for statement in statements
    )
    table = tiktok_constants.NINJA_KITCHEN.tables[dataset].table
    assert any(table in statement for statement in statements)


# ── the request the window becomes ────────────────────────────────────────


@pytest.mark.parametrize("entity", _DATASETS)
def test_window_body_spans_exactly_the_requested_days(entity: str) -> None:
    body = _transactional_download._update_time_window_body(
        MagicMock(), entity, 3
    )

    span = cast(int, body["update_time_lt"]) - cast(
        int, body["update_time_ge"]
    )
    assert span == int(datetime.timedelta(days=3).total_seconds())


@pytest.mark.parametrize("entity", _DATASETS)
def test_window_body_reaches_the_epoch_for_a_full_load(entity: str) -> None:
    body = _transactional_download._update_time_window_body(
        MagicMock(), entity, 0
    )

    assert body["update_time_ge"] == 1
    assert cast(int, body["update_time_lt"]) > 1


@pytest.mark.parametrize("entity", _DATASETS)
def test_the_window_s_upper_bound_is_frozen_at_walk_start(
    entity: str,
) -> None:
    """The frozen ``lt``, not the sort order, is what makes a resume safe.

    Because the bound is pinned before pagination begins, a record updated
    mid-walk lands past it and is simply outside the requested window however
    the API chooses to order its pages -- and the next run, whose window
    starts at the table's ``MAX(update_time)``, reaches back past that record
    and picks it up. This is the property that lets returns resume from a
    watermark despite its search not honouring ``sort_order``.
    """

    before = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
    body = _transactional_download._update_time_window_body(
        MagicMock(), entity, tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS
    )
    after = int(datetime.datetime.now(datetime.timezone.utc).timestamp())

    assert before <= cast(int, body["update_time_lt"]) <= after


@patch(f"{_UT}.download_paginated_data")
def test_orders_walk_is_ordered_oldest_update_first(
    mock_walk, tmp_path: pathlib.Path
) -> None:
    """The orders search honours ASC, so the request asks for it.

    It is a nicety rather than the load-bearing guarantee -- an order updated
    mid-walk moves toward the tail the walk has not reached instead of onto a
    page already passed -- but the endpoint does deliver it, verified live at
    20 of 20 strictly ascending.
    """

    _transactional_download.download_orders(
        MagicMock(),
        _creds(),
        "shop",
        local_dir=str(tmp_path),
        lookback_days=tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS,
    )

    query = mock_walk.call_args.kwargs["params"].extra_query
    assert query["sort_field"] == "update_time"
    assert query["sort_order"] == "ASC"


@patch(f"{_UT}.download_paginated_data")
def test_returns_walk_requests_a_window_not_the_full_history(
    mock_walk, tmp_path: pathlib.Path
) -> None:
    """A positive lookback reaches the returns request as a bounded window.

    The returns search ignores the ``sort_order`` it is sent, so this asserts
    the part that actually bounds the walk: both ends of the ``update_time``
    filter, with ``ge`` above the epoch sentinel a full load would use.
    """

    _transactional_download.download_returns(
        MagicMock(),
        _creds(),
        "shop",
        local_dir=str(tmp_path),
        lookback_days=tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS,
    )

    body = mock_walk.call_args.kwargs["params"].body
    assert body["update_time_ge"] > 1
    assert body["update_time_lt"] > body["update_time_ge"]


# ── the load ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("dataset", "column", "unique_key"),
    [("orders", "order_data", "id"), ("returns", "return_data", "return_id")],
)
@patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_windowed_load_merges_and_still_checks_for_duplicates(
    mock_sf_cls, dataset: str, column: str, unique_key: str
) -> None:
    """An overwrite would leave the table holding only the window.

    Returns moved onto this path once the frozen-``lt`` argument showed the
    resume does not need ASC ordering; the merge key is ``return_id``,
    measured collision-free across the 21 shops live at the time of the switch.
    """

    mock_sf = mock_sf_cls.return_value
    mock_sf.count_duplicates.return_value = 0
    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()
    compute_fn: Any = (
        assets.SHOP_BUILDS[_SHOP]
        .pipelines[dataset]
        .load.op.compute_fn.decorated_fn  # type: ignore[union-attr]
    )

    result = compute_fn(cast(Any, MagicMock()), snowflake)

    table = tiktok_constants.NINJA_KITCHEN.tables[dataset]
    mock_sf.merge_into_table.assert_called_once_with(
        table.table,
        table.stage,
        column_name=column,
        unique_key=unique_key,
    )
    mock_sf.atomic_copy_into_table.assert_not_called()
    assert result.check_results[0].passed is True
