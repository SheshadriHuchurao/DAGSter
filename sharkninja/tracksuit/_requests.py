"""The Tracksuit calls of one endpoint and view that load one wave.

Each call is for a date window that ends at the wave.
"""

import dataclasses
import datetime
import json
from collections.abc import Mapping
from typing import Any

from . import _constants

# The view metadata, as the details endpoint returns it.
Details = Mapping[str, Any]


@dataclasses.dataclass(frozen=True)
class Window:
    """The first and the last wave of a call, both included."""

    start: datetime.date
    end: datetime.date

    def __post_init__(self) -> None:
        # Tracksuit moves an early start to its first wave without an error.
        # The rows would then have the dates of another window.
        if self.start < _constants.FIRST_WAVE or self.start > self.end:
            raise ValueError(f"Window {self.start} to {self.end} is not valid")


@dataclasses.dataclass(frozen=True)
class Request:
    """One Tracksuit call and the request context kept with its rows."""

    endpoint: _constants.Endpoint
    view_id: str
    window: Window | None = None
    smoothing: str | None = None
    metric: str | None = None
    filters: tuple[str, ...] = ()
    # The rows the call returns. Profile can return fewer.
    expected_rows: int | None = None

    def __post_init__(self) -> None:
        # The view id goes into the URL path.
        if not self.view_id.isdigit():
            raise ValueError(f"View id {self.view_id!r} is not digits only")

    @property
    def path(self) -> str:
        """The path of the call, after the API base URL."""
        return f"{_constants.VIEWS_PATH}/{self.view_id}{self.endpoint.path}"

    @property
    def params(self) -> list[tuple[str, str]]:
        """The query parameters, in a fixed order."""
        params: list[tuple[str, str]] = []
        if self.window:
            params.append(("start_period", self.window.start.isoformat()))
            params.append(("end_period", self.window.end.isoformat()))
        if self.smoothing:
            params.append(("smoothing", self.smoothing))
        if self.metric:
            params.append(("metric", self.metric))
        if self.filters:
            # Tracksuit reads list parameters as JSON text.
            params.append(("filters", json.dumps(list(self.filters))))
        if self.window and self.endpoint.minimum_indicator:
            params.append(("minimum_indicator", _constants.MINIMUM_INDICATOR))
        return params


def release_probe(view_id: str, window: Window) -> Request:
    """The 1-month funnel of a view. Its rows show the released waves."""
    return Request(_constants.FUNNEL, view_id, window, smoothing="1mo")


def view_details(view_id: str) -> Request:
    """The call for the metadata of one view."""
    return Request(_constants.CATEGORY_VIEW_DETAILS, view_id, expected_rows=1)


def funnel(
    view_id: str, details: Details, wave: datetime.date
) -> list[Request]:
    """The funnel of every brand and metric at the wave, at each smoothing."""
    expected = _brand_count(details) * len(details["funnel_metrics"])
    return [
        Request(
            _constants.FUNNEL,
            view_id,
            Window(wave, wave),
            smoothing=smoothing,
            expected_rows=expected,
        )
        for smoothing in _constants.FUNNEL_SMOOTHINGS
    ]


def funnel_significance(
    view_id: str, details: Details, wave: datetime.date
) -> list[Request]:
    """The funnel significance of each earlier wave against the wave."""
    expected = _brand_count(details) * len(details["funnel_metrics"])
    return _pairs(_constants.FUNNEL_SIGNIFICANCE, view_id, wave, expected)


def conversion_significance(
    view_id: str, details: Details, wave: datetime.date
) -> list[Request]:
    """The conversion significance of each earlier wave against the wave."""
    expected = _brand_count(details) * len(details["conversion_metrics"])
    return _pairs(_constants.CONVERSION_SIGNIFICANCE, view_id, wave, expected)


def statements(
    view_id: str, details: Details, wave: datetime.date
) -> list[Request]:
    """The statements of each window ending at the wave, for every gate.

    The requests also cover the latest windows for each sub-category.
    """
    expected = _brand_count(details) * len(details["statement_metrics"])
    subc_starts = sorted(
        {
            max(_constants.FIRST_WAVE, add_months(wave, 1 - waves))
            for waves in _constants.SUBC_WINDOW_WAVES
        },
        reverse=True,
    )
    subc_filters = [
        (f"{_constants.SUBC_DIMENSION}:{value}",)
        for value in _dimension_values(details, _constants.SUBC_DIMENSION)
    ]
    windows: list[tuple[datetime.date, tuple[str, ...]]] = [
        (start, ()) for start in window_starts(wave)
    ]
    windows.extend(
        (start, filters) for start in subc_starts for filters in subc_filters
    )
    return [
        Request(
            _constants.STATEMENTS,
            view_id,
            Window(start, wave),
            metric=gate,
            filters=filters,
            expected_rows=expected,
        )
        for start, filters in windows
        for gate in details["statement_funnel_metrics"]
    ]


def profile(
    view_id: str, details: Details, wave: datetime.date
) -> list[Request]:
    """The profile of every funnel metric, for each window ending at the wave.

    The expected rows are a maximum: one per brand and dimension value.
    """
    dimensions = [
        dimension
        for dimension in details["dimensions"]
        if dimension["name"] != _constants.PROFILE_EXCLUDED_DIMENSION
    ]
    expected = _brand_count(details) * len(dimensions)
    return [
        Request(
            _constants.PROFILE,
            view_id,
            Window(start, wave),
            metric=metric,
            expected_rows=expected,
        )
        for start in window_starts(wave)
        for metric in details["funnel_metrics"]
    ]


def period_date(value: Any) -> str | None:
    """The date of a Tracksuit timestamp such as 2026-04-01T00:00:00Z."""
    if not value:
        return None
    return datetime.datetime.fromisoformat(str(value)).date().isoformat()


def window_starts(wave: datetime.date) -> list[datetime.date]:
    """The first wave of each window that ends at the wave, latest first."""
    starts = [
        add_months(wave, -offset)
        for offset in range(_constants.MAX_WINDOW_WAVES)
    ]
    return [start for start in starts if start >= _constants.FIRST_WAVE]


def add_months(wave: datetime.date, months: int) -> datetime.date:
    """The first day of the month that is a number of months from a wave."""
    year, month_index = divmod(wave.year * 12 + wave.month - 1 + months, 12)
    return datetime.date(year, month_index + 1, 1)


def _pairs(
    endpoint: _constants.Endpoint,
    view_id: str,
    wave: datetime.date,
    expected_rows: int,
) -> list[Request]:
    """The calls that compare each earlier wave with the wave.

    Tracksuit compares only the first and the last wave of a window.
    """
    earlier = [
        add_months(wave, -distance)
        for distance in range(1, _constants.MAX_PAIR_DISTANCE + 1)
    ]
    return [
        Request(
            endpoint,
            view_id,
            Window(start, wave),
            smoothing=smoothing,
            expected_rows=expected_rows,
        )
        for start in earlier
        if start >= _constants.FIRST_WAVE
        for smoothing in _constants.SIGNIFICANCE_SMOOTHINGS
    ]


def _brand_count(details: Details) -> int:
    """The number of brands in a view."""
    return len(details["brands"])


def _dimension_values(details: Details, name: str) -> list[str]:
    """The values of one dimension of a view, in metadata order."""
    return [
        dimension["value"]
        for dimension in details["dimensions"]
        if dimension["name"] == name
    ]
