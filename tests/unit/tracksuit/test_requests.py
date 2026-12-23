"""Unit tests for sharkninja.tracksuit._requests."""

import datetime
import json
from typing import Any

import pytest

from sharkninja.tracksuit import _constants, _requests

APRIL = datetime.date(2026, 4, 1)
OCTOBER = datetime.date(2026, 10, 1)
# Fifteen waves after the first one. The cap limits its windows and pairs.
JULY_2027 = datetime.date(2027, 7, 1)
VIEW_ID = "117463"

# The parameters each endpoint accepts. Tracksuit ignores any other name
# without an error, so a typo would change the data without a failure.
ALLOWED_PARAMS = {
    "funnel": {"start_period", "end_period", "smoothing", "minimum_indicator"},
    "funnel_significance": {
        "start_period",
        "end_period",
        "smoothing",
        "minimum_indicator",
    },
    "conversion_significance": {"start_period", "end_period", "smoothing"},
    "statements": {"start_period", "end_period", "metric", "filters"},
    "profile": {"start_period", "end_period", "metric"},
}


@pytest.fixture(name="details")
def fixture_details() -> dict[str, Any]:
    """View metadata with 6 brands, 3 sub-categories and 5 profile values."""
    return {
        "brands": [
            {"id": str(brand_id), "name": f"Brand {brand_id}", "hero": False}
            for brand_id in range(6)
        ],
        "funnel_metrics": [f"F{index}" for index in range(6)],
        "conversion_metrics": [f"C{index}" for index in range(5)],
        "statement_funnel_metrics": [f"G{index}" for index in range(6)],
        "statement_metrics": [f"S{index}" for index in range(5)],
        "dimensions": [
            {"name": "Age", "value": "18 to 24 years"},
            {"name": "Age", "value": "25 to 34 years"},
            {"name": "SUBC", "value": "Hair Dryers"},
            {"name": "SUBC", "value": "Straighteners"},
            {"name": "SUBC", "value": "Air Fryers / Ovens"},
            {"name": "account_brand_persona", "value": "Persona"},
        ],
    }


def _all_requests(
    details: dict[str, Any], wave: datetime.date
) -> list[_requests.Request]:
    """Every request of every data endpoint for one wave."""
    return [
        *_requests.funnel(VIEW_ID, details, wave),
        *_requests.funnel_significance(VIEW_ID, details, wave),
        *_requests.conversion_significance(VIEW_ID, details, wave),
        *_requests.statements(VIEW_ID, details, wave),
        *_requests.profile(VIEW_ID, details, wave),
    ]


def _starts(requests: list[_requests.Request]) -> list[datetime.date]:
    """The distinct window starts of requests, earliest first."""
    return sorted({r.window.start for r in requests if r.window})


class TestRequest:
    """Tests for the Request and Window validation, path and parameters."""

    def test_path_includes_the_view_and_the_endpoint(self) -> None:
        """The path is the view path followed by the endpoint path."""
        request = _requests.Request(
            _constants.FUNNEL_SIGNIFICANCE,
            VIEW_ID,
            _requests.Window(APRIL, OCTOBER),
        )
        assert request.path == "/category-views/117463/funnel/significance"

    def test_details_path_is_the_view_path(self) -> None:
        """The metadata call has no endpoint path and no parameters."""
        request = _requests.view_details(VIEW_ID)
        assert request.path == "/category-views/117463"
        assert not request.params
        assert request.expected_rows == 1

    @pytest.mark.parametrize("view_id", ["", "12/34", "../1", "1 2"])
    def test_rejects_a_view_id_that_is_not_digits(self, view_id: str) -> None:
        """The request accepts only digits. A view id goes into the URL."""
        with pytest.raises(ValueError, match="digits only"):
            _requests.view_details(view_id)

    @pytest.mark.parametrize(
        ("start", "end"),
        [(datetime.date(2026, 3, 1), OCTOBER), (OCTOBER, APRIL)],
    )
    def test_rejects_an_early_or_reversed_window(
        self, start: datetime.date, end: datetime.date
    ) -> None:
        """Tracksuit would move an early start without an error."""
        with pytest.raises(ValueError, match="not valid"):
            _requests.Window(start, end)

    def test_params_are_in_a_fixed_order_with_json_filters(self) -> None:
        """The request encodes list parameters as JSON text."""
        request = _requests.Request(
            _constants.FUNNEL,
            VIEW_ID,
            _requests.Window(APRIL, OCTOBER),
            smoothing="3mo",
            metric="USAGE",
            filters=("SUBC:Hair Dryers",),
        )
        assert request.params == [
            ("start_period", "2026-04-01"),
            ("end_period", "2026-10-01"),
            ("smoothing", "3mo"),
            ("metric", "USAGE"),
            ("filters", '["SUBC:Hair Dryers"]'),
            ("minimum_indicator", "INSUFFICIENT"),
        ]

    def test_release_probe_is_the_1_month_funnel(self) -> None:
        """The probe asks for the window at 1-month smoothing."""
        probe = _requests.release_probe(
            VIEW_ID, _requests.Window(APRIL, OCTOBER)
        )
        assert probe.path == "/category-views/117463/funnel"
        assert probe.params == [
            ("start_period", "2026-04-01"),
            ("end_period", "2026-10-01"),
            ("smoothing", "1mo"),
            ("minimum_indicator", "INSUFFICIENT"),
        ]


class TestFunnel:
    """Tests for the funnel requests."""

    def test_one_request_per_smoothing_at_the_wave(
        self, details: dict[str, Any]
    ) -> None:
        """The requests cover each smoothing from 1 to 12 months."""
        requests = _requests.funnel(VIEW_ID, details, OCTOBER)
        assert [request.smoothing for request in requests] == [
            f"{months}mo" for months in range(1, 13)
        ]
        assert {r.window for r in requests} == {
            _requests.Window(OCTOBER, OCTOBER)
        }
        assert {r.expected_rows for r in requests} == {36}
        assert all(
            ("minimum_indicator", "INSUFFICIENT") in r.params for r in requests
        )


class TestSignificance:
    """Tests for the funnel and conversion significance requests."""

    def test_first_wave_has_no_earlier_wave(
        self, details: dict[str, Any]
    ) -> None:
        """The first wave has nothing to compare with."""
        assert not _requests.funnel_significance(VIEW_ID, details, APRIL)
        assert not _requests.conversion_significance(VIEW_ID, details, APRIL)

    def test_every_earlier_wave_at_both_smoothings(
        self, details: dict[str, Any]
    ) -> None:
        """The requests compare October with each of the six earlier waves."""
        requests = _requests.funnel_significance(VIEW_ID, details, OCTOBER)
        assert _starts(requests) == [
            datetime.date(2026, month, 1) for month in range(4, 10)
        ]
        assert len(requests) == 12
        assert {r.smoothing for r in requests} == {"1mo", "3mo"}
        assert {r.window.end for r in requests if r.window} == {OCTOBER}
        assert {r.expected_rows for r in requests} == {36}
        assert all(dict(r.params)["minimum_indicator"] for r in requests)

    def test_pairs_go_back_at_most_twelve_waves(
        self, details: dict[str, Any]
    ) -> None:
        """The pairs include the same month of the previous year."""
        requests = _requests.conversion_significance(
            VIEW_ID, details, JULY_2027
        )
        starts = _starts(requests)
        assert len(starts) == 12
        assert starts[0] == datetime.date(2026, 7, 1)
        assert starts[-1] == datetime.date(2027, 6, 1)

    def test_conversion_counts_conversion_metrics(
        self, details: dict[str, Any]
    ) -> None:
        """Conversion rows are one per brand and conversion metric."""
        requests = _requests.conversion_significance(VIEW_ID, details, OCTOBER)
        assert {r.expected_rows for r in requests} == {30}
        assert all("minimum_indicator" not in dict(r.params) for r in requests)


class TestStatements:
    """Tests for the statement requests."""

    def test_first_wave_has_one_window_and_one_subc_window(
        self, details: dict[str, Any]
    ) -> None:
        """Both sub-category windows start at April, so they are one."""
        requests = _requests.statements(VIEW_ID, details, APRIL)
        assert len([r for r in requests if not r.filters]) == 6
        assert len([r for r in requests if r.filters]) == 3 * 6
        assert _starts(requests) == [APRIL]

    def test_every_window_and_the_latest_subc_windows(
        self, details: dict[str, Any]
    ) -> None:
        """October has 7 windows, and sub-categories for 6 and 3 waves."""
        requests = _requests.statements(VIEW_ID, details, OCTOBER)
        subc = [r for r in requests if r.filters]
        assert len([r for r in requests if not r.filters]) == 7 * 6
        assert len(subc) == 2 * 3 * 6
        assert _starts(subc) == [
            datetime.date(2026, 5, 1),
            datetime.date(2026, 8, 1),
        ]
        assert {r.metric for r in requests} == {f"G{i}" for i in range(6)}
        assert {r.expected_rows for r in requests} == {30}
        assert ("SUBC:Air Fryers / Ovens",) in {r.filters for r in subc}

    def test_never_selects_statements_by_text(
        self, details: dict[str, Any]
    ) -> None:
        """The requests include all statements. Text must match exactly."""
        for request in _requests.statements(VIEW_ID, details, OCTOBER):
            assert "statements" not in dict(request.params)

    def test_filters_are_valid_json(self, details: dict[str, Any]) -> None:
        """The filter parameter is a JSON list of name:value text."""
        subc = [
            r
            for r in _requests.statements(VIEW_ID, details, OCTOBER)
            if r.filters
        ]
        assert json.loads(dict(subc[0].params)["filters"]) == [
            "SUBC:Hair Dryers"
        ]


class TestProfile:
    """Tests for the profile requests."""

    def test_every_window_and_funnel_metric(
        self, details: dict[str, Any]
    ) -> None:
        """Profile rows are one per brand and dimension value, at most."""
        requests = _requests.profile(VIEW_ID, details, OCTOBER)
        assert len(requests) == 7 * 6
        assert {r.metric for r in requests} == {f"F{i}" for i in range(6)}
        assert {r.expected_rows for r in requests} == {6 * 5}
        assert not _constants.PROFILE.exact_rows


class TestWindows:
    """Tests for the window and month helpers."""

    def test_window_starts_stop_at_the_first_wave(self) -> None:
        """October has one window for each wave since April."""
        assert _requests.window_starts(OCTOBER) == [
            datetime.date(2026, month, 1) for month in range(10, 3, -1)
        ]

    def test_window_starts_are_capped_at_twelve_waves(self) -> None:
        """No window is longer than twelve waves."""
        starts = _requests.window_starts(JULY_2027)
        assert len(starts) == 12
        assert starts[-1] == datetime.date(2026, 8, 1)

    @pytest.mark.parametrize(
        ("wave", "months", "expected"),
        [
            (datetime.date(2026, 11, 1), 2, datetime.date(2027, 1, 1)),
            (datetime.date(2027, 1, 1), -1, datetime.date(2026, 12, 1)),
            (datetime.date(2026, 4, 1), -12, datetime.date(2025, 4, 1)),
            (datetime.date(2026, 4, 1), 0, datetime.date(2026, 4, 1)),
        ],
    )
    def test_add_months_crosses_years(
        self, wave: datetime.date, months: int, expected: datetime.date
    ) -> None:
        """Month arithmetic is correct across a year boundary."""
        assert _requests.add_months(wave, months) == expected


class TestPeriodDate:
    """Tests for period_date."""

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("2026-04-01T00:00:00Z", "2026-04-01"),
            ("2026-04-01", "2026-04-01"),
            (None, None),
            ("", None),
        ],
    )
    def test_reads_a_tracksuit_timestamp(
        self, value: Any, expected: str | None
    ) -> None:
        """A Tracksuit timestamp gives its date."""
        assert _requests.period_date(value) == expected


class TestAllEndpoints:
    """Tests that hold for the requests of every endpoint."""

    @pytest.mark.parametrize("wave", [APRIL, OCTOBER, JULY_2027])
    def test_params_are_ones_the_endpoint_accepts(
        self, details: dict[str, Any], wave: datetime.date
    ) -> None:
        """Every parameter name is one the endpoint reads."""
        for request in _all_requests(details, wave):
            names = {name for name, _ in request.params}
            assert names <= ALLOWED_PARAMS[request.endpoint.name], request

    @pytest.mark.parametrize("wave", [APRIL, OCTOBER, JULY_2027])
    def test_windows_end_at_the_wave_and_start_on_a_first(
        self, details: dict[str, Any], wave: datetime.date
    ) -> None:
        """Each call is for a window that ends at the wave."""
        for request in _all_requests(details, wave):
            assert request.window is not None
            assert request.window.end == wave
            assert request.window.start.day == 1
            assert request.window.start >= _constants.FIRST_WAVE

    def test_october_call_count(self, details: dict[str, Any]) -> None:
        """The number of calls for one October view."""
        assert len(_all_requests(details, OCTOBER)) == 12 + 12 + 12 + 78 + 42

    def test_requests_are_unique(self, details: dict[str, Any]) -> None:
        """Each request is different from every other request."""
        requests = _all_requests(details, OCTOBER)
        keys = [(r.endpoint.name, tuple(r.params)) for r in requests]
        assert len(keys) == len(set(keys))

    def test_table_names_are_in_the_schema(self) -> None:
        """Each table is in the Tracksuit schema."""
        assert _constants.PROFILE.table_name == "TRACKSUIT.PROFILE"
