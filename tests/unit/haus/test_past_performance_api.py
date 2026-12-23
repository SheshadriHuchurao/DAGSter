"""Unit tests for sharkninja.haus._past_performance_api."""

# Tests exercise the module's protected helper (_fetch_model) directly, as is
# conventional for unit tests in this repo.
# pylint: disable=protected-access

import datetime
from typing import Any
from unittest import mock

import pytest
import requests

from sharkninja.haus import _constants, _past_performance_api

_BODY = {
    "start_date": "2026-11-02",
    "end_date": "2026-11-29",
    "kpis": ["cmmm_fan_total_sales"],
    "country": "US",
    "product_line": "fan",
}
_TODAY = datetime.date(2026, 12, 7)


class TestPastPerformanceWindow:
    """The window is whole Monday-to-Sunday weeks ending before the run date."""

    @pytest.mark.parametrize(
        "today",
        [
            datetime.date(2026, 12, 4),  # Friday
            datetime.date(2026, 12, 6),  # Sunday
            datetime.date(2026, 12, 7),  # Monday
        ],
    )
    def test_whole_weeks_that_end_in_the_past(
        self, today: datetime.date
    ) -> None:
        """The window starts on a Monday, ends on a Sunday, and ends before today."""
        start_date, end_date = _past_performance_api.past_performance_window(
            today
        )
        assert start_date.weekday() == 0
        assert end_date.weekday() == 6
        assert end_date < today
        assert (end_date - start_date).days == (
            _constants.PAST_PERFORMANCE_WEEKS * 7 - 1
        )

    def test_monday_run_ends_two_weeks_before_last_complete_week(self) -> None:
        """A 2026-12-07 run ends 2026-11-22, two weeks before 2026-12-06."""
        assert _past_performance_api.past_performance_window(_TODAY) == (
            datetime.date(2026, 10, 26),
            datetime.date(2026, 11, 22),
        )


class TestFetchModel:
    """Tests for _fetch_model."""

    @mock.patch("sharkninja.haus._past_performance_api.requests.post")
    def test_posts_body_with_bearer_token(
        self, mock_post: mock.MagicMock
    ) -> None:
        """The token goes in the Authorization header. The body carries the JSON request."""
        mock_post.return_value = _response(200, {"data": {"country": "US"}})

        data = _past_performance_api._fetch_model(
            "tok", _BODY, mock.MagicMock()
        )

        assert data == {"country": "US"}
        args, kwargs = mock_post.call_args
        assert args == (_constants.PAST_PERFORMANCE_ENDPOINT,)
        assert kwargs["headers"] == {"Authorization": "Bearer tok"}
        assert kwargs["json"] == _BODY

    @mock.patch("sharkninja.haus._past_performance_api.requests.post")
    def test_404_is_skipped(self, mock_post: mock.MagicMock) -> None:
        """A model that is not serving returns None instead of raising."""
        mock_post.return_value = _response(404)
        assert (
            _past_performance_api._fetch_model("tok", _BODY, mock.MagicMock())
            is None
        )

    @mock.patch("sharkninja.haus._past_performance_api.requests.post")
    def test_other_errors_raise_without_logging_token(
        self, mock_post: mock.MagicMock
    ) -> None:
        """A rejected request (e.g. 422) raises. The logger never receives the token."""
        mock_post.return_value = _response(422)
        logger = mock.MagicMock()

        with pytest.raises(requests.HTTPError):
            _past_performance_api._fetch_model("secret-tok", _BODY, logger)

        assert "secret-tok" not in str(logger.mock_calls)

    @pytest.mark.parametrize(
        "payload", [{"data": None}, {"data": {}}, {}, [], None]
    )
    @mock.patch("sharkninja.haus._past_performance_api.requests.post")
    def test_200_without_data_raises(
        self, mock_post: mock.MagicMock, payload: Any
    ) -> None:
        """An empty HTTP 200 raises an error naming the model. A 404 returns None."""
        mock_post.return_value = _response(200, payload)

        with pytest.raises(
            _past_performance_api.EmptyPastPerformanceError,
            match="cmmm_fan_total_sales.* in US",
        ):
            _past_performance_api._fetch_model("tok", _BODY, mock.MagicMock())


class TestFetchPastPerformance:
    """Tests for fetch_past_performance."""

    @mock.patch("sharkninja.haus._past_performance_api._fetch_model")
    def test_one_request_per_country_and_product_line(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client requests every country x product line model for one window."""
        mock_fetch.return_value = {"results_by_kpi": {}}

        records = _past_performance_api.fetch_past_performance(
            "tok", _TODAY, mock.MagicMock()
        ).records

        expected = len(_constants.PLAN_COUNTRIES) * len(
            _constants.PLAN_PRODUCT_LINES
        )
        assert mock_fetch.call_count == expected
        assert len(records) == expected
        first = records[0]
        assert first["country"] == "US"
        assert first["product_line"] == "air_fryer"
        assert first["kpi"] == "cmmm_air_fryer_total_sales"
        assert first["past_performance"] == {"results_by_kpi": {}}
        assert first["request"] == {
            "start_date": "2026-10-26",
            "end_date": "2026-11-22",
            "kpis": ["cmmm_air_fryer_total_sales"],
            "country": "US",
            "product_line": "air_fryer",
        }
        assert first[_constants.RETRIEVED_AT_KEY]
        german_crispi = next(
            r
            for r in records
            if r["country"] == "DE" and r["product_line"] == "crispi"
        )
        assert german_crispi["kpi"] == "cmmm_crispi_total_sales_without_tt_"

    @mock.patch("sharkninja.haus._past_performance_api._fetch_model")
    def test_skips_models_that_are_not_serving(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client excludes 404 models (None) from the records."""
        mock_fetch.side_effect = lambda _token, body, _logger: (
            {"ok": True} if body["country"] == "US" else None
        )
        logger = mock.MagicMock()

        result = _past_performance_api.fetch_past_performance(
            "tok", _TODAY, logger
        )

        assert len(result.records) == len(_constants.PLAN_PRODUCT_LINES)
        assert {r["country"] for r in result.records} == {"US"}
        assert "GB/cordless" in result.skipped
        assert "GB/cordless" in logger.warning.call_args[0][-1]
        assert not result.failed

    @mock.patch("sharkninja.haus._past_performance_api._fetch_model")
    def test_one_failing_model_does_not_lose_the_others(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client reports a rejected or empty model and keeps the other records."""
        response = mock.MagicMock()
        response.status_code = 422

        def fetch(_token: str, body: dict[str, Any], _logger: object) -> Any:
            if body["country"] == "US" and body["product_line"] == "outdoor":
                raise requests.HTTPError("422", response=response)
            if body["country"] == "US" and body["product_line"] == "robot":
                raise _past_performance_api.EmptyPastPerformanceError("empty")
            return {"ok": True}

        mock_fetch.side_effect = fetch
        logger = mock.MagicMock()

        result = _past_performance_api.fetch_past_performance(
            "tok", _TODAY, logger
        )

        total = len(_constants.PLAN_COUNTRIES) * len(
            _constants.PLAN_PRODUCT_LINES
        )
        assert len(result.records) == total - 2
        assert "US/outdoor: HTTPError 422" in result.failed
        assert "US/robot: EmptyPastPerformanceError" in result.failed
        # One error per failed model, plus one summary line.
        assert logger.error.call_count == 3

    @mock.patch("sharkninja.haus._past_performance_api._fetch_model")
    def test_no_records_at_all_raises(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """Zero records means a broken request, so the run raises an error."""
        mock_fetch.return_value = None

        with pytest.raises(RuntimeError, match="no past performance"):
            _past_performance_api.fetch_past_performance(
                "tok", _TODAY, mock.MagicMock()
            )

    @pytest.mark.parametrize("status", [401, 403])
    @mock.patch("sharkninja.haus._past_performance_api._fetch_model")
    def test_rejected_token_stops_at_the_first_model(
        self, mock_fetch: mock.MagicMock, status: int
    ) -> None:
        """A 401 or 403 would repeat for every model, so the run stops at once."""
        response = mock.MagicMock()
        response.status_code = status
        mock_fetch.side_effect = requests.HTTPError(
            str(status), response=response
        )

        with pytest.raises(
            RuntimeError, match=_constants.PAST_PERFORMANCE_TOKEN_ENV_VAR
        ):
            _past_performance_api.fetch_past_performance(
                "tok", _TODAY, mock.MagicMock()
            )

        assert mock_fetch.call_count == 1


def _response(status_code: int, payload: Any = None) -> mock.MagicMock:
    response = mock.MagicMock()
    response.status_code = status_code
    response.ok = status_code < 400
    response.headers = {}
    response.json.return_value = payload
    if status_code >= 400:
        response.raise_for_status.side_effect = requests.HTTPError("boom")
    return response
