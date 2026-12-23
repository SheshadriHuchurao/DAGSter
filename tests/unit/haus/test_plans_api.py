"""Unit tests for sharkninja.haus._plans_api."""

# Tests exercise the module's protected helper (_fetch_scenario) directly, as
# is conventional for unit tests in this repo.
# pylint: disable=protected-access

import datetime
from typing import Any
from unittest import mock

import pytest
import requests

from sharkninja.haus import _constants, _plans_api

_BODY = {
    "start_date": "2026-11-23",
    "end_date": "2026-12-20",
    "optimized_kpi": "cmmm_fan_total_sales",
    "country": "US",
    "product_line": "fan",
}


class TestPlanWindow:
    """The window is whole Monday-to-Sunday weeks strictly after the run date."""

    @pytest.mark.parametrize(
        "today, start",
        [
            # Friday -> the coming Monday.
            (datetime.date(2026, 11, 20), datetime.date(2026, 11, 23)),
            # Sunday -> tomorrow.
            (datetime.date(2026, 11, 22), datetime.date(2026, 11, 23)),
            # Monday -> NEXT Monday: Haus rejects a plan that starts today.
            (datetime.date(2026, 11, 23), datetime.date(2026, 11, 30)),
        ],
    )
    def test_starts_on_first_monday_after_today(
        self, today: datetime.date, start: datetime.date
    ) -> None:
        """The start is a Monday and never the run date itself."""
        start_date, end_date = _plans_api.plan_window(today)
        assert start_date == start
        assert start_date.weekday() == 0
        assert end_date.weekday() == 6
        assert (end_date - start_date).days == _constants.PLAN_WEEKS * 7 - 1


class TestFetchScenario:
    """Tests for _fetch_scenario."""

    @mock.patch("sharkninja.haus._plans_api.requests.post")
    def test_posts_body_with_bearer_token(
        self, mock_post: mock.MagicMock
    ) -> None:
        """The token goes in the Authorization header. The body carries the JSON request."""
        mock_post.return_value = _response(200, {"data": {"total_budget": 1}})

        scenario = _plans_api._fetch_scenario("tok", _BODY, mock.MagicMock())

        assert scenario == {"total_budget": 1}
        args, kwargs = mock_post.call_args
        assert args == (_constants.PLAN_SCENARIOS_ENDPOINT,)
        assert kwargs["headers"] == {"Authorization": "Bearer tok"}
        assert kwargs["json"] == _BODY

    @mock.patch("sharkninja.haus._plans_api.requests.post")
    def test_404_is_skipped(self, mock_post: mock.MagicMock) -> None:
        """A model that is not serving returns None instead of raising."""
        mock_post.return_value = _response(404)
        assert (
            _plans_api._fetch_scenario("tok", _BODY, mock.MagicMock()) is None
        )

    @mock.patch("sharkninja.haus._plans_api.requests.post")
    def test_other_errors_raise_without_logging_token(
        self, mock_post: mock.MagicMock
    ) -> None:
        """A rejected request (e.g. 422) raises. The logger never receives the token."""
        mock_post.return_value = _response(422)
        logger = mock.MagicMock()

        with pytest.raises(requests.HTTPError):
            _plans_api._fetch_scenario("secret-tok", _BODY, logger)

        assert "secret-tok" not in str(logger.mock_calls)

    @mock.patch("sharkninja.haus._api.time.sleep")
    @mock.patch("sharkninja.haus._plans_api.requests.post")
    def test_429_then_200_goes_through_the_real_retry_path(
        self, mock_post: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        """The client retries a rate-limited POST and returns the scenario."""
        limited = _response(429)
        limited.headers = {"Retry-After": "2"}
        mock_post.side_effect = [limited, _response(200, {"data": {"a": 1}})]

        scenario = _plans_api._fetch_scenario("tok", _BODY, mock.MagicMock())

        assert scenario == {"a": 1}
        assert mock_post.call_count == 2
        mock_sleep.assert_called_once_with(2)

    @pytest.mark.parametrize(
        "payload", [{"data": None}, {"data": {}}, {}, [], None]
    )
    @mock.patch("sharkninja.haus._plans_api.requests.post")
    def test_200_without_a_scenario_raises(
        self, mock_post: mock.MagicMock, payload: Any
    ) -> None:
        """An empty HTTP 200 raises an error naming the model. A 404 returns None."""
        mock_post.return_value = _response(200, payload)

        with pytest.raises(
            _plans_api.EmptyScenarioError, match="cmmm_fan_total_sales in US"
        ):
            _plans_api._fetch_scenario("tok", _BODY, mock.MagicMock())


class TestFetchPlanScenarios:
    """Tests for fetch_plan_scenarios."""

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_one_request_per_country_and_product_line(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client requests every country x product line model for one window."""
        mock_fetch.return_value = {"total_budget": 1}

        records = _plans_api.fetch_plan_scenarios(
            "tok", datetime.date(2026, 11, 20), mock.MagicMock()
        ).records

        expected = len(_constants.PLAN_COUNTRIES) * len(
            _constants.PLAN_PRODUCT_LINES
        )
        assert mock_fetch.call_count == expected
        assert len(records) == expected
        first = records[0]
        assert first["country"] == "US"
        assert first["product_line"] == "air_fryer"
        assert first["optimized_kpi"] == "cmmm_air_fryer_total_sales"
        assert first["scenario"] == {"total_budget": 1}
        assert first["request"] == {
            "start_date": "2026-11-23",
            "end_date": "2026-12-20",
            "optimized_kpi": "cmmm_air_fryer_total_sales",
            "country": "US",
            "product_line": "air_fryer",
        }
        assert first[_constants.RETRIEVED_AT_KEY]
        # The KPI name is built from the product line.
        british = next(r for r in records if r["country"] == "GB")
        assert british["optimized_kpi"] == (
            f"cmmm_{british['product_line']}_total_sales"
        )
        german = next(r for r in records if r["country"] == "DE")
        assert german["optimized_kpi"] == (
            f"cmmm_{german['product_line']}_total_sales_no_tt_"
        )
        german_crispi = next(
            r
            for r in records
            if r["country"] == "DE" and r["product_line"] == "crispi"
        )
        assert (
            german_crispi["optimized_kpi"]
            == "cmmm_crispi_total_sales_without_tt_"
        )

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_skips_models_that_are_not_serving(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client excludes 404 models (None) from the records."""
        mock_fetch.side_effect = lambda _token, body, _logger: (
            {"ok": True} if body["country"] == "US" else None
        )

        logger = mock.MagicMock()
        result = _plans_api.fetch_plan_scenarios(
            "tok", datetime.date(2026, 11, 20), logger
        )
        records = result.records

        assert len(records) == len(_constants.PLAN_PRODUCT_LINES)
        assert {r["country"] for r in records} == {"US"}
        # The skipped models are summarized in one warning.
        summary = logger.warning.call_args[0]
        assert "GB/cordless" in summary[-1]
        assert "US/air_fryer" not in summary[-1]
        assert "GB/cordless" in result.skipped
        assert not result.failed

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_one_failing_model_does_not_lose_the_others(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """The client reports a rejected or empty model and keeps the other scenarios."""

        def fetch(_token: str, body: dict[str, str], _logger: object) -> Any:
            if body["country"] == "GB" and body["product_line"] == "cordless":
                raise requests.HTTPError("422")
            if body["country"] == "GB" and body["product_line"] == "crispi":
                raise _plans_api.EmptyScenarioError("empty")
            if body["country"] == "GB":
                return None
            return {"ok": True}

        mock_fetch.side_effect = fetch
        logger = mock.MagicMock()

        result = _plans_api.fetch_plan_scenarios(
            "tok", datetime.date(2026, 11, 20), logger
        )

        # Every model outside GB succeeds.
        assert len(result.records) == 3 * len(_constants.PLAN_PRODUCT_LINES)
        assert "GB/cordless: HTTPError" in result.failed
        assert "GB/crispi: EmptyScenarioError" in result.failed
        assert "GB/cordless" not in result.skipped
        # One error per failed model, plus one summary line.
        assert logger.error.call_count == 3

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_every_model_failing_raises_naming_the_cause(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """If nothing loads the run fails and says why, not just 'no scenario'."""
        mock_fetch.side_effect = requests.HTTPError("401")

        with pytest.raises(RuntimeError, match="HTTPError"):
            _plans_api.fetch_plan_scenarios(
                "tok", datetime.date(2026, 11, 20), mock.MagicMock()
            )

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_no_scenarios_at_all_raises(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """Zero scenarios means a broken request, so the run raises an error."""
        mock_fetch.return_value = None

        with pytest.raises(RuntimeError, match="no plan scenario"):
            _plans_api.fetch_plan_scenarios(
                "tok", datetime.date(2026, 11, 20), mock.MagicMock()
            )

    @pytest.mark.parametrize("status", [401, 403])
    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_rejected_token_stops_at_the_first_model(
        self, mock_fetch: mock.MagicMock, status: int
    ) -> None:
        """A 401 or 403 would repeat for every model, so the run stops at once."""
        response = mock.MagicMock()
        response.status_code = status
        mock_fetch.side_effect = requests.HTTPError(
            str(status), response=response
        )

        with pytest.raises(RuntimeError, match="HAUS_PLANS_TOKEN"):
            _plans_api.fetch_plan_scenarios(
                "tok", datetime.date(2026, 11, 20), mock.MagicMock()
            )

        assert mock_fetch.call_count == 1

    @mock.patch("sharkninja.haus._plans_api._fetch_scenario")
    def test_failed_models_name_the_http_status(
        self, mock_fetch: mock.MagicMock
    ) -> None:
        """A failed model reports its status code, not only the error class."""
        response = mock.MagicMock()
        response.status_code = 422

        def fetch(_token: str, body: dict[str, str], _logger: object) -> Any:
            if body["country"] == "US" and body["product_line"] == "fan":
                raise requests.HTTPError("422", response=response)
            return {"ok": True}

        mock_fetch.side_effect = fetch

        logger = mock.MagicMock()
        result = _plans_api.fetch_plan_scenarios(
            "tok", datetime.date(2026, 11, 20), logger
        )

        assert result.failed == ["US/fan: HTTPError 422"]
        assert "US/fan: HTTPError 422" in logger.error.call_args[0][-1]


def _response(status_code: int, payload: Any = None) -> mock.MagicMock:
    response = mock.MagicMock()
    response.status_code = status_code
    response.ok = status_code < 400
    response.headers = {}
    response.json.return_value = payload
    if status_code >= 400:
        response.raise_for_status.side_effect = requests.HTTPError("boom")
    return response
