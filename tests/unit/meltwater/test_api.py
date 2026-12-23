"""Unit tests for sharkninja.meltwater._api.

Tests exercise the module's protected helpers directly, as is conventional for
unit tests in this repo.
"""

# pylint: disable=protected-access

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.meltwater import _api, _client, _constants


def _response(
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
) -> MagicMock:
    """A mock requests.Response with the given status, headers, and body."""
    response = MagicMock(spec=requests.Response)
    response.status_code = status_code
    response.headers = headers or {}
    response.url = "https://api.meltwater.com/v3/analytics/1"
    response.json.return_value = json_body
    return response


# Derived from the module's real configuration, so changing the market list or
# the measure groups updates every count below instead of failing them one by
# one.
_SCOPES = len(_constants.COUNTRY_SCOPES)
# Top analytics alone runs on the shorter detail market list.
_DETAIL_SCOPES = len(_constants.DETAIL_COUNTRY_SCOPES)
_GROUPS = len(_constants.ENGAGEMENT_MEASURE_GROUPS)
_TOP_TYPES = _constants.TOP_ANALYTICS_TYPE_COUNT
_PER_SEARCH = _SCOPES * (1 + _GROUPS) + _DETAIL_SCOPES * _TOP_TYPES


class TestPlannedCallCount:
    """One analytics call per (search, country scope)."""

    def test_one_call_per_scope_per_search(self) -> None:
        """One call per (search, market scope), whatever the market list is."""
        scopes = len(_constants.COUNTRY_SCOPES)
        assert _api.planned_call_count(1) == scopes
        assert _api.planned_call_count(20) == 20 * scopes


class TestCheckRunBudget:
    """The budget guard runs before any analytics call is issued."""

    def test_returns_the_whole_run_cost(self) -> None:
        """A small run passes and reports what the full run will spend."""
        assert _api.check_run_budget(5, MagicMock()) == 1 + 5 * _PER_SEARCH

    def test_the_ceiling_search_count_still_fits(self) -> None:
        """The most searches that fit under the daily cap is allowed."""
        ceiling = (_constants.MAX_DAILY_API_CALLS - 1) // _PER_SEARCH
        cost = _api.check_run_budget(ceiling, MagicMock())
        assert cost == 1 + ceiling * _PER_SEARCH
        assert cost <= _constants.MAX_DAILY_API_CALLS

    def test_one_search_past_the_ceiling_exceeds_the_cap(self) -> None:
        """One more search than fits is refused up front.

        The message also names the constant an operator has to trim, since
        that is the only actionable lever.
        """
        ceiling = (_constants.MAX_DAILY_API_CALLS - 1) // _PER_SEARCH
        with pytest.raises(RuntimeError) as excinfo:
            _api.check_run_budget(ceiling + 1, MagicMock())
        message = str(excinfo.value)
        assert "exceeding the 500/day limit" in message
        assert "ANALYTICS_SEARCH_IDS" in message


class TestEngagementCallCount:
    """Engagement costs 4 calls per (search, scope), not 1."""

    def test_twelve_measures_need_four_calls(self) -> None:
        """The 3-measure cap is why there are 4 groups."""
        groups = _constants.ENGAGEMENT_MEASURE_GROUPS
        assert len(groups) == 4
        assert all(len(g) <= _constants.MAX_MEASURES_PER_CALL for g in groups)

    def test_no_measure_is_requested_twice(self) -> None:
        """A repeat would waste a call and overwrite itself on merge."""
        flat = [m for g in _constants.ENGAGEMENT_MEASURE_GROUPS for m in g]
        assert len(flat) == len(set(flat)) == 12

    def test_one_call_per_scope_and_measure_group(self) -> None:
        """Every market scope pays for every measure group."""
        assert _api.engagement_call_count(1) == _SCOPES * _GROUPS
        assert _api.engagement_call_count(5) == 5 * _SCOPES * _GROUPS

    def test_run_budget_counts_engagement_not_just_analytics(self) -> None:
        """Engagement is 4x analytics, so leaving it out under-counts badly.

        The total is 1 discovery call plus all three fan-outs.
        """
        assert _api.planned_call_count(5) == 5 * _SCOPES
        assert _api.engagement_call_count(5) == 5 * _SCOPES * _GROUPS
        assert _api.top_analytics_call_count(5) == (
            5 * _DETAIL_SCOPES * _TOP_TYPES
        )
        assert _api.total_run_call_count(5) == 1 + 5 * _PER_SEARCH


class TestFetchEngagement:
    """The engagement fetch POSTs and reassembles the 4 responses."""

    @staticmethod
    def _group_response(measures: tuple[str, ...]) -> MagicMock:
        """A response carrying one group's measures."""
        return _response(
            200,
            {"RateLimit-Day-Remaining": "400"},
            {
                "result": {
                    "document_count": 883,
                    "analysis": {m: {"sum": 1.0} for m in measures},
                }
            },
        )

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_merges_every_group_into_one_record(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """One record per (search, scope) holding all 12 measures."""
        mock_post.side_effect = [
            self._group_response(g)
            for g in _constants.ENGAGEMENT_MEASURE_GROUPS
        ] * _SCOPES

        records, calls, _ = _api.fetch_engagement_summaries(
            "token",
            [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
            "2026-08-04",
            MagicMock(),
        )

        assert len(records) == _SCOPES
        assert calls == _SCOPES * _GROUPS
        analysis = records[0][_constants.DATA_COLUMN]["analysis"]
        assert len(analysis) == 12
        assert records[0][_constants.DATA_COLUMN]["document_count"] == 883

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_sends_a_post_with_the_window_in_the_body(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Dates travel in the body; a query string 404s on this endpoint."""
        mock_post.return_value = self._group_response(("engagement",))

        _api.fetch_engagement_summaries(
            "token",
            [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
            "2026-08-04",
            MagicMock(),
        )

        args, kwargs = mock_post.call_args_list[0]
        assert args[0].endswith("/v3/analytics/1/custom")
        assert kwargs["json"]["start"] == "2026-08-04T00:00:00"
        assert kwargs["json"]["end"] == "2026-08-05T00:00:00"
        assert kwargs["params"] == {}
        assert kwargs["headers"] == {"apikey": "token"}

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_aborts_mid_fan_out_when_quota_runs_out(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A shrinking daily quota stops the run before anything is loaded.

        Engagement needs 20 calls for one search, so it burns quota four times
        faster than the analytics chain and hits this guard far sooner.
        """
        mock_post.return_value = _response(
            200,
            {"RateLimit-Day-Remaining": "2"},
            {"result": {"document_count": 1, "analysis": {}}},
        )
        with pytest.raises(RuntimeError, match="Aborting before a partial"):
            _api.fetch_engagement_summaries(
                "token",
                [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
                "2026-08-04",
                MagicMock(),
            )
        assert mock_post.call_count == 1

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_a_failed_group_aborts_the_whole_record(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A 4xx on any group fails the run rather than saving 9 of 12.

        A record holding some measures but not others would read as a real
        zero downstream.
        """
        bad = _response(400, {}, {"message": "Validation Failed"})
        bad.raise_for_status.side_effect = requests.HTTPError("400")
        mock_post.return_value = bad

        with pytest.raises(requests.HTTPError):
            _api.fetch_engagement_summaries(
                "token",
                [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
                "2026-08-04",
                MagicMock(),
            )

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_a_group_with_no_analysis_is_tolerated(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A 200 carrying no measures leaves the record thin, not broken."""
        mock_post.return_value = _response(
            200, {"RateLimit-Day-Remaining": "400"}, {"result": {}}
        )
        records, _, _ = _api.fetch_engagement_summaries(
            "token",
            [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
            "2026-08-04",
            MagicMock(),
        )
        payload = records[0][_constants.DATA_COLUMN]
        assert payload["analysis"] == {}
        assert payload["document_count"] is None

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_no_searches_makes_no_calls(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """An empty search list costs nothing."""
        records, calls, _ = _api.fetch_engagement_summaries(
            "token", [], "2026-08-04", MagicMock()
        )
        assert (records, calls) == ([], 0)
        mock_post.assert_not_called()

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    def test_country_filter_is_lowercase_and_absent_for_all(
        self, mock_post: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The body wants lowercase codes; ALL sends no filter at all."""
        mock_post.return_value = self._group_response(("engagement",))

        _api.fetch_engagement_summaries(
            "token",
            [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}],
            "2026-08-04",
            MagicMock(),
        )

        bodies = [c.kwargs["json"] for c in mock_post.call_args_list]
        assert "countries" not in bodies[0]
        sent = {tuple(b["countries"]) for b in bodies if "countries" in b}
        assert ("us",) in sent and ("gb",) in sent
        assert all(c.islower() for group in sent for c in group)


class TestFetchTopAnalytics:
    """Seven breakdowns per search and market, over two kinds of call."""

    _SEARCH = [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}]

    @staticmethod
    def _get_response() -> MagicMock:
        """A response shaped like a pre-defined top_* endpoint's."""
        return _response(
            200,
            {"RateLimit-Day-Remaining": "400"},
            {"document_count": 42, "topics": [{"document_count": 7}]},
        )

    @staticmethod
    def _post_response() -> MagicMock:
        """A response shaped like a top_terms grouping's."""
        return _response(
            200,
            {"RateLimit-Day-Remaining": "400"},
            {
                "result": {
                    "document_count": 42,
                    "analysis": [{"key": "Tiktok", "document_count": 7}],
                }
            },
        )

    def _fetch(
        self, mock_get: MagicMock, mock_post: MagicMock
    ) -> tuple[list[dict[str, Any]], int, dict[str, str]]:
        """One search's worth of breakdowns, both call kinds stubbed."""
        mock_get.return_value = self._get_response()
        mock_post.return_value = self._post_response()
        return _api.fetch_top_analytics(
            "token", self._SEARCH, "2026-08-10", MagicMock()
        )

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_one_record_per_search_market_and_type(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """Every market x every breakdown: the GETs plus the top_terms POSTs."""
        records, calls, _ = self._fetch(mock_get, mock_post)

        expected = _DETAIL_SCOPES * _constants.TOP_ANALYTICS_TYPE_COUNT
        assert len(records) == calls == expected
        assert mock_get.call_count == _DETAIL_SCOPES * len(
            _constants.TOP_ANALYTICS_ENDPOINTS
        )
        assert mock_post.call_count == _DETAIL_SCOPES * len(
            _constants.TOP_TERMS_DIMENSIONS
        )

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_every_breakdown_is_labelled_in_its_record(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """analytic_type is the only thing telling the seven apart.

        They share one table, so a row without it is unusable.
        """
        records, _, _ = self._fetch(mock_get, mock_post)

        seen = {r[_constants.ANALYTIC_TYPE_COLUMN] for r in records}
        assert seen == {e for e, _ in _constants.TOP_ANALYTICS_ENDPOINTS} | {
            t for t, _ in _constants.TOP_TERMS_DIMENSIONS
        }
        assert len(seen) == _constants.TOP_ANALYTICS_TYPE_COUNT

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_url_carries_the_endpoint_and_window(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """Each pre-defined call targets its own path with the partition day."""
        self._fetch(mock_get, mock_post)

        urls = {c.args[0] for c in mock_get.call_args_list}
        assert urls == {
            f"https://api.meltwater.com/v3/analytics/1/{endpoint}"
            for endpoint, _ in _constants.TOP_ANALYTICS_ENDPOINTS
        }
        params = mock_get.call_args_list[0].kwargs["params"]
        assert params["start"] == "2026-08-10T00:00:00"
        assert params["end"] == "2026-08-11T00:00:00"

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_every_pre_defined_call_asks_for_a_size(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """Without it tags and topics come back with 10 rows, quietly."""
        self._fetch(mock_get, mock_post)

        sizes = {
            c.kwargs["params"].get(_constants.TOP_ANALYTICS_SIZE_PARAM)
            for c in mock_get.call_args_list
        }
        assert sizes == {_constants.TOP_ANALYTICS_SIZE}

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_top_terms_groups_on_one_dimension_each(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """Sources are three groupings, each asking for exactly one.

        Two dimensions in one body would silently answer a different
        question, so the body is checked, not just the call count.
        """
        self._fetch(mock_get, mock_post)

        urls = {c.args[0] for c in mock_post.call_args_list}
        assert urls == {"https://api.meltwater.com/v3/analytics/1/custom"}
        analyses = [
            c.kwargs["json"]["analysis"] for c in mock_post.call_args_list
        ]
        assert {a["dimension"] for a in analyses} == {
            dimension for _, dimension in _constants.TOP_TERMS_DIMENSIONS
        }
        assert all(
            a["type"] == _constants.TOP_TERMS_ANALYSIS_TYPE
            and a["limit"] == _constants.TOP_TERMS_LIMIT
            for a in analyses
        )

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_top_terms_records_keep_the_dimension(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """The stored payload says which field it grouped on.

        analytic_type names the question (top_publications), so without the
        dimension nobody can tell what answered it.
        """
        records, _, _ = self._fetch(mock_get, mock_post)

        by_type = dict(_constants.TOP_TERMS_DIMENSIONS)
        grouped = [
            record
            for record in records
            if record[_constants.ANALYTIC_TYPE_COLUMN] in by_type
        ]
        assert grouped
        for record in grouped:
            payload = record[_constants.DATA_COLUMN]
            analytic_type = record[_constants.ANALYTIC_TYPE_COLUMN]
            assert (
                payload[_constants.TOP_TERMS_DIMENSION_KEY]
                == by_type[analytic_type]
            )
            # Unwrapped from ``result``, so it reads like the other types.
            assert payload["document_count"] == 42

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_all_scope_sends_no_country_filter(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """ALL is the unfiltered worldwide pull; the markets filter.

        The two call kinds spell it differently: uppercase ``country`` in
        the query string, lowercase ``countries`` in the body.
        """
        self._fetch(mock_get, mock_post)

        sent = [c.kwargs["params"] for c in mock_get.call_args_list]
        assert "country" not in sent[0]
        markets = {p["country"][0] for p in sent if "country" in p}
        assert markets == set(_constants.DETAIL_COUNTRIES)

        bodies = [c.kwargs["json"] for c in mock_post.call_args_list]
        assert "countries" not in bodies[0]
        posted = {b["countries"][0] for b in bodies if "countries" in b}
        assert posted == {c.lower() for c in _constants.DETAIL_COUNTRIES}

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.requests.post")
    @patch("sharkninja.meltwater._client.requests.get")
    def test_no_searches_makes_no_calls(
        self,
        mock_get: MagicMock,
        mock_post: MagicMock,
        _mock_sleep: MagicMock,
    ) -> None:
        """An empty search list costs nothing."""
        records, calls, _ = _api.fetch_top_analytics(
            "token", [], "2026-08-10", MagicMock()
        )
        assert (records, calls) == ([], 0)
        mock_get.assert_not_called()
        mock_post.assert_not_called()


class TestTopNSizes:
    """Both endpoint styles cap their lists, and spell the cap differently."""

    def test_top_terms_limit_is_within_the_range_the_api_allows(self) -> None:
        """1-100, measured: 200 comes back as a validation failure.

        Out of range every source call 422s, so this is caught here rather
        than in production.
        """
        assert 1 <= _constants.TOP_TERMS_LIMIT <= 100

    def test_pre_defined_endpoints_ask_for_a_size(self) -> None:
        """They take `size`; `limit` is accepted and silently ignored.

        Wrongly named, tags and topics fall back to 10 rows and nothing
        fails.
        """
        assert _constants.TOP_ANALYTICS_SIZE_PARAM == "size"
        assert _constants.TOP_ANALYTICS_SIZE == 100


class TestWindowBounds:
    """Analytics windows are offset-less local timestamps spanning one day."""

    def test_covers_midnight_to_midnight(self) -> None:
        """A partition day becomes [day T00:00:00, next day T00:00:00)."""
        start, end = _api._window_bounds("2026-07-29")
        assert start == "2026-07-29T00:00:00"
        assert end == "2026-07-30T00:00:00"

    def test_crosses_month_boundary(self) -> None:
        """The end rolls into the next month correctly."""
        start, end = _api._window_bounds("2026-07-31")
        assert start == "2026-07-31T00:00:00"
        assert end == "2026-08-01T00:00:00"

    def test_carries_no_timezone_offset(self) -> None:
        """No offset is appended; tz is sent as its own parameter."""
        start, end = _api._window_bounds("2026-07-29")
        for value in (start, end):
            assert "+" not in value
            assert not value.endswith("Z")


class TestFetchSearches:
    """GET /v3/searches returns the whole list with no pagination."""

    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_returns_the_searches_array(self, mock_request: MagicMock) -> None:
        """The `searches` key is unwrapped."""
        mock_request.return_value = _response(
            200, json_body={"searches": [{"id": 1, "name": "Creami"}]}
        )
        result = _api.fetch_searches("token", MagicMock())
        assert result == [{"id": 1, "name": "Creami"}]

    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_null_searches_becomes_empty_list(
        self, mock_request: MagicMock
    ) -> None:
        """An explicit null is coalesced to an empty list."""
        mock_request.return_value = _response(
            200, json_body={"searches": None}
        )
        assert _api.fetch_searches("token", MagicMock()) == []

    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_makes_exactly_one_call(self, mock_request: MagicMock) -> None:
        """The endpoint does not paginate, so one request suffices."""
        mock_request.return_value = _response(
            200, json_body={"searches": [{"id": i} for i in range(500)]}
        )
        _api.fetch_searches("token", MagicMock())
        assert mock_request.call_count == 1


class TestToSearchRecords:
    """The searches dataset is the unfiltered endpoint output."""

    def _searches(self) -> list[dict[str, Any]]:
        return [
            {"id": 1, "name": "Ninja Creami"},
            {"id": 2, "name": "Competitor A"},
            {"id": 3, "name": "Unrelated Team Search"},
        ]

    def test_keeps_every_search(self) -> None:
        """Nothing is dropped: one record in, one record out."""
        records = _api.to_search_records(self._searches(), MagicMock())
        assert [r[_constants.ID_COLUMN] for r in records] == ["1", "2", "3"]

    def test_normalizes_into_loadable_records(self) -> None:
        """Each record carries id, name, the raw object, and a timestamp."""
        records = _api.to_search_records(self._searches(), MagicMock())
        record = records[0]
        assert record[_constants.ID_COLUMN] == "1"
        assert record[_constants.NAME_COLUMN] == "Ninja Creami"
        assert record[_constants.DATA_COLUMN] == {
            "id": 1,
            "name": "Ninja Creami",
        }
        assert record[_constants.RETRIEVED_AT_KEY]

    def test_coerces_numeric_ids_to_strings(self) -> None:
        """The API returns int ids; the column is a string."""
        records = _api.to_search_records([{"id": 1024}], MagicMock())
        assert records[0][_constants.ID_COLUMN] == "1024"

    def test_empty_response_yields_no_records(self) -> None:
        """An account with no searches is not an error."""
        assert _api.to_search_records([], MagicMock()) == []


class TestSelectAnalyticsTargets:
    """Analytics covers only the configured searches, not the whole account."""

    def _records(self) -> list[dict[str, Any]]:
        return [
            {_constants.ID_COLUMN: str(i), _constants.NAME_COLUMN: f"S{i}"}
            for i in (1, 2, 3)
        ]

    def test_keeps_only_the_configured_ids(self) -> None:
        """Searches outside the configured list are excluded."""
        targets = _api.select_analytics_targets(
            self._records(), ("1", "3"), MagicMock()
        )
        assert [r[_constants.ID_COLUMN] for r in targets] == ["1", "3"]

    def test_warns_about_configured_but_missing_searches(self) -> None:
        """A configured id the token cannot see is warned about and skipped."""
        logger = MagicMock()
        targets = _api.select_analytics_targets(
            self._records(), ("1", "99"), logger
        )
        assert len(targets) == 1
        logger.warning.assert_called_once()
        assert "99" in str(logger.warning.call_args)

    def test_empty_configuration_selects_nothing(self) -> None:
        """No configured ids means no analytics calls are planned."""
        assert (
            _api.select_analytics_targets(self._records(), (), MagicMock())
            == []
        )

    def test_does_not_default_to_every_search(self) -> None:
        """An empty list must never be read as "all".

        The account holds thousands of saved searches against a 500 call/day
        cap, so a fallback to everything would blow the quota immediately.
        """
        many = [
            {_constants.ID_COLUMN: str(i), _constants.NAME_COLUMN: f"S{i}"}
            for i in range(2570)
        ]
        assert _api.select_analytics_targets(many, (), MagicMock()) == []


class TestApiEdgeCases:
    """Malformed or surprising API responses must not corrupt a load."""

    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_searches_key_absent_entirely(
        self, mock_request: MagicMock
    ) -> None:
        """A body with no `searches` key yields no records, not a KeyError."""
        mock_request.return_value = _response(200, json_body={})
        assert _api.fetch_searches("token", MagicMock()) == []

    def test_search_without_an_id_does_not_crash(self) -> None:
        """A search object missing `id` still normalizes.

        The id becomes an empty string rather than the literal "None", so it
        cannot accidentally match a configured analytics id.
        """
        records = _api.to_search_records([{"name": "No Id"}], MagicMock())
        assert records[0][_constants.ID_COLUMN] == ""
        assert records[0][_constants.NAME_COLUMN] == "No Id"

    def test_search_without_a_name_does_not_crash(self) -> None:
        """A search object missing `name` normalizes to an empty name."""
        records = _api.to_search_records([{"id": 5}], MagicMock())
        assert records[0][_constants.NAME_COLUMN] == ""

    def test_id_less_search_is_never_an_analytics_target(self) -> None:
        """An empty id must not be selectable, even by an empty configured id."""
        records = _api.to_search_records([{"name": "No Id"}], MagicMock())
        assert _api.select_analytics_targets(records, (), MagicMock()) == []

    def test_duplicate_ids_from_the_api_select_once(self) -> None:
        """A repeated search id yields one analytics target, not two.

        Duplicates would double that search's API cost and duplicate its rows
        inside a single staged file.
        """
        records = _api.to_search_records(
            [{"id": 1, "name": "First"}, {"id": 1, "name": "Second"}],
            MagicMock(),
        )
        assert len(records) == 2
        targets = _api.select_analytics_targets(records, ("1",), MagicMock())
        assert len(targets) == 1

    def test_window_bounds_reject_a_malformed_date(self) -> None:
        """A bad partition key fails loudly rather than building a junk window."""
        with pytest.raises(ValueError):
            _api._window_bounds("29-07-2026")

    def test_analytics_error_tolerates_a_non_dict_body(self) -> None:
        """A JSON list or string error body does not crash the parser."""
        response = _response(400, json_body=["unexpected"])
        assert "unexpected" in _client.analytics_error(response)

    def test_search_management_error_tolerates_a_non_dict_body(self) -> None:
        """Same for the other error family."""
        response = _response(400, json_body="plain string error")
        assert "plain string" in _client.search_management_error(response)

    def test_error_parsers_truncate_a_huge_body(self) -> None:
        """A megabyte of HTML must not be pasted into a log line."""
        response = _response(500)
        response.json.side_effect = ValueError("no json")
        response.text = "x" * 10_000
        assert len(_client.analytics_error(response)) == 500


class TestDownstreamQuotaReservation:
    """An earlier chain must reserve the calls the later chains still need.

    The daily quota is shared account-wide, so another consumer can leave
    fewer calls than the whole run costs. If analytics reserved only its own
    share it would finish and load its table, and top analytics would abort
    on a quota that was never going to stretch - leaving the partition
    loaded for one dataset and empty for the others.
    """

    @staticmethod
    def _search() -> list[dict[str, Any]]:
        """One search, so the arithmetic is easy to follow."""
        return [{_constants.ID_COLUMN: "1", _constants.NAME_COLUMN: "n"}]

    def test_each_chain_reserves_the_ones_after_it(self) -> None:
        """Each chain's reservation includes every chain after it."""
        analytics = _SCOPES
        engagement = _SCOPES * _GROUPS
        top = _DETAIL_SCOPES * _TOP_TYPES
        assert _api.planned_call_count(1) == analytics
        assert _api.engagement_call_count(1) == engagement
        assert _api.top_analytics_call_count(1) == top
        assert _api.analytics_and_downstream_count(1) == (
            analytics + engagement + top
        )
        assert _api.engagement_and_downstream_count(1) == engagement + top

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_analytics_aborts_when_the_run_cannot_finish(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """One call short of the whole run is refused, though analytics fits.

        Without the downstream reserve this run would succeed here and fail
        two chains later, after the quota was already spent.
        """
        # The guard runs after each call, so the first check already asks for
        # one fewer than the whole run; sit one below that to trip it.
        short = _api.analytics_and_downstream_count(1) - 2
        assert short >= _api.planned_call_count(1), "analytics must still fit"
        mock_request.return_value = _response(
            200, {"RateLimit-Day-Remaining": str(short)}, {"volume": {}}
        )
        with pytest.raises(RuntimeError) as excinfo:
            _api.fetch_search_summaries(
                "token", self._search(), "2026-08-10", MagicMock()
            )
        assert f"{short} API calls left today" in str(excinfo.value)

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_engagement_aborts_when_top_analytics_will_not_fit(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Engagement's own share fits, but not top analytics after it."""
        short = _api.engagement_and_downstream_count(1) - 2
        assert short >= _api.engagement_call_count(1)
        mock_request.return_value = _response(
            200, {"RateLimit-Day-Remaining": str(short)}, {"result": {}}
        )
        with pytest.raises(RuntimeError) as excinfo:
            _api.fetch_engagement_summaries(
                "token", self._search(), "2026-08-10", MagicMock()
            )
        assert f"{short} API calls left today" in str(excinfo.value)

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_analytics_proceeds_when_the_whole_run_fits(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Exactly the whole run's worth left, so nothing is refused."""
        mock_request.return_value = _response(
            200,
            {
                "RateLimit-Day-Remaining": str(
                    _api.analytics_and_downstream_count(1)
                )
            },
            {"volume": {}},
        )
        _, calls, _ = _api.fetch_search_summaries(
            "token", self._search(), "2026-08-10", MagicMock()
        )
        assert calls == _api.planned_call_count(1)


class TestFetchSearchSummaries:
    """The analytics fan-out: one call per (search, country scope)."""

    def _records(self, count: int = 2) -> list[dict[str, Any]]:
        return [
            {
                _constants.ID_COLUMN: str(i),
                _constants.NAME_COLUMN: f"Brand {i}",
            }
            for i in range(1, count + 1)
        ]

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_makes_one_call_per_search_and_scope(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Two searches across every country scope."""
        mock_request.return_value = _response(
            200, json_body={"volume": {"document_count": 10}}
        )
        records, calls, _ = _api.fetch_search_summaries(
            "token", self._records(2), "2026-07-29", MagicMock()
        )
        assert calls == 2 * _SCOPES
        assert len(records) == 2 * _SCOPES
        assert mock_request.call_count == 2 * _SCOPES

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_all_scope_sends_no_country_filter(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The unfiltered ALL scope omits the country parameter entirely."""
        mock_request.return_value = _response(200, json_body={})
        _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        first_params = mock_request.call_args_list[0][0][2]
        assert "country" not in first_params

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_market_scopes_send_iso_country_codes(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """The UK is sent as GB, per ISO 3166-1 alpha-2."""
        mock_request.return_value = _response(200, json_body={})
        _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        sent = [
            call[0][2].get("country")
            for call in mock_request.call_args_list[1:]
        ]
        assert sent == [[market] for market in _constants.COUNTRIES]

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_sends_the_partition_window_in_utc(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """start/end bracket the partition day and tz is pinned to UTC."""
        mock_request.return_value = _response(200, json_body={})
        _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        params = mock_request.call_args_list[0][0][2]
        assert params["start"] == "2026-07-29T00:00:00"
        assert params["end"] == "2026-07-30T00:00:00"
        assert params["tz"] == "UTC"

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_records_carry_scope_and_report_date(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Every record is keyed by search, country scope, and report date."""
        payload = {"volume": {"document_count": 42}}
        mock_request.return_value = _response(200, json_body=payload)
        records, _, _ = _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        scopes = [r[_constants.COUNTRY_SCOPE_COLUMN] for r in records]
        assert scopes == list(_constants.COUNTRY_SCOPES)
        for record in records:
            assert record[_constants.REPORT_DATE_COLUMN] == "2026-07-29"
            assert record[_constants.DATA_COLUMN] == payload
            assert record[_constants.RETRIEVED_AT_KEY]

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_throttles_between_calls(
        self, mock_request: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A floor between requests keeps us inside the published limits."""
        mock_request.return_value = _response(200, json_body={})
        _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        # One sleep between each pair of calls: none before the first.
        assert mock_sleep.call_count == _SCOPES - 1
        mock_sleep.assert_called_with(_constants.MIN_REQUEST_INTERVAL_SECONDS)

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_returns_the_last_rate_limit_headers(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """Rate-limit headers surface for materialization metadata."""
        mock_request.return_value = _response(
            200, {"RateLimit-Day-Remaining": "377"}, json_body={}
        )
        _, _, rate_limits = _api.fetch_search_summaries(
            "token", self._records(1), "2026-07-29", MagicMock()
        )
        assert rate_limits["RateLimit-Day-Remaining"] == "377"

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_aborts_mid_fan_out_when_quota_runs_out(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """A shrinking daily quota stops the run before anything is loaded.

        Ten calls are needed for two searches; the API reports only two left
        after the first response, so the partition is abandoned rather than
        loaded with an incomplete competitive set.
        """
        mock_request.return_value = _response(
            200, {"RateLimit-Day-Remaining": "2"}, json_body={}
        )
        with pytest.raises(RuntimeError, match="Aborting before a partial"):
            _api.fetch_search_summaries(
                "token", self._records(2), "2026-07-29", MagicMock()
            )
        assert mock_request.call_count == 1

    @patch("sharkninja.meltwater._client.time.sleep")
    @patch("sharkninja.meltwater._client.request_with_retries")
    def test_no_searches_makes_no_calls(
        self, mock_request: MagicMock, _mock_sleep: MagicMock
    ) -> None:
        """An empty search list costs nothing."""
        records, calls, _ = _api.fetch_search_summaries(
            "token", [], "2026-07-29", MagicMock()
        )
        assert (records, calls) == ([], 0)
        mock_request.assert_not_called()
