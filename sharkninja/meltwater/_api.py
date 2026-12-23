"""Meltwater API client."""

import datetime
import functools
import logging
import time
from typing import Any, Callable, NamedTuple, Optional

from sharkninja.common import timestamp_utils

from . import _client, _constants


def planned_call_count(search_count: int, calls_per_scope: int = 1) -> int:
    """Calls needed for ``search_count`` searches across every country scope.
    Country is a filter, not a group-by, so each scope is its own call.
    """
    return search_count * len(_constants.COUNTRY_SCOPES) * calls_per_scope


def engagement_call_count(search_count: int) -> int:
    """The number of engagement calls ``search_count`` searches costs.

    Runs over every country scope: the table predates the detail list.
    """
    return planned_call_count(
        search_count, len(_constants.ENGAGEMENT_MEASURE_GROUPS)
    )


def top_analytics_call_count(search_count: int) -> int:
    """The number of top-analytics calls ``search_count`` searches costs.

    Runs over DETAIL_COUNTRY_SCOPES, the shorter list this table alone uses.
    """
    return (
        search_count
        * len(_constants.DETAIL_COUNTRY_SCOPES)
        * _constants.TOP_ANALYTICS_TYPE_COUNT
    )


def analytics_and_downstream_count(search_count: int) -> int:
    """Analytics plus everything after it.

    Each chain reserves the later ones. Reserving only its own calls would
    let it finish, then leave a later chain short - one table loaded, the
    rest empty.
    """
    return (
        planned_call_count(search_count)
        + engagement_call_count(search_count)
        + top_analytics_call_count(search_count)
    )


def engagement_and_downstream_count(search_count: int) -> int:
    """What the engagement chain still owes the run, top analytics included."""
    return engagement_call_count(search_count) + top_analytics_call_count(
        search_count
    )


def total_run_call_count(search_count: int) -> int:
    """Every call one whole run makes, all three fan-outs included.

    One discovery call, then analytics, engagement and top analytics over
    the same searches.
    """
    return (
        1
        + planned_call_count(search_count)
        + engagement_call_count(search_count)
        + top_analytics_call_count(search_count)
    )


def check_run_budget(search_count: int, logger: logging.Logger) -> int:
    """The whole run's call count, verified against the daily cap.

    Every chain calls this before it fetches anything, and each one checks
    the whole run's cost, not just its own.

    If a chain checked only its own share, the early chains would pass and
    spend their calls. The last one would then fail on a limit the run was
    never going to fit inside. That wastes the quota every day, and the last
    table never gets built.
    """
    total = total_run_call_count(search_count)
    if total > _constants.MAX_DAILY_API_CALLS:
        raise RuntimeError(
            f"A full Meltwater run over {search_count} searches needs "
            f"{total} API calls (1 discovery + "
            f"{planned_call_count(search_count)} analytics + "
            f"{engagement_call_count(search_count)} engagement + "
            f"{top_analytics_call_count(search_count)} top analytics), "
            f"exceeding "
            f"the {_constants.MAX_DAILY_API_CALLS}/day limit. Reduce "
            f"ANALYTICS_SEARCH_IDS in the module's _constants.py."
        )
    logger.info(
        f"Meltwater budget check passed: a full run over {search_count} "
        f"searches needs {total} calls against a "
        f"{_constants.MAX_DAILY_API_CALLS}/day limit"
    )
    return total


def fetch_searches(
    api_key: str, logger: logging.Logger
) -> list[dict[str, Any]]:
    """Every saved search visible to the API token, unpaginated."""
    response = _client.request_with_retries(
        _constants.SEARCHES_ENDPOINT, api_key, {}, logger
    )
    _client.raise_for_status(response, logger, _client.search_management_error)
    body = response.json()
    # ``.get(...)`` only defaults when the key is absent; the API can also
    # return an explicit null, so coalesce that to [] as well.
    searches = body.get("searches") or []
    logger.info(f"Meltwater returned {len(searches)} saved searches")
    return list(searches)


def to_search_records(
    searches: list[dict[str, Any]], logger: logging.Logger
) -> list[dict[str, Any]]:
    """Every saved search, normalized into loadable records.

    Unfiltered: this dataset mirrors the endpoint output.
    """
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()
    records = [
        {
            _constants.ID_COLUMN: str(search.get("id", "")),
            _constants.NAME_COLUMN: str(search.get("name", "")),
            _constants.DATA_COLUMN: search,
            _constants.RETRIEVED_AT_KEY: retrieved_at,
        }
        for search in searches
    ]
    logger.info(f"Normalized {len(records)} saved searches for loading")
    return records


def select_analytics_targets(
    records: list[dict[str, Any]],
    search_ids: tuple[str, ...],
    logger: logging.Logger,
) -> list[dict[str, Any]]:
    """The subset of search records to pull analytics for.

    Configured ids Meltwater no longer returns are warned about and skipped.
    """
    wanted = set(search_ids)
    by_id = {record[_constants.ID_COLUMN]: record for record in records}

    missing = sorted(wanted - by_id.keys())
    if missing:
        logger.warning(
            f"{len(missing)} configured analytics search id(s) are not "
            f"visible to this Meltwater token and will be skipped: "
            f"{', '.join(missing)}"
        )

    targets = [by_id[search_id] for search_id in sorted(wanted & by_id.keys())]
    logger.info(
        f"Pulling analytics for {len(targets)} of {len(wanted)} configured "
        f"searches ({len(records)} visible to the token)"
    )
    return targets


def fetch_search_summaries(
    api_key: str,
    searches: list[dict[str, Any]],
    report_date: str,
    logger: logging.Logger,
) -> tuple[list[dict[str, Any]], int, dict[str, str]]:
    """Analytics summaries for every (search, country scope) on one day.

    One record per combination, holding the whole SummaryResponse under
    ``json_data``. Returns the records, the call count, and the last
    response's rate-limit headers.
    """
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()
    records: list[dict[str, Any]] = []
    calls_made = 0
    # Reserves the later chains too, not just this one's calls.
    total_planned = analytics_and_downstream_count(len(searches))
    last_rate_limits: dict[str, str] = {}

    for search in searches:
        search_id = str(search.get(_constants.ID_COLUMN, ""))
        search_name = str(search.get(_constants.NAME_COLUMN, ""))
        for scope in _constants.COUNTRY_SCOPES:
            if calls_made:
                time.sleep(_constants.MIN_REQUEST_INTERVAL_SECONDS)
            payload, last_rate_limits = _fetch_summary(
                api_key, search_id, report_date, scope, logger
            )
            calls_made += 1
            _client.check_remaining_quota(
                last_rate_limits, total_planned - calls_made, logger
            )
            records.append(
                {
                    _constants.ID_COLUMN: search_id,
                    _constants.NAME_COLUMN: search_name,
                    _constants.COUNTRY_SCOPE_COLUMN: scope,
                    _constants.REPORT_DATE_COLUMN: report_date,
                    _constants.DATA_COLUMN: payload,
                    _constants.RETRIEVED_AT_KEY: retrieved_at,
                }
            )
        logger.info(
            f"Fetched {len(_constants.COUNTRY_SCOPES)} country scopes for "
            f"search {search_id} ({search_name}) on {report_date}"
        )

    logger.info(
        f"Meltwater analytics download completed for {report_date}: "
        f"{len(records)} records, {calls_made} API calls, remaining today: "
        f"{last_rate_limits.get(_client.DAY_REMAINING_HEADER, 'unknown')}"
    )
    return records, calls_made, last_rate_limits


def fetch_engagement_summaries(
    api_key: str,
    searches: list[dict[str, Any]],
    report_date: str,
    logger: logging.Logger,
) -> tuple[list[dict[str, Any]], int, dict[str, str]]:
    """Engagement measures for every (search, country scope) on one day.

    One record per combination holding all 12 measures, reassembled from the
    4 calls the 3-measure cap forces. Returns the records, the call count, and
    the last response's rate-limit headers.
    """
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()
    records: list[dict[str, Any]] = []
    calls_made = 0
    last_rate_limits: dict[str, str] = {}

    for search in searches:
        search_id = str(search.get(_constants.ID_COLUMN, ""))
        for scope in _constants.COUNTRY_SCOPES:
            payload, last_rate_limits, calls_made = _fetch_all_measures(
                api_key,
                search_id,
                report_date,
                scope,
                _MeasureRun(len(searches), calls_made, logger),
            )
            records.append(
                {
                    _constants.ID_COLUMN: search_id,
                    _constants.NAME_COLUMN: str(
                        search.get(_constants.NAME_COLUMN, "")
                    ),
                    _constants.COUNTRY_SCOPE_COLUMN: scope,
                    _constants.REPORT_DATE_COLUMN: report_date,
                    _constants.DATA_COLUMN: payload,
                    _constants.RETRIEVED_AT_KEY: retrieved_at,
                }
            )
        logger.info(
            f"Fetched engagement for search {search_id} on {report_date}: "
            f"{len(_constants.COUNTRY_SCOPES)} country scopes x "
            f"{len(_constants.ENGAGEMENT_MEASURE_GROUPS)} measure groups"
        )

    logger.info(
        f"Meltwater engagement download completed for {report_date}: "
        f"{len(records)} records, {calls_made} API calls, remaining today: "
        f"{last_rate_limits.get(_client.DAY_REMAINING_HEADER, 'unknown')}"
    )
    return records, calls_made, last_rate_limits


def fetch_top_analytics(
    api_key: str,
    searches: list[dict[str, Any]],
    report_date: str,
    logger: logging.Logger,
) -> tuple[list[dict[str, Any]], int, dict[str, str]]:
    """Topics, keyphrases, entities, tags and sources for one day.

    One record per (search, country scope, analytic type). The four GET types
    hold the response exactly as it arrived. The three top_terms types are
    normalized first: the outer ``result`` wrapper is dropped and a
    ``dimension`` field added, so json_data does not match the wire shape for
    those three.

    Returns the records, the call count, and the last response's rate-limit
    headers.
    """
    retrieved_at = timestamp_utils.get_current_time_utc().isoformat()
    records: list[dict[str, Any]] = []
    calls_made = 0
    last_rate_limits: dict[str, str] = {}

    for search in searches:
        search_id = str(search.get(_constants.ID_COLUMN, ""))
        run = _TopRun(
            len(searches),
            calls_made,
            str(search.get(_constants.NAME_COLUMN, "")),
            retrieved_at,
        )
        for scope in _constants.DETAIL_COUNTRY_SCOPES:
            scope_records, last_rate_limits, calls_made = _fetch_scope(
                _TopRequest(api_key, search_id, report_date, scope, logger),
                run._replace(calls_made=calls_made),
            )
            records.extend(scope_records)
        logger.info(
            f"Fetched top analytics for search {search_id} on {report_date}: "
            f"{len(_constants.DETAIL_COUNTRY_SCOPES)} country scopes x "
            f"{_constants.TOP_ANALYTICS_TYPE_COUNT} analytic types"
        )

    logger.info(
        f"Meltwater top-analytics download completed for {report_date}: "
        f"{len(records)} records, {calls_made} API calls, remaining today: "
        f"{last_rate_limits.get(_client.DAY_REMAINING_HEADER, 'unknown')}"
    )
    return records, calls_made, last_rate_limits


class _TopRun(NamedTuple):
    """How many calls have been made so far, plus what every record repeats.

    Bundled into one object to keep the helper's argument count down.
    """

    search_count: int
    calls_made: int
    search_name: str
    retrieved_at: str


class _TopRequest(NamedTuple):
    """One call's target: which search, which day, which market.

    Bundled so each fetcher takes just this plus what it is fetching.
    """

    api_key: str
    search_id: str
    report_date: str
    country_scope: str
    logger: logging.Logger


def _fetch_scope(
    request: _TopRequest, run: _TopRun
) -> tuple[list[dict[str, Any]], dict[str, str], int]:
    """Every breakdown for one (search, scope), one call each.

    Returns the records, the last rate-limit headers, and the running call
    count so the caller can keep charging the quota.
    """
    records: list[dict[str, Any]] = []
    rate_limits: dict[str, str] = {}
    calls_made = run.calls_made
    total_planned = top_analytics_call_count(run.search_count)

    for analytic_type, fetch_one in _TOP_ANALYTIC_FETCHERS:
        if calls_made:
            time.sleep(_constants.MIN_REQUEST_INTERVAL_SECONDS)
        payload, rate_limits = fetch_one(request)
        calls_made += 1
        _client.check_remaining_quota(
            rate_limits, total_planned - calls_made, request.logger
        )
        records.append(
            {
                _constants.ID_COLUMN: request.search_id,
                _constants.NAME_COLUMN: run.search_name,
                _constants.COUNTRY_SCOPE_COLUMN: request.country_scope,
                _constants.REPORT_DATE_COLUMN: request.report_date,
                _constants.ANALYTIC_TYPE_COLUMN: analytic_type,
                _constants.DATA_COLUMN: payload,
                _constants.RETRIEVED_AT_KEY: run.retrieved_at,
            }
        )
    return records, rate_limits, calls_made


def _fetch_top_endpoint(
    endpoint: str, request: _TopRequest
) -> tuple[dict[str, Any], dict[str, str]]:
    """One pre-defined top_* payload plus its rate-limit headers."""
    url = _constants.TOP_ANALYTICS_ENDPOINT_TEMPLATE.format(
        request.search_id, endpoint
    )
    params = _day_window_params(request.report_date, request.country_scope)
    params[_constants.TOP_ANALYTICS_SIZE_PARAM] = _constants.TOP_ANALYTICS_SIZE
    response = _client.request_with_retries(
        url,
        request.api_key,
        params,
        request.logger,
    )
    _client.raise_for_status(response, request.logger, _client.analytics_error)
    payload: dict[str, Any] = response.json()
    return payload, _client.rate_limit_headers(response)


def _fetch_top_terms(
    dimension: str, request: _TopRequest
) -> tuple[dict[str, Any], dict[str, str]]:
    """One top_terms grouping plus its rate-limit headers.

    Unwrapped from ``result`` so it reads like the pre-defined endpoints, and
    stamped with the dimension: analytic_type names the question asked
    (top_publications), not the field that answered it.
    """
    url = _constants.ENGAGEMENT_ENDPOINT_TEMPLATE.format(request.search_id)
    body = _top_terms_body(
        request.report_date, request.country_scope, dimension
    )
    response = _client.request_with_retries(
        url, request.api_key, {}, request.logger, json_body=body
    )
    _client.raise_for_status(response, request.logger, _client.analytics_error)
    result: dict[str, Any] = (
        response.json().get(_constants.ENGAGEMENT_RESULT_KEY) or {}
    )
    return {
        **result,
        _constants.TOP_TERMS_DIMENSION_KEY: dimension,
    }, _client.rate_limit_headers(response)


def _top_terms_body(
    report_date: str, country_scope: str, dimension: str
) -> dict[str, Any]:
    """The POST body for one top_terms grouping.

    Same custom endpoint as engagement, so the window and country filter
    travel in the body rather than the query string.
    """
    start, end = _window_bounds(report_date)
    body: dict[str, Any] = {
        "start": start,
        "end": end,
        "tz": _constants.API_TIMEZONE,
        "analysis": {
            "type": _constants.TOP_TERMS_ANALYSIS_TYPE,
            "dimension": dimension,
            "limit": _constants.TOP_TERMS_LIMIT,
        },
    }
    if country_scope != _constants.ALL_COUNTRIES_SCOPE:
        # The body wants lowercase codes; country_scope is stored uppercase.
        body["countries"] = [country_scope.lower()]
    return body


def _day_window_params(report_date: str, country_scope: str) -> dict[str, Any]:
    """The query string for one day in one market."""
    start, end = _window_bounds(report_date)
    params: dict[str, Any] = {
        "start": start,
        "end": end,
        "tz": _constants.API_TIMEZONE,
    }
    if country_scope != _constants.ALL_COUNTRIES_SCOPE:
        # `country` is declared as a repeatable form parameter in the spec.
        params["country"] = [country_scope]
    return params


# The seven breakdowns, each paired with the function that fetches it.
# Four are GET endpoints and three are top_terms groupings, so the two call
# styles are sorted out here. The fetch loop just walks this list.
_TopFetcher = Callable[[_TopRequest], tuple[dict[str, Any], dict[str, str]]]
_TOP_ANALYTIC_FETCHERS: tuple[tuple[str, _TopFetcher], ...] = (
    *(
        (endpoint, functools.partial(_fetch_top_endpoint, endpoint))
        for endpoint, _ in _constants.TOP_ANALYTICS_ENDPOINTS
    ),
    *(
        (analytic_type, functools.partial(_fetch_top_terms, dimension))
        for analytic_type, dimension in _constants.TOP_TERMS_DIMENSIONS
    ),
)


class _MeasureRun(NamedTuple):
    """Fan-out progress, so the per-scope helper stays inside 5 arguments."""

    search_count: int
    calls_made: int
    logger: logging.Logger


def _fetch_all_measures(
    api_key: str,
    search_id: str,
    report_date: str,
    country_scope: str,
    run: _MeasureRun,
) -> tuple[dict[str, Any], dict[str, str], int]:
    """All 12 measures for one (search, scope), over one call per group.

    Returns the merged payload, the last rate-limit headers, and the running
    call count so the caller can keep charging the quota.
    """
    measures: dict[str, Any] = {}
    document_count: Optional[int] = None
    rate_limits: dict[str, str] = {}
    calls_made = run.calls_made
    # Reserves top analytics too, not just this chain's calls.
    total_planned = engagement_and_downstream_count(run.search_count)

    for group in _constants.ENGAGEMENT_MEASURE_GROUPS:
        if calls_made:
            time.sleep(_constants.MIN_REQUEST_INTERVAL_SECONDS)
        result, rate_limits = _fetch_engagement(
            api_key,
            search_id,
            _engagement_body(report_date, country_scope, group),
            run.logger,
        )
        calls_made += 1
        _client.check_remaining_quota(
            rate_limits, total_planned - calls_made, run.logger
        )
        measures.update(result.get(_constants.ENGAGEMENT_ANALYSIS_KEY) or {})
        document_count = result.get(_constants.DOCUMENT_COUNT_KEY)

    payload = {
        _constants.DOCUMENT_COUNT_KEY: document_count,
        _constants.ENGAGEMENT_ANALYSIS_KEY: measures,
    }
    return payload, rate_limits, calls_made


def _engagement_body(
    report_date: str, country_scope: str, measures: tuple[str, ...]
) -> dict[str, Any]:
    """The POST body for one measure group.

    Unlike the analytics endpoint the window and country filter travel in the
    body rather than the query string.
    """
    start, end = _window_bounds(report_date)
    body: dict[str, Any] = {
        "start": start,
        "end": end,
        "tz": _constants.API_TIMEZONE,
        "analysis": {
            "type": _constants.ENGAGEMENT_ANALYSIS_TYPE,
            "measures": list(measures),
        },
    }
    if country_scope != _constants.ALL_COUNTRIES_SCOPE:
        # The body wants lowercase codes; country_scope is stored uppercase.
        body["countries"] = [country_scope.lower()]
    return body


def _fetch_engagement(
    api_key: str,
    search_id: str,
    body: dict[str, Any],
    logger: logging.Logger,
) -> tuple[dict[str, Any], dict[str, str]]:
    """One engagement result block plus the response's rate-limit headers."""
    url = _constants.ENGAGEMENT_ENDPOINT_TEMPLATE.format(search_id)
    response = _client.request_with_retries(
        url, api_key, {}, logger, json_body=body
    )
    _client.raise_for_status(response, logger, _client.analytics_error)
    payload: dict[str, Any] = response.json()
    result: dict[str, Any] = (
        payload.get(_constants.ENGAGEMENT_RESULT_KEY) or {}
    )
    return result, _client.rate_limit_headers(response)


def _fetch_summary(
    api_key: str,
    search_id: str,
    report_date: str,
    country_scope: str,
    logger: logging.Logger,
) -> tuple[dict[str, Any], dict[str, str]]:
    """One analytics summary payload plus the response's rate-limit headers."""
    start, end = _window_bounds(report_date)
    params: dict[str, Any] = {
        "start": start,
        "end": end,
        "tz": _constants.API_TIMEZONE,
    }
    if country_scope != _constants.ALL_COUNTRIES_SCOPE:
        # `country` is declared as a repeatable form parameter in the spec.
        params["country"] = [country_scope]

    url = _constants.ANALYTICS_ENDPOINT_TEMPLATE.format(search_id)
    response = _client.request_with_retries(url, api_key, params, logger)
    _client.raise_for_status(response, logger, _client.analytics_error)
    payload: dict[str, Any] = response.json()
    return payload, _client.rate_limit_headers(response)


def _window_bounds(report_date: str) -> tuple[str, str]:
    """The analytics start and end timestamps covering one whole day.

    Offset-less: the timezone travels in the separate ``tz`` parameter.
    """
    day = datetime.datetime.strptime(
        report_date, _constants.DATE_FORMAT
    ).date()
    next_day = day + datetime.timedelta(days=1)
    suffix = _constants.API_TIMESTAMP_SUFFIX
    return f"{day.isoformat()}{suffix}", f"{next_day.isoformat()}{suffix}"
