"""Haus Scenario Planner API client.

Requests each model's default cMMM scenario; never logs the token.

See ``haus.md`` for the authentication details.
"""

import dataclasses
import datetime
import logging
from collections.abc import Iterator
from typing import Any, Optional

import requests

from . import _api, _constants

_DAYS_PER_WEEK: int = 7
_AUTH_STATUS_CODES: frozenset[int] = frozenset({401, 403})


class EmptyScenarioError(Exception):
    """Haus answered 200 for a model but sent no scenario."""


@dataclasses.dataclass(frozen=True)
class PlanScenarios:
    """The outcome of one run over every model.

    Attributes:
        records: One dict per model that returned a scenario.
        skipped: ``country/product_line`` of models answering 404.
        failed: ``country/product_line: reason`` of failed models.
    """

    records: list[dict[str, Any]]
    skipped: list[str]
    failed: list[str]


def fetch_plan_scenarios(
    token: str,
    today: datetime.date,
    logger: logging.Logger,
) -> PlanScenarios:
    """Returns the default scenario of every cMMM model Haus serves, in memory.

    One failed model does not stop the others. A 404 model is skipped.

    Args:
        token: Haus Bearer token with the Plans scope (from an env var).
        today: The run date; the plan covers the whole weeks after it.
        logger: Logger for progress messages.

    Returns:
        The scenarios returned and the models skipped or failed.

    Raises:
        RuntimeError: No model returned a scenario.
    """
    start_date, end_date = plan_window(today)
    retrieved_at = datetime.datetime.now(datetime.timezone.utc).isoformat()

    records: list[dict[str, Any]] = []
    skipped: list[str] = []
    failed: list[str] = []
    for request_body in model_requests(start_date, end_date):
        model = f"{request_body['country']}/{request_body['product_line']}"
        try:
            scenario = _fetch_scenario(token, request_body, logger)
        except (requests.RequestException, EmptyScenarioError) as error:
            if is_auth_error(error):
                # Every other model would fail the same way: stop at once.
                raise RuntimeError(
                    f"Haus rejected the token for {model} ({error}); "
                    "check HAUS_PLANS_TOKEN and its Plans scope"
                ) from error
            logger.error("Haus plan scenario for %s failed: %s", model, error)
            failed.append(f"{model}: {failure_reason(error)}")
            continue
        if scenario is None:
            skipped.append(model)
            continue
        records.append(
            {
                "country": request_body["country"],
                "product_line": request_body["product_line"],
                "optimized_kpi": request_body["optimized_kpi"],
                "request": request_body,
                "scenario": scenario,
                _constants.RETRIEVED_AT_KEY: retrieved_at,
            }
        )

    if not records:
        raise RuntimeError(
            "Haus returned no plan scenario for any model "
            f"({len(skipped)} not serving, {len(failed)} failed: "
            f"{'; '.join(failed[:3])}); "
            "check the token and the request shape"
        )
    logger.info(
        "Fetched %d Haus plan scenarios for %s to %s",
        len(records),
        start_date,
        end_date,
    )
    if failed:
        # Partial success does not fail the run. Operators need this summary
        # to find the models that failed.
        logger.error(
            "%d Haus plan scenario(s) failed and were left out: %s",
            len(failed),
            "; ".join(failed),
        )
    if skipped:
        # One line to compare week over week: a model that used to load and
        # now appears here was renamed or retired by Haus.
        logger.warning(
            "No serving Haus model for %d of %d models: %s",
            len(skipped),
            len(skipped) + len(records) + len(failed),
            ", ".join(skipped),
        )
    return PlanScenarios(records=records, skipped=skipped, failed=failed)


def plan_window(today: datetime.date) -> tuple[datetime.date, datetime.date]:
    """Returns the Monday-to-Sunday plan window that starts after ``today``.

    It starts on the first Monday after ``today``, for ``PLAN_WEEKS`` weeks.
    """
    days_to_monday = _DAYS_PER_WEEK - today.weekday()
    start_date = today + datetime.timedelta(days=days_to_monday)
    end_date = start_date + datetime.timedelta(
        days=_constants.PLAN_WEEKS * _DAYS_PER_WEEK - 1
    )
    return start_date, end_date


def model_requests(
    start_date: datetime.date, end_date: datetime.date
) -> Iterator[dict[str, str]]:
    """Yields the default-scenario request body of every country x product line."""
    for country in _constants.PLAN_COUNTRIES:
        suffix = _constants.PLAN_KPI_SUFFIX_BY_COUNTRY.get(country, "")
        for product_line in _constants.PLAN_PRODUCT_LINES:
            line_suffix = (
                "_without_tt_"
                if suffix
                and product_line in _constants.PLAN_KPI_WITHOUT_TT_LINES
                else suffix
            )
            yield {
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "optimized_kpi": f"cmmm_{product_line}_total_sales{line_suffix}",
                "country": country,
                # Always sent: one KPI can identify models for several product lines.
                "product_line": product_line,
            }


def is_auth_error(error: Exception) -> bool:
    """True when Haus answered 401 or 403."""
    return (
        isinstance(error, requests.HTTPError)
        and error.response is not None
        and error.response.status_code in _AUTH_STATUS_CODES
    )


def failure_reason(error: Exception) -> str:
    """Returns the error class, with the HTTP status when Haus sent one."""
    name = type(error).__name__
    if isinstance(error, requests.HTTPError) and error.response is not None:
        return f"{name} {error.response.status_code}"
    return name


def post_model_request(
    url: str,
    token: str,
    request_body: dict[str, Any],
    kpi: str,
    logger: logging.Logger,
) -> Optional[requests.Response]:
    """Sends one model's POST and returns the response, or None on a 404.

    A 404 means no model serves the request. It is logged and skipped.

    Raises:
        requests.HTTPError: Haus answered with another error status.
    """
    response = _api.send_with_retries(
        lambda: requests.post(
            url,
            headers={"Authorization": f"Bearer {token}"},
            json=request_body,
            timeout=_constants.REQUEST_TIMEOUT_SECONDS,
        ),
        url,
        logger,
    )
    if response.status_code == 404:
        logger.warning(
            "No Haus model for %s in %s (404), skipping: %s",
            kpi,
            request_body["country"],
            response.text,
        )
        return None
    if not response.ok:
        # The body names the rejected field, which raise_for_status omits.
        logger.error("Haus rejected %s: %s", request_body, response.text)
    response.raise_for_status()
    return response


def _fetch_scenario(
    token: str,
    request_body: dict[str, str],
    logger: logging.Logger,
) -> Optional[dict[str, Any]]:
    """Returns one scenario's ``data`` object, or None when no model serves it.

    A 404 returns None.

    Raises:
        requests.HTTPError: Haus answered with another error status.
        EmptyScenarioError: Haus answered 200 without a scenario.
    """
    response = post_model_request(
        _constants.PLAN_SCENARIOS_ENDPOINT,
        token,
        request_body,
        request_body["optimized_kpi"],
        logger,
    )
    if response is None:
        return None
    payload = response.json()
    scenario = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(scenario, dict) or not scenario:
        # Not the same as a 404: the model claims to serve but sent nothing,
        # so it is reported as a failure rather than dropped unnoticed.
        raise EmptyScenarioError(
            f"Haus returned no scenario for {request_body['optimized_kpi']} "
            f"in {request_body['country']}: {response.text}"
        )
    return scenario
