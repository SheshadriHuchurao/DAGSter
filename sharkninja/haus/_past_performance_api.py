"""Haus Past Performance API client.

Requests each model's past channel spend and returns; see ``haus.md``.
"""

import dataclasses
import datetime
import logging
from typing import Any, Optional

import requests

from . import _constants, _plans_api

_DAYS_PER_WEEK: int = 7


class EmptyPastPerformanceError(Exception):
    """Haus answered 200 for a model but sent no past performance."""


@dataclasses.dataclass(frozen=True)
class PastPerformance:
    """One run's outcome; models are keyed ``country/product_line``.

    Attributes:
        records: One dict per model that returned data.
        skipped: Models answering 404.
        failed: Failed models, as ``key: reason``.
    """

    records: list[dict[str, Any]]
    skipped: list[str]
    failed: list[str]


def fetch_past_performance(
    token: str,
    today: datetime.date,
    logger: logging.Logger,
) -> PastPerformance:
    """Returns the past performance of every cMMM model Haus serves, in memory.

    One failed model does not stop the others. A 404 model is skipped.

    Args:
        token: Haus Bearer token with the Past Performance scope (from an env var).
        today: The run date; the window covers the last whole weeks Haus has.
        logger: Logger for progress messages.

    Returns:
        The records returned and the models skipped or failed.

    Raises:
        RuntimeError: No model returned past performance, or Haus rejected
            the token.
    """
    start_date, end_date = past_performance_window(today)
    retrieved_at = datetime.datetime.now(datetime.timezone.utc).isoformat()

    records: list[dict[str, Any]] = []
    skipped: list[str] = []
    failed: list[str] = []
    for plan_request in _plans_api.model_requests(start_date, end_date):
        kpi = plan_request.pop("optimized_kpi")
        request_body = {**plan_request, "kpis": [kpi]}
        model = f"{request_body['country']}/{request_body['product_line']}"
        try:
            past_performance = _fetch_model(token, request_body, logger)
        except (requests.RequestException, EmptyPastPerformanceError) as error:
            if _plans_api.is_auth_error(error):
                # Every other model would fail the same way: stop at once.
                raise RuntimeError(
                    f"Haus rejected the token for {model} ({error}); "
                    f"check {_constants.PAST_PERFORMANCE_TOKEN_ENV_VAR} "
                    "and its Past Performance scope"
                ) from error
            logger.error(
                "Haus past performance for %s failed: %s", model, error
            )
            failed.append(f"{model}: {_plans_api.failure_reason(error)}")
            continue
        if past_performance is None:
            skipped.append(model)
            continue
        records.append(
            {
                "country": request_body["country"],
                "product_line": request_body["product_line"],
                "kpi": kpi,
                "request": request_body,
                "past_performance": past_performance,
                _constants.RETRIEVED_AT_KEY: retrieved_at,
            }
        )

    if not records:
        raise RuntimeError(
            "Haus returned no past performance for any model "
            f"({len(skipped)} not serving, {len(failed)} failed: "
            f"{'; '.join(failed[:3])}); "
            "check the token and the request shape"
        )
    logger.info(
        "Fetched %d Haus past performance records for %s to %s",
        len(records),
        start_date,
        end_date,
    )
    if failed:
        # Partial success does not fail the run. Operators need this summary
        # to find the models that failed.
        logger.error(
            "%d Haus past performance record(s) failed and were left out: %s",
            len(failed),
            "; ".join(failed),
        )
    if skipped:
        logger.warning(
            "No serving Haus model for %d of %d models: %s",
            len(skipped),
            len(skipped) + len(records) + len(failed),
            ", ".join(skipped),
        )
    return PastPerformance(records=records, skipped=skipped, failed=failed)


def past_performance_window(
    today: datetime.date,
) -> tuple[datetime.date, datetime.date]:
    """Returns the Monday-to-Sunday window, lagged by the configured weeks."""
    last_sunday = today - datetime.timedelta(days=today.weekday() + 1)
    end_date = last_sunday - datetime.timedelta(
        days=_constants.PAST_PERFORMANCE_LAG_WEEKS * _DAYS_PER_WEEK
    )
    start_date = end_date - datetime.timedelta(
        days=_constants.PAST_PERFORMANCE_WEEKS * _DAYS_PER_WEEK - 1
    )
    return start_date, end_date


def _fetch_model(
    token: str,
    request_body: dict[str, Any],
    logger: logging.Logger,
) -> Optional[dict[str, Any]]:
    """Returns one model's ``data`` object, or None when no model serves it.

    A 404 returns None.

    Raises:
        requests.HTTPError: Haus answered with another error status.
        EmptyPastPerformanceError: Haus answered 200 without data.
    """
    kpi = request_body["kpis"][0]
    response = _plans_api.post_model_request(
        _constants.PAST_PERFORMANCE_ENDPOINT, token, request_body, kpi, logger
    )
    if response is None:
        return None
    payload = response.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or not data:
        # Not the same as a 404: the model claims to serve but sent nothing,
        # so it is reported as a failure rather than dropped unnoticed.
        raise EmptyPastPerformanceError(
            f"Haus returned no past performance for {kpi} "
            f"in {request_body['country']}: {response.text}"
        )
    return data
