"""Code shared by meltwater_analytics and meltwater_engagement.

Both need the same two things before they call the API: the token, and the
list of searches to pull. Both show - rows, searches, calls made, quota left.
"""

from typing import Any, Callable

import dagster

from .. import _api, _constants


def resolve_api_key() -> str:
    """The Meltwater API token, or a raised error naming the variable.

    Every chain needs it, so the message lives in one place.
    """
    api_key = dagster.EnvVar(_constants.API_KEY_ENV_VAR).get_value()
    if not api_key:
        raise RuntimeError(
            f"{_constants.API_KEY_ENV_VAR} environment variable must be set "
            f"and non-empty. Generate a token in the Meltwater application "
            f"under Account > Meltwater API."
        )
    return api_key


def resolve_targets(
    context: dagster.AssetExecutionContext,
    meltwater_searches: list[dict[str, Any]],
    calls_per_search: int,
) -> tuple[str, list[dict[str, Any]]]:
    """The API token and the searches to fetch, or a raised error.

    ``calls_per_search`` only shapes the error message, so an operator reading
    a failed run sees what that chain actually costs.
    """
    if not _constants.ANALYTICS_SEARCH_IDS:
        raise RuntimeError(
            "ANALYTICS_SEARCH_IDS is empty, so there is nothing to pull. Add "
            "the Meltwater saved-search ids to the module's _constants.py; "
            f"each one costs {calls_per_search} API calls per day here."
        )

    api_key = resolve_api_key()

    targets = _api.select_analytics_targets(
        meltwater_searches,
        _constants.ANALYTICS_SEARCH_IDS,
        context.log,
    )
    if not targets:
        # Without this the run would upsert nothing and report success while
        # the partition kept whatever it already held.
        raise RuntimeError(
            f"None of the {len(_constants.ANALYTICS_SEARCH_IDS)} configured "
            f"ANALYTICS_SEARCH_IDS are visible to this Meltwater token, so "
            f"there is nothing to fetch for {context.partition_key}. The "
            f"searches were probably deleted or renamed in Meltwater, or the "
            f"token lost access to them."
        )
    return api_key, targets


FetchFn = Callable[
    ...,
    tuple[list[dict[str, Any]], int, dict[str, str]],
]


def run_fetch(
    context: dagster.AssetExecutionContext,
    api_key: str,
    targets: list[dict[str, Any]],
    fetch: FetchFn,
) -> list[dict[str, Any]]:
    """Runs one fan-out and attaches its run metadata.

    Both chains report the same figures, including the quota left, so an
    operator can read either asset the same way.
    """
    records, calls_made, rate_limits = fetch(
        api_key=api_key,
        searches=targets,
        report_date=context.partition_key,
        logger=context.log,
    )
    context.add_output_metadata(
        {
            "record_count": len(records),
            "searches_pulled": len(targets),
            "api_calls_made": calls_made,
            "rate_limit_day_remaining": rate_limits.get(
                "RateLimit-Day-Remaining", "unknown"
            ),
        }
    )
    return records
