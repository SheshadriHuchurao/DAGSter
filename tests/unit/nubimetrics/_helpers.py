"""Helpers shared by the Nubimetrics unit tests.

A module rather than fixtures: ``response`` is a factory the tests call with
different bodies per assertion, which reads better as a function than as a
parametrised fixture.
"""

from typing import Any, Optional
from unittest.mock import MagicMock

import requests
from requests.structures import CaseInsensitiveDict

from sharkninja.nubimetrics import _api, _client, _constants

SITE = _constants.SITES[0]


def site_request(
    budget: Optional[_client.RunBudget] = None,
    logger: Optional[Any] = None,
    seller_id: str = "123",
    headers: Optional[dict[str, str]] = None,
) -> _api.SiteRequest:
    """A SiteRequest for the test market, defaulting what a test ignores.

    Most tests assert on either the budget or the logger and care about
    nothing else in the bundle, so both are the leading arguments and the rest
    default to values no assertion depends on.
    """
    return _api.SiteRequest(
        site=SITE,
        seller_id=seller_id,
        headers={} if headers is None else headers,
        budget=(
            budget
            if budget is not None
            else _client.RunBudget(max_calls=1_000)
        ),
        logger=logger if logger is not None else MagicMock(),
    )


def mock_response(
    status_code: int = 200,
    headers: Optional[dict[str, str]] = None,
    json_body: Any = None,
    raise_on_json: bool = False,
) -> MagicMock:
    """A mock requests.Response with the given status, headers, and body.

    ``headers`` is wrapped in requests' case-insensitive mapping, matching what
    the real client sees - the lookups in _client depend on that behaviour.
    """
    mock = MagicMock(spec=requests.Response)
    mock.status_code = status_code
    mock.headers = CaseInsensitiveDict(headers or {})
    mock.url = _constants.SALES_LISTINGS_ENDPOINT
    mock.text = "" if json_body is None else str(json_body)
    if raise_on_json:
        mock.json.side_effect = ValueError("not json")
    else:
        mock.json.return_value = json_body
    mock.raise_for_status.return_value = None
    return mock
