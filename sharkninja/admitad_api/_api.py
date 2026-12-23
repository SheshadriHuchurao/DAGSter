"""Admitad API client for OAuth2 authentication and paginated data fetching."""

import json
import logging
import pathlib
import time
from base64 import b64encode
from dataclasses import dataclass
from typing import Any

import requests

from sharkninja.admitad_api import _constants


def get_access_token(client_id: str, client_secret: str) -> str:
    """Obtains an access token using OAuth2 client credentials flow."""
    auth_header = b64encode(f"{client_id}:{client_secret}".encode()).decode()
    response = requests.post(
        _constants.TOKEN_URL,
        headers={
            "Authorization": f"Basic {auth_header}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "scope": _constants.SCOPE,
        },
        timeout=30,
    )
    response.raise_for_status()
    data = response.json()
    token = data.get("access_token")
    if not token:
        raise RuntimeError(f"No access_token in response: {data}")
    return token


@dataclass(frozen=True)
class ActionsFetchConfig:
    """Configuration for fetching the actions report."""

    access_token: str
    campaign_id: str
    start_date: str = ""
    end_date: str = ""


def fetch_actions_report(
    config: ActionsFetchConfig,
    logger: logging.Logger,
    output_dir: pathlib.Path,
) -> pathlib.Path:
    """Fetches all pages of the actions report and saves them as JSON files.

    Args:
        config: API credentials and date range configuration.
        logger: Logger instance for progress messages.
        output_dir: Directory to write JSON page files into.

    Returns:
        The output directory containing the downloaded JSON files.
    """
    output_dir.mkdir(exist_ok=True)
    for existing in output_dir.glob("*.json"):
        existing.unlink()

    offset = 0
    page_count = 0
    total_items = 0

    while True:
        data = _fetch_page(config, offset, logger)

        results = data.get("results", [])
        meta = data.get("_meta", {})
        count = meta.get("count", 0)

        page_count += 1
        total_items += len(results)

        file_path = output_dir / f"actions_page_{page_count}.json"
        with open(file_path, "w", encoding="utf-8") as json_file:
            json.dump(results, json_file, indent=2)
        logger.info(
            "Saved %s with %s actions (total so far: %s / %s)",
            file_path.name,
            len(results),
            total_items,
            count,
        )

        if total_items >= count or not results:
            break

        offset += _constants.PAGE_SIZE
        time.sleep(0.2)

    logger.info(
        "Actions report download completed: %s pages, %s total actions",
        page_count,
        total_items,
    )
    return output_dir


def _fetch_page(
    config: ActionsFetchConfig,
    offset: int,
    logger: logging.Logger,
) -> dict[str, Any]:
    """Fetches a single page from the actions statistics endpoint."""
    url = (
        f"{_constants.API_BASE_URL}"
        f"/advertiser/{config.campaign_id}/statistics/actions/"
    )
    params: dict[str, str | int] = {
        "limit": _constants.PAGE_SIZE,
        "offset": offset,
    }
    if config.start_date:
        params["start_date"] = config.start_date
    if config.end_date:
        params["end_date"] = config.end_date
    headers = {"Authorization": f"Bearer {config.access_token}"}

    logger.info(
        "Fetching actions page: offset=%s, limit=%s",
        offset,
        _constants.PAGE_SIZE,
    )
    response = requests.get(url, headers=headers, params=params, timeout=60)

    if response.status_code == 503:
        logger.warning("Rate limited (503). Waiting 60 seconds.")
        time.sleep(60)
        response = requests.get(
            url, headers=headers, params=params, timeout=60
        )

    response.raise_for_status()
    return response.json()
