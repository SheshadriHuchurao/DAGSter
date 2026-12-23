"""This module is for interacting with the Selling Partner API (SP-API)."""

import enum
import os

import spapi

from sharkninja.amzn_sp import _account_info
from sharkninja.common import enum as sn_enum


class DistributorView(sn_enum.NameEnum):
    """A distributor view."""

    MANUFACTURING = enum.auto()
    SOURCING = enum.auto()


class ProcessingStatus(sn_enum.NameEnum):
    """Processing status of a report or query."""

    CANCELLED = enum.auto()
    DONE = enum.auto()
    FATAL = enum.auto()
    IN_PROGRESS = enum.auto()
    IN_QUEUE = enum.auto()


class DocumentRetrievalError(Exception):
    """Error raised when an API-generated document cannot be retrieved."""


class NotYetAvailableError(DocumentRetrievalError):
    """Error raised when data for the requested date range is not yet available."""


def make_client(account: _account_info.Account) -> spapi.SPAPIClient:
    """Makes a Selling Partner API (SP-API) client."""
    config = spapi.SPAPIConfig(
        client_id=os.environ[f"AMZN_SP_API_CLIENT_ID_{account.app_id}"],
        client_secret=os.environ[
            f"AMZN_SP_API_CLIENT_SECRET_{account.app_id}"
        ],
        refresh_token=os.environ[
            f"AMZN_SP_API_REFRESH_TOKEN_{account.refresh_token_id}"
        ],
        region=account.marketplace.region.name,
    )
    return spapi.SPAPIClient(config)
