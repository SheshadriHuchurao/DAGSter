"""Unit tests for the module `_account_info`."""

import pytest

from sharkninja.amzn_sp import _account_info
from sharkninja.common import utils


def test_get_account_by_snake_case_name_returns_account() -> None:
    """Ensures an account can be fetched by its snake-case name."""
    account = _account_info.ACCOUNTS[0]
    snake_case_name = utils.to_snake_case(account.name)

    result = _account_info.get_account_by_snake_case_name(snake_case_name)

    assert result == account


def test_get_account_by_snake_case_name_unknown() -> None:
    """Ensures an unknown account name raises `ValueError`."""
    with pytest.raises(ValueError):
        _account_info.get_account_by_snake_case_name("unknown_account")
