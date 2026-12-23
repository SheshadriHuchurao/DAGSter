"""Shared fixtures for the Nubimetrics unit tests."""

import pytest

from sharkninja.nubimetrics import _client, _snowflake


@pytest.fixture(autouse=True)
def _clear_throttle() -> None:
    """A throttle clock that cannot leak between tests.

    Autouse and shared: the clock is process-global, so a test that leaves a
    claimed slot behind would make the next one sleep for no reason.
    """
    _client.throttle.reset()


@pytest.fixture(autouse=True)
def _clear_ddl_guard() -> None:
    """A DDL guard that cannot leak between tests.

    The guard is class-level so the Snowflake assets share it, and the tests
    all use one run id - so without this the first test to run the script would
    hide it from every test after, making assertions depend on collection order.
    """
    _snowflake.Client.forget_ensured_tables()
