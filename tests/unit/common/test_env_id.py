"""In this module are tests of the module `env_id`."""

import pytest

from sharkninja.common import env_id

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_environment_class() -> None:
    """Tests the class `Environment`."""
    assert env_id.Environment.DEV.value == "dev"
    assert env_id.Environment.PROD.value == "prod"


def test_environment_var() -> None:
    """Tests the variable `environment`."""
    assert env_id.environment == env_id.Environment.DEV


def test_detect_environment_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the function `_detect_environment` for `stg`."""
    monkeypatch.setenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "1")
    assert env_id._detect_environment() == env_id.Environment.STG


def test_detect_environment_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the function `_detect_environment` for `prod`."""
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")
    assert env_id._detect_environment() == env_id.Environment.PROD
