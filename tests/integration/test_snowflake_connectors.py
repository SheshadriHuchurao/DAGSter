"""This module contains tests of Snowflake connectors.

Each test in this module must be run in isolation.
"""

import importlib
import os
from typing import Any, Final

import dlt
import dotenv
import pytest
import snowflake.connector

import dagster

_STAGING_USER: Final = "SVC_DAGSTER_DEV"
_PRODUCTION_USER: Final = "SVC_DAGSTER"


def test_snowflake_dev() -> None:
    """Tests the resource "snowflake" in the development environment."""
    dotenv.load_dotenv()
    user = _get_user_from_snowflake_resource("snowflake")
    _assert_not_service_user(user)


def test_snowflake_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the resource "snowflake" in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    user = _get_user_from_snowflake_resource("snowflake")
    assert user == _STAGING_USER


def test_snowflake_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the resource "snowflake" in the production environment."""
    _set_prod_env_vars(monkeypatch)
    user = _get_user_from_snowflake_resource("snowflake")
    assert user == _PRODUCTION_USER


def test_snowflake_us_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the resource "snowflake_us" in the development environment."""
    dotenv.load_dotenv()
    _set_us_warehouse(monkeypatch)
    user = _get_user_from_snowflake_resource("snowflake_us")
    _assert_not_service_user(user)


def test_snowflake_us_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the resource "snowflake_us" in the production environment."""
    _set_us_warehouse(monkeypatch)
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")
    monkeypatch.setenv("SNOWFLAKE_USER", _PRODUCTION_USER)
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "DATA_LAKE")
    # Set "SVC_DAGSTER_SNOWFLAKE_US_PRIVATE_KEY" and
    # "SVC_DAGSTER_SNOWFLAKE_US_PRIVATE_KEY_PASSPHRASE" outside this file.
    dotenv.load_dotenv()
    monkeypatch.setenv(
        "SNOWFLAKE_US_PRIVATE_KEY",
        os.environ["SVC_DAGSTER_SNOWFLAKE_US_PRIVATE_KEY"],
    )
    monkeypatch.setenv(
        "SNOWFLAKE_US_PRIVATE_KEY_PASSPHRASE",
        os.environ["SVC_DAGSTER_SNOWFLAKE_US_PRIVATE_KEY_PASSPHRASE"],
    )
    user = _get_user_from_snowflake_resource("snowflake_us")
    assert user == _PRODUCTION_USER


def test_sling_snowflake_dev() -> None:
    """Tests the Sling Snowflake resource in the development environment."""
    initialized_resource = _get_initialized_resource("sling")
    # pylint: disable=protected-access
    with initialized_resource._setup_config():
        row_count = initialized_resource.get_row_count_for_table(
            "SNOWFLAKE", "(SELECT 1 WHERE CONTAINS(CURRENT_USER(), 'DAGSTER'))"
        )
    assert row_count == 0


def test_sling_snowflake_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Sling Snowflake resource in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    _assert_sling_snowflake_user_is(_STAGING_USER)


def test_sling_snowflake_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Sling Snowflake resource in the production environment."""
    _set_prod_env_vars(monkeypatch)
    _assert_sling_snowflake_user_is(_PRODUCTION_USER)


def test_dlt_snowflake_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the dlt Snowflake destination in the development environment."""
    dotenv.load_dotenv()
    _set_account_and_warehouse(monkeypatch)
    user = _get_user_logged_into_snowflake_with_dlt()
    _assert_not_service_user(user)


def test_dlt_snowflake_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the dlt Snowflake destination in the staging environment."""
    _set_account_and_warehouse(monkeypatch)
    _set_stg_env_vars(monkeypatch)
    user = _get_user_logged_into_snowflake_with_dlt()
    assert user == _STAGING_USER


def test_dlt_snowflake_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the dlt Snowflake destination in the production environment."""
    _set_account_and_warehouse(monkeypatch)
    _set_prod_env_vars(monkeypatch)
    user = _get_user_logged_into_snowflake_with_dlt()
    assert user == _PRODUCTION_USER


def test_new_horizon_snowflake_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon Snowflake connector in the development environment."""
    dotenv.load_dotenv()
    _set_account_and_warehouse(monkeypatch)
    user = _get_new_horizon_user_logged_into_snowflake()
    _assert_not_service_user(user)


def test_new_horizon_snowflake_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon Snowflake connector in the staging environment."""
    _set_account_and_warehouse(monkeypatch)
    _set_stg_env_vars(monkeypatch)
    user = _get_new_horizon_user_logged_into_snowflake()
    assert user == _STAGING_USER


def test_new_horizon_snowflake_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon Snowflake connector in the production environment."""
    _set_account_and_warehouse(monkeypatch)
    _set_prod_env_vars(monkeypatch)
    user = _get_new_horizon_user_logged_into_snowflake()
    assert user == _PRODUCTION_USER


def test_hootsuite_dev() -> None:
    """Tests the Hootsuite Snowflake connector in the development environment."""
    dotenv.load_dotenv()
    user = _get_user_from_utils_connect_to_snowflake("hootsuite")
    _assert_not_service_user(user)


def test_hootsuite_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Hootsuite Snowflake connector in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    user = _get_user_from_utils_connect_to_snowflake("hootsuite")
    assert user == _STAGING_USER


def test_hootsuite_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Hootsuite Snowflake connector in the production environment."""
    _set_prod_env_vars(monkeypatch)
    user = _get_user_from_utils_connect_to_snowflake("hootsuite")
    assert user == _PRODUCTION_USER


def test_magento_dev() -> None:
    """Tests the Magento Snowflake connector in the development environment."""
    dotenv.load_dotenv()
    user = _get_user_from_utils_connect_to_snowflake("magento")
    _assert_not_service_user(user)


def test_magento_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Magento Snowflake connector in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    user = _get_user_from_utils_connect_to_snowflake("magento")
    assert user == _STAGING_USER


def test_magento_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Magento Snowflake connector in the production environment."""
    _set_prod_env_vars(monkeypatch)
    user = _get_user_from_utils_connect_to_snowflake("magento")
    assert user == _PRODUCTION_USER


def test_domo_dev() -> None:
    """Tests the Domo Snowflake connector in the development environment."""
    dotenv.load_dotenv()
    user = _get_domo_snowflake_user()
    _assert_not_service_user(user)


def test_domo_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Domo Snowflake connector in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    user = _get_domo_snowflake_user()
    assert user == _STAGING_USER


def test_domo_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the Domo Snowflake connector in the production environment."""
    _set_prod_env_vars(monkeypatch)
    user = _get_domo_snowflake_user()
    assert user == _PRODUCTION_USER


def test_new_horizon_monthly_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon monthly Snowflake connector in the development environment."""
    dotenv.load_dotenv()
    _set_account_and_warehouse(monkeypatch)
    monkeypatch.setenv("DAGSTER_SNOWFLAKE_ROLE", "DAGSTER_DEV")
    user = _get_new_horizon_monthly_snowflake_user()
    _assert_not_service_user(user)


def test_new_horizon_monthly_stg(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon monthly Snowflake connector in the staging environment."""
    _set_stg_env_vars(monkeypatch)
    _set_account_and_warehouse(monkeypatch)
    monkeypatch.setenv("DAGSTER_SNOWFLAKE_ROLE", "DAGSTER_DEV")
    user = _get_new_horizon_monthly_snowflake_user()
    assert user == _STAGING_USER


def test_new_horizon_monthly_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the New Horizon monthly Snowflake connector in the production environment."""
    _set_prod_env_vars(monkeypatch)
    _set_account_and_warehouse(monkeypatch)
    monkeypatch.setenv("DAGSTER_SNOWFLAKE_ROLE", "DAGSTER_ADMIN")
    user = _get_new_horizon_monthly_snowflake_user()
    assert user == _PRODUCTION_USER


def _assert_not_service_user(user_name: str) -> None:
    assert user_name not in (_STAGING_USER, _PRODUCTION_USER)
    assert "dagster" not in user_name.lower()


def _set_stg_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "1")
    monkeypatch.setenv("SNOWFLAKE_USER", _STAGING_USER)
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "DATA_LAKE_TEST")
    # Set "SVC_DAGSTER_DEV_SNOWFLAKE_PRIVATE_KEY" and
    # "SVC_DAGSTER_DEV_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE" outside this file.
    dotenv.load_dotenv()
    monkeypatch.setenv(
        "SNOWFLAKE_PRIVATE_KEY",
        os.environ["SVC_DAGSTER_DEV_SNOWFLAKE_PRIVATE_KEY"],
    )
    monkeypatch.setenv(
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE",
        os.environ["SVC_DAGSTER_DEV_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"],
    )


def _set_prod_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")
    monkeypatch.setenv("SNOWFLAKE_USER", _PRODUCTION_USER)
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "DATA_LAKE_TEST")
    # Set "SVC_DAGSTER_SNOWFLAKE_PRIVATE_KEY" and
    # "SVC_DAGSTER_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE" outside this file.
    dotenv.load_dotenv()
    monkeypatch.setenv(
        "SNOWFLAKE_PRIVATE_KEY",
        os.environ["SVC_DAGSTER_SNOWFLAKE_PRIVATE_KEY"],
    )
    monkeypatch.setenv(
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE",
        os.environ["SVC_DAGSTER_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"],
    )


def _get_user_from_snowflake_resource(resource_name: str) -> str:
    initialized_resource = _get_initialized_resource(resource_name)
    with initialized_resource.get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT CURRENT_USER();")
            row = cursor.fetchone()
            return row[0]


def _set_account_and_warehouse(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "sharkninja_eu.eu-west-1")
    monkeypatch.setenv("SNOWFLAKE_WAREHOUSE", "DATA_ENG_XS")


def _set_us_warehouse(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKE_US_WAREHOUSE", "GENERAL_WH_XSMALL")


def _get_user_logged_into_snowflake_with_dlt() -> str:
    # The modules `constants` and `utils` must be imported here, so they pick up
    # the desired values of the environment variables.
    # pylint: disable=import-outside-toplevel
    from sharkninja.common import constants, utils

    # pylint: enable=import-outside-toplevel

    utils.rename_env_vars(constants.DLT_ENV_VAR_MAPPING)
    pipeline = dlt.pipeline(
        pipeline_name="snowflake_connection_test",
        destination="snowflake",
        dataset_name="snowflake_connection_test",
    )
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT CURRENT_USER();")
    assert rows
    return rows[0][0]


def _get_initialized_resource(resource_name: str) -> Any:
    # The module `definitions` must be imported here, so it picks up the desired
    # values of the environment variables.
    # pylint: disable=import-outside-toplevel
    from sharkninja import definitions

    # pylint: enable=import-outside-toplevel

    assert isinstance(definitions.defs.resources, dict)
    # pylint: disable=unsubscriptable-object
    uninitialized_resource = definitions.defs.resources[resource_name]
    # pylint: enable=unsubscriptable-object
    initialized_resource = (
        uninitialized_resource.process_config_and_initialize()
    )
    return initialized_resource


def _assert_sling_snowflake_user_is(user_name: str) -> None:
    initialized_resource = _get_initialized_resource("sling")
    # pylint: disable=protected-access
    with initialized_resource._setup_config():
        row_count = initialized_resource.get_row_count_for_table(
            "SNOWFLAKE",
            f"(SELECT 1 WHERE CURRENT_USER() = '{user_name}')",
        )
    assert row_count == 1


def _get_new_horizon_user_logged_into_snowflake() -> str:
    # The module `new_horizon_utils` must be imported here, so it picks up the desired
    # values of the environment variables.
    # pylint: disable=import-outside-toplevel
    from sharkninja.common import new_horizon_utils

    # pylint: enable=import-outside-toplevel
    df = new_horizon_utils.return_snowflake_data("SELECT CURRENT_USER();")
    return df["current_user()"][0]


def _get_user_from_utils_connect_to_snowflake(domain_name: str) -> str:
    # The module `utils` must be imported here, so it picks up the desired
    # values of the environment variables.
    # pylint: disable=import-outside-toplevel
    utils = importlib.import_module(f"sharkninja.{domain_name}.assets.utils")

    # pylint: enable=import-outside-toplevel
    context = dagster.build_op_context()
    connection = utils.connect_to_snowflake(context)
    return _extract_user(connection)


def _get_domo_snowflake_user() -> str:
    # The module `domo_assets` must be imported here, so it picks up the desired
    # values of the environment variables.
    # pylint: disable=import-outside-toplevel
    from sharkninja.domo.assets import domo_assets

    # pylint: enable=import-outside-toplevel
    connection = domo_assets.get_snowflake_connection()
    return _extract_user(connection)


def _get_new_horizon_monthly_snowflake_user() -> str:
    # The module `utils` must be imported here, so it picks up the desired
    # values of the environment variables.
    # pylint: disable=import-outside-toplevel
    from sharkninja.migrated_new_horizon_monthly import utils

    # pylint: enable=import-outside-toplevel
    # Part of the function `s3_csv_to_snowflake` from the module
    # `sharkninja/migrated_new_horizon_monthly/base.py` is replicated below.
    # pylint: disable=protected-access
    settings = utils._get_settings()
    snowflake_config = utils._get_snowflake_config(settings)
    connection = snowflake.connector.connect(**snowflake_config)
    return _extract_user(connection)


def _extract_user(connection: snowflake.connector.SnowflakeConnection) -> str:
    assert isinstance(connection, snowflake.connector.SnowflakeConnection)
    user = connection.user
    connection.close()
    return user
