"""Tests for sharkninja.common.constants module."""

import importlib
from unittest import mock

import pytest


def test_new_aws_bucket_raises_when_env_var_missing() -> None:
    """NEW_AWS_BUCKET raises RuntimeError when DAGSTER_AWS_BUCKET is unset."""
    with mock.patch(
        "dagster.EnvVar.get_value",
        return_value=None,
    ):
        with pytest.raises(RuntimeError, match="DAGSTER_AWS_BUCKET"):
            importlib.reload(
                importlib.import_module("sharkninja.common.constants")
            )


def test_new_aws_bucket_raises_when_env_var_empty() -> None:
    """NEW_AWS_BUCKET raises RuntimeError when DAGSTER_AWS_BUCKET is empty."""
    with mock.patch(
        "dagster.EnvVar.get_value",
        return_value="",
    ):
        with pytest.raises(RuntimeError, match="DAGSTER_AWS_BUCKET"):
            importlib.reload(
                importlib.import_module("sharkninja.common.constants")
            )


def test_new_aws_bucket_set_when_env_var_present() -> None:
    """NEW_AWS_BUCKET is set correctly when DAGSTER_AWS_BUCKET has a value."""
    with mock.patch(
        "dagster.EnvVar.get_value",
        return_value="my-test-bucket",
    ):
        mod = importlib.reload(
            importlib.import_module("sharkninja.common.constants")
        )
        assert mod.NEW_AWS_BUCKET == "my-test-bucket"
