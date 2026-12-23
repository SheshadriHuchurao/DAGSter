"""Tests for the deprecated alternative Snowflake authentication utility."""

import base64
from unittest import mock

import pytest

from sharkninja.common import alternative_snowflake, env_id


def test_get_authentication_arguments_for_dev_without_passphrase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authentication arguments in development with a key file only."""
    monkeypatch.setattr(env_id, "environment", env_id.Environment.DEV)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", "/keys/snowflake.p8")
    monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", raising=False)

    with pytest.warns(DeprecationWarning, match="common.snowflake"):
        arguments = alternative_snowflake.get_authentication_arguments()

    assert arguments == {"private_key_file": "/keys/snowflake.p8"}


def test_get_authentication_arguments_for_dev_with_passphrase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Authentication arguments in development with an encoded passphrase."""
    monkeypatch.setattr(env_id, "environment", env_id.Environment.DEV)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", "/keys/snowflake.p8")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "secret")

    with pytest.warns(DeprecationWarning):
        arguments = alternative_snowflake.get_authentication_arguments()

    assert arguments == {
        "private_key_file": "/keys/snowflake.p8",
        "private_key_file_pwd": b"secret",
    }


@pytest.mark.parametrize(
    ("private_key", "passphrase"),
    [(None, None), ("encoded-key", None), (None, "secret")],
)
def test_get_authentication_arguments_outside_dev_requires_both_secrets(
    monkeypatch: pytest.MonkeyPatch,
    private_key: str | None,
    passphrase: str | None,
) -> None:
    """Empty authentication arguments when either production secret is absent."""
    monkeypatch.setattr(env_id, "environment", env_id.Environment.PROD)
    if private_key is None:
        monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY", raising=False)
    else:
        monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY", private_key)
    if passphrase is None:
        monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", raising=False)
    else:
        monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", passphrase)

    with (
        pytest.warns(DeprecationWarning),
        mock.patch.object(
            alternative_snowflake.serialization, "load_pem_private_key"
        ) as load_private_key,
    ):
        arguments = alternative_snowflake.get_authentication_arguments()

    assert not arguments
    load_private_key.assert_not_called()


def test_get_authentication_arguments_outside_dev_loads_private_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loaded private-key authentication arguments outside development."""
    pem_bytes = b"private key bytes"
    private_key = mock.sentinel.private_key
    monkeypatch.setattr(env_id, "environment", env_id.Environment.STG)
    monkeypatch.setenv(
        "SNOWFLAKE_PRIVATE_KEY", base64.b64encode(pem_bytes).decode()
    )
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "secret")

    with (
        pytest.warns(DeprecationWarning),
        mock.patch.object(
            alternative_snowflake.serialization,
            "load_pem_private_key",
            return_value=private_key,
        ) as load_private_key,
    ):
        arguments = alternative_snowflake.get_authentication_arguments()

    assert arguments == {"private_key": private_key}
    load_private_key.assert_called_once_with(pem_bytes, password=b"secret")
