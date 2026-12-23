"""Utility for connecting to Snowflake an alternative way.

This module should not exist. This module exists because the module
`sharkninja.common.snowflake` is not used some places it could and should be.
Refactoring those places is a larger task that is not worth doing at this time.
This module is a temporary solution to avoid duplicating the logic for
connecting to Snowflake.
"""

import base64
import os
import warnings
from typing import Any

from cryptography.hazmat.primitives import serialization

from sharkninja.common import env_id


def get_authentication_arguments() -> dict[str, Any]:
    """Returns authentication arguments for `snowflake.connector.connect`."""
    warnings.warn("Use `sharkninja.common.snowflake`.", DeprecationWarning)
    arguments: dict[str, Any] = {}
    if env_id.environment == env_id.Environment.DEV:
        arguments["private_key_file"] = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
        passphrase = os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        if passphrase:
            arguments["private_key_file_pwd"] = passphrase.encode()
    else:
        raw_private_key = os.getenv("SNOWFLAKE_PRIVATE_KEY")
        passphrase = os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        if raw_private_key and passphrase:
            pem_bytes = base64.b64decode(raw_private_key)
            private_key = serialization.load_pem_private_key(
                pem_bytes, password=passphrase.encode()
            )
            arguments["private_key"] = private_key
    return arguments
