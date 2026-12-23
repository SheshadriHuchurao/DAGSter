"""In this module are shared constants."""

import os
from typing import Final

import dotenv

from dagster import EnvVar
from sharkninja.common import env_id

BUCKET: Final = "sn-snowflake-eu"
_new_aws_bucket = EnvVar("DAGSTER_AWS_BUCKET").get_value()
if not _new_aws_bucket:
    raise RuntimeError(
        "DAGSTER_AWS_BUCKET environment variable must be set and non-empty"
    )
NEW_AWS_BUCKET: Final = _new_aws_bucket
SFTP_S3_BUCKET: Final = "sftp-us-east-1-007705616933"

DEFAULT_SYMBOL_MAP: Final[dict[str, str]] = {
    "$": "DOLLAR",
    "%": "PERCENT",
    "&": "AND",
    "+": "PLUS",
    "@": "AT",
    "#": "HASH",
}

# Compute Kind
S3: Final = "S3"
SNOWFLAKE: Final = "Snowflake"
SFTP: Final = "SFTP"

# Common calculations
FIVE_MINUTES: Final[int] = 60 * 5
FIFTEEN_MINUTES: Final[int] = 60 * 15

# DLT environment variable nonsense
DLT_PREFIX: Final = "DESTINATION__SNOWFLAKE__CREDENTIALS__"
DLT_ENV_VAR_MAPPING = {
    f"{DLT_PREFIX}DATABASE": "SNOWFLAKE_DATABASE",
    f"{DLT_PREFIX}USERNAME": "SNOWFLAKE_USER",
    f"{DLT_PREFIX}HOST": "SNOWFLAKE_ACCOUNT",
    f"{DLT_PREFIX}WAREHOUSE": "SNOWFLAKE_WAREHOUSE",
}

dotenv.load_dotenv()
if env_id.environment == env_id.Environment.DEV:
    DLT_ENV_VAR_MAPPING[f"{DLT_PREFIX}PRIVATE_KEY_PATH"] = (
        "SNOWFLAKE_PRIVATE_KEY_PATH"
    )
    # Allow the passphrase to be optional in the dev environment.
    if os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"):
        DLT_ENV_VAR_MAPPING[f"{DLT_PREFIX}PRIVATE_KEY_PASSPHRASE"] = (
            "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
        )
else:
    DLT_ENV_VAR_MAPPING[f"{DLT_PREFIX}PRIVATE_KEY"] = "SNOWFLAKE_PRIVATE_KEY"
    DLT_ENV_VAR_MAPPING[f"{DLT_PREFIX}PRIVATE_KEY_PASSPHRASE"] = (
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
    )
