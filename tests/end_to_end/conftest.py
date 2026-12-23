"""In this module are fixtures shared across this package."""

import os
from collections.abc import Iterator

import dotenv
import pytest
import snowflake.connector


@pytest.fixture(autouse=True, scope="session")
def load_environment_variables() -> None:
    """Loads environment variables from the file `.env`."""
    dotenv.load_dotenv()


@pytest.fixture(scope="session")
def snowflake_cursor() -> Iterator[snowflake.connector.cursor.SnowflakeCursor]:
    """Yields Snowflake cursor."""
    with snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        private_key_file_pwd=os.environ["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"],
        region="eu-west-1",
        account="SHARKNINJA_EU",
        database=os.environ["SNOWFLAKE_DATABASE"],
    ) as connection:
        with connection.cursor() as cursor:
            yield cursor
