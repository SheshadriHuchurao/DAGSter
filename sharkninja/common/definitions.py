"""In this module is an object which contains shared Dagster definitions."""

import base64
import os

from dagster_aws import s3
from dagster_dlt import DagsterDltResource
from dagster_sling import SlingConnectionResource, SlingResource
from dagster_snowflake import SnowflakeResource

from dagster import Definitions, EnvVar
from sharkninja.common import constants, env_id

# This is the old s3 resource on the shared aws account.
# it is not preferred since it is shared with the rest of the company.
_s3_resource = s3.S3Resource(
    region_name="eu-west-2",
    aws_access_key_id=EnvVar("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=EnvVar("AWS_SECRET_ACCESS_KEY"),
)

# This is a new S3 resource for the 007705616933 account. It is preferred since it is controlled by
# the data team and not shared with the rest of the company.
_new_aws_s3_resource = s3.S3Resource(
    region_name="us-east-1",
    aws_access_key_id=EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
    aws_secret_access_key=EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
)
_snowflake_arguments = {
    "account": "sharkninja_eu.eu-west-1",
    "database": EnvVar("SNOWFLAKE_DATABASE"),
    "user": EnvVar("SNOWFLAKE_USER"),
}
if env_id.environment == env_id.Environment.DEV:
    _snowflake_arguments["private_key_path"] = EnvVar(
        "SNOWFLAKE_PRIVATE_KEY_PATH"
    )
    # Allow the passphrase to be optional in the dev environment.
    if os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"):
        _snowflake_arguments["private_key_password"] = EnvVar(
            "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
        )
else:
    _snowflake_arguments["private_key"] = EnvVar("SNOWFLAKE_PRIVATE_KEY")
    _snowflake_arguments["private_key_password"] = EnvVar(
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
    )
if env_id.environment == env_id.Environment.PROD:
    _snowflake_arguments["role"] = "DAGSTER_ADMIN"

_snowflake_us_arguments = {
    "account": "sharkninja.us-east-1",
    "warehouse": EnvVar("SNOWFLAKE_US_WAREHOUSE"),
}
for key in ("database", "user", "role"):
    if key in _snowflake_arguments:
        _snowflake_us_arguments[key] = _snowflake_arguments[key]
if env_id.environment == env_id.Environment.DEV:
    _snowflake_us_arguments["authenticator"] = "externalbrowser"
else:
    _snowflake_us_arguments["private_key"] = EnvVar("SNOWFLAKE_US_PRIVATE_KEY")
    _snowflake_us_arguments["private_key_password"] = EnvVar(
        "SNOWFLAKE_US_PRIVATE_KEY_PASSPHRASE"
    )

_env_s3_path = env_id.path / "dagster-io"

if _private_key := os.getenv("SNOWFLAKE_PRIVATE_KEY"):
    _non_dev_sling_args = {
        "private_key": base64.b64decode(_private_key).decode("utf-8"),
        "private_key_passphrase": EnvVar("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    }
else:
    _non_dev_sling_args = {}
sling_snowflake_additional_arguments = {
    env_id.Environment.DEV.value: {
        "private_key": EnvVar("SNOWFLAKE_PRIVATE_KEY_PATH"),
        "private_key_passphrase": EnvVar("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    },
    env_id.Environment.STG.value: _non_dev_sling_args,
    env_id.Environment.PROD.value: _non_dev_sling_args,
}

sling_resource = SlingResource(
    connections=[
        SlingConnectionResource(  # type: ignore
            name="DGL_SFTP",
            type="sftp",
            host=EnvVar("DGL_SFTP_HOST"),
            port=22,
            user=EnvVar("DGL_SFTP_USER"),
            password=EnvVar("DGL_SFTP_PASSWORD"),
        ),
        SlingConnectionResource(  # type: ignore
            name="SNOWFLAKE",
            type="snowflake",
            account="sharkninja_eu.eu-west-1",
            user=EnvVar("SNOWFLAKE_USER"),
            database=EnvVar("SNOWFLAKE_DATABASE"),
            role=EnvVar("DAGSTER_SNOWFLAKE_ROLE"),
            **sling_snowflake_additional_arguments[env_id.environment.value],
        ),
        SlingConnectionResource(  # type: ignore
            name="AWS_S3",
            type="s3",
            bucket=EnvVar("DAGSTER_AWS_BUCKET"),
            access_key_id=EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
            secret_access_key=EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
            region="us-east-1",
        ),
        SlingConnectionResource(  # type: ignore
            name="SNOWFLAKE_AWS_COPY",
            type="snowflake",
            account="sharkninja_eu.eu-west-1",
            user=EnvVar("SNOWFLAKE_USER"),
            database=EnvVar("SNOWFLAKE_DATABASE"),
            role=EnvVar("DAGSTER_SNOWFLAKE_ROLE"),
            copy_method="AWS",
            aws_bucket=EnvVar("DAGSTER_AWS_BUCKET"),
            aws_access_key_id=EnvVar("DAGSTER_AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=EnvVar("DAGSTER_AWS_SECRET_ACCESS_KEY"),
            **sling_snowflake_additional_arguments[env_id.environment.value],
        ),
    ]
)


defs = Definitions(
    resources={
        "s3_resource": _s3_resource,
        "new_s3_resource": _new_aws_s3_resource,
        "io_manager": s3.S3PickleIOManager(
            s3_resource=_new_aws_s3_resource,
            s3_bucket=constants.NEW_AWS_BUCKET,
            s3_prefix=f"{_env_s3_path}/",
        ),
        "snowflake": SnowflakeResource(**_snowflake_arguments),  # type: ignore
        "snowflake_us": SnowflakeResource(
            **_snowflake_us_arguments  # type: ignore
        ),
        "sling": sling_resource,
        "dlt_resource": DagsterDltResource(),
    }
)
