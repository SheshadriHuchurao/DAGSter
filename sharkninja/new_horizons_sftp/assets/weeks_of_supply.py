"""Asset: load the Weeks of Supply export (zipped, tab) to Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import sftp

from .. import _constants, _ingest


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=_constants.COMPUTE_KIND,
)
def nh_sftp_weeks_of_supply_to_snowflake(
    context: dagster.AssetExecutionContext,
    nh_sftp_resource: sftp.Resource,
    new_s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """WEEKS_OF_SUPPLY: SFTP zip -> S3 -> NEW_HORIZONS_SFTP.WEEKS_OF_SUPPLY."""
    _ingest.run(
        context,
        _constants.WEEKS_OF_SUPPLY,
        nh_sftp_resource,
        new_s3_resource,
        snowflake,
    )
