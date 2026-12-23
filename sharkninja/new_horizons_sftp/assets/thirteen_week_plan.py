"""Asset: load the 13-week-plan export (zipped, tab-separated) to Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import sftp

from .. import _constants, _ingest


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=_constants.COMPUTE_KIND,
)
def nh_sftp_thirteen_week_plan_to_snowflake(
    context: dagster.AssetExecutionContext,
    nh_sftp_resource: sftp.Resource,
    new_s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """THIRTEEN_WEEK_PLAN: SFTP zip -> S3 -> NEW_HORIZONS_SFTP.THIRTEEN_WEEK_PLAN."""
    _ingest.run(
        context,
        _constants.THIRTEEN_WEEK_PLAN,
        nh_sftp_resource,
        new_s3_resource,
        snowflake,
    )
