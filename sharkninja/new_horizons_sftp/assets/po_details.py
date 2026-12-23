"""Asset: load the PO_DETAILS export from SFTP to Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import sftp

from .. import _constants, _ingest


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=_constants.COMPUTE_KIND,
)
def nh_sftp_po_details_to_snowflake(
    context: dagster.AssetExecutionContext,
    nh_sftp_resource: sftp.Resource,
    new_s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """PO_DETAILS: SFTP -> S3 -> NEW_HORIZONS_SFTP.NEW_HORIZON_PO_DETAILS_EXPORT."""
    _ingest.run(
        context,
        _constants.PO_DETAILS,
        nh_sftp_resource,
        new_s3_resource,
        snowflake,
    )
