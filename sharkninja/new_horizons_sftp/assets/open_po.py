"""Asset: load the OPEN_PO export from SFTP to Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import sftp

from .. import _constants, _ingest


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=_constants.COMPUTE_KIND,
)
def nh_sftp_open_po_to_snowflake(
    context: dagster.AssetExecutionContext,
    nh_sftp_resource: sftp.Resource,
    new_s3_resource: s3.S3Resource,
    snowflake: SnowflakeResource,
) -> None:
    """OPEN_PO: New Horizons SFTP -> S3 -> NEW_HORIZONS_SFTP.OPEN_PO."""
    _ingest.run(
        context,
        _constants.OPEN_PO,
        nh_sftp_resource,
        new_s3_resource,
        snowflake,
    )
