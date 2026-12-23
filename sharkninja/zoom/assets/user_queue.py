"""In this module are user-queue Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

_QUEUES: Final = "queues"
_INCLUDED_FIELD_NAMES: Final = (
    _constants.USER_ID,
    "queue_id",
    "queue_name",
    "cc_queue_id",
    "channel",
    "user_assignment_type",
)
_USER_QUEUES: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "user_queues"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def user_queues_json(
    zoom_resource: _zoom_api.Resource,
    user_ids: list[str],
) -> list[dict[str, Any]]:
    """User queues in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/users/GET/contact_center/users/{userId}/queues`.
    """
    return _common.get_user_details(zoom_resource, user_ids, _QUEUES)


@dagster.asset
def user_queues_csv(
    context: dagster.AssetExecutionContext,
    user_queues_json: list[dict[str, Any]],
) -> io.BytesIO:
    """User queues in a compressed CSV format."""
    return _common.convert_page_to_csv(
        context.log, user_queues_json, _QUEUES, _INCLUDED_FIELD_NAMES
    )


@dagster.asset(compute_kind=constants.S3)
def user_queues_s3(
    s3_resource: s3.S3Resource, user_queues_csv: io.BytesIO
) -> None:
    """User queues in a compressed CSV format in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _USER_QUEUES, user_queues_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[user_queues_s3])
def user_queues_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """User queues in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _USER_QUEUES
    )
