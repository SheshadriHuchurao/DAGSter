"""In this module are user-profile Dagster assets."""

import collections
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        (_constants.USER_ID, None),
        ("display_name", None),
        ("user_email", None),
        ("role_id", None),
        ("role_name", None),
        ("client_integration", None),
        ("status_id", None),
        ("status_name", None),
        ("sub_status_id", None),
        ("sub_status_name", None),
        ("user_access", None),
        ("modified_by", None),
        ("last_modified_time", None),
        ("country_iso_code", None),
        ("region_id", None),
        ("region_name", None),
        (
            "channel_settings",
            [
                "multi_channel_engagements",
                "concurrent_message_capacity",
                "concurrent_email_capacity",
            ],
        ),
        ("package_name", None),
        ("add_ons_plan", None),
    ]
)
_USER_PROFILES: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "user_profiles"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def user_profiles_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """User profiles in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/#tag/users/GET/contact_center/users`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/users",
        array_key="users",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return client.get_result_set(request)


@dagster.asset
def user_profiles_csv(
    user_profiles_json: list[dict[str, Any]],
) -> io.BytesIO:
    """User profiles in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(user_profiles_json)


@dagster.asset(compute_kind=constants.S3)
def user_profiles_s3(
    s3_resource: s3.S3Resource, user_profiles_csv: io.BytesIO
) -> None:
    """User profiles in a compressed CSV format in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _USER_PROFILES, user_profiles_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[user_profiles_s3])
def user_profiles_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """User profiles in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _USER_PROFILES
    )
