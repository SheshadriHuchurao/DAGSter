"""In this module are user-skill Dagster assets."""

import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

_SKILLS: Final = "skills"
_INCLUDED_FIELD_NAMES: Final = (
    _constants.USER_ID,
    "skill_id",
    "skill_name",
    "skill_type",
    "max_proficiency_level",
    "user_proficiency_level",
    "skill_category_id",
    "skill_category_name",
)
_USER_SKILLS: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "user_skills"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset
def user_ids(
    user_profiles_json: list[dict[str, Any]],
) -> list[str]:
    """User IDs."""
    return [u[_constants.USER_ID] for u in user_profiles_json]


@dagster.asset(compute_kind=_common.ZOOM_API)
def user_skills_json(
    zoom_resource: _zoom_api.Resource,
    user_ids: list[str],
) -> list[dict[str, Any]]:
    """User skills in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/users/GET/contact_center/users/{userId}/skills`.
    """
    return _common.get_user_details(zoom_resource, user_ids, _SKILLS)


@dagster.asset
def user_skills_csv(
    context: dagster.AssetExecutionContext,
    user_skills_json: list[dict[str, Any]],
) -> io.BytesIO:
    """User skills in a compressed CSV format."""
    return _common.convert_page_to_csv(
        context.log, user_skills_json, _SKILLS, _INCLUDED_FIELD_NAMES
    )


@dagster.asset(compute_kind=constants.S3)
def user_skills_s3(
    s3_resource: s3.S3Resource, user_skills_csv: io.BytesIO
) -> None:
    """User skills in a compressed CSV format in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _USER_SKILLS, user_skills_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[user_skills_s3])
def user_skills_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """User skills in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _USER_SKILLS
    )
