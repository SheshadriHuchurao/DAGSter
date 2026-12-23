"""In this module are disposition Dagster assets."""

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
        ("disposition_id", None),
        ("disposition_name", None),
        ("disposition_description", None),
        ("disposition_type", None),
        ("status", None),
        ("queue_count", None),
        ("modified_by", None),
        ("last_modified_time", None),
    ]
)
_PRIMARY_KEY: Final = "disposition_id"
_DISPOSITIONS: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "dispositions"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def dispositions_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Contact-center dispositions in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/dispositions/GET/contact_center/dispositions`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/dispositions",
        array_key="dispositions",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return _common.require_records(
        client.get_result_set(request),
        str(_DISPOSITIONS.data_set_name),
        (_PRIMARY_KEY,),
    )


@dagster.asset
def dispositions_csv(dispositions_json: list[dict[str, Any]]) -> io.BytesIO:
    """Contact-center dispositions in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(dispositions_json)


@dagster.asset(compute_kind=constants.S3)
def dispositions_s3(
    s3_resource: s3.S3Resource, dispositions_csv: io.BytesIO
) -> None:
    """Contact-center dispositions in a compressed CSV in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _DISPOSITIONS, dispositions_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[dispositions_s3])
def dispositions_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Contact-center dispositions in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _DISPOSITIONS
    )
