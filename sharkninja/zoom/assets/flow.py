"""In this module are flow Dagster assets."""

import collections
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

# Zoom documents `channel_type` too, but marks it deprecated in its
# OpenAPI spec, and it is absent from every record this account returns.
# Its enum (`chat`, `in_app_chat`) is superseded by `channel` and
# `channel_source`, both of which are mapped. It is therefore omitted
# rather than carried as a column that is null in every row. Add it
# here, with a column in `create_table_flows.sql`, only if Zoom
# un-deprecates it and begins returning it.
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("flow_id", None),
        ("flow_name", None),
        ("flow_description", None),
        ("channel", None),
        ("channel_source", None),
        ("status", None),
        ("modified_by", None),
        ("last_modified_time", None),
        ("entry_points", None),
        ("flow_versions", None),
    ]
)
_PRIMARY_KEY: Final = "flow_id"
_FLOWS: Final = division.UnpartitionedDataSetDef(_constants.ZOOM, "flows")

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def flows_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Contact-center flows in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/#tag/flows/GET/contact_center/flows`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/flows",
        array_key="flows",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return _common.require_records(
        client.get_result_set(request),
        str(_FLOWS.data_set_name),
        (_PRIMARY_KEY,),
    )


@dagster.asset
def flows_csv(flows_json: list[dict[str, Any]]) -> io.BytesIO:
    """Contact-center flows in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(flows_json)


@dagster.asset(compute_kind=constants.S3)
def flows_s3(s3_resource: s3.S3Resource, flows_csv: io.BytesIO) -> None:
    """Contact-center flows in a compressed CSV format in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _FLOWS, flows_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[flows_s3])
def flows_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Contact-center flows in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _FLOWS
    )
