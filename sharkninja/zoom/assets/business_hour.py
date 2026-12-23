"""In this module are business-hour Dagster assets.

Business hours are the recurring weekly opening times of a queue or a
flow. Closures, which are the holidays and one-off shutdowns, are a
separate Zoom object and are not part of this data set.

The scope `contact_center:read:list_business_hours:admin` is required,
and is granted. Every attribute name and column type below has been
checked against a real response: the CSV header matches this table's
columns in order, and the endpoint returned no field this module does
not map. `hour_type` is an integer enum -- 1 for the account default, 2
for custom hours -- so its column is `INT`.

The one shape this module does not accept quietly is `hours` arriving as
something other than an object, which raises in `CSVConverter`. A record
using the account default carries `hours` with `hour_type` alone and no
`custom_hours`, which is normal and lands as a null array.
"""

import collections
import io
from typing import Any, Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils
from sharkninja.zoom import _constants, _zoom_api
from sharkninja.zoom.assets import _common

# `hours` is an object, so its children are extracted individually. A
# whole object cannot be a column value: only lists are serialized to
# JSON, so an object would be written as its Python representation.
_HOURS: Final = "hours"
_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("business_hour_id", None),
        ("business_hour_name", None),
        ("timezone", None),
        ("account_default", None),
        ("queues_count", None),
        ("flows_count", None),
        (_HOURS, ["hour_type", "custom_hours"]),
    ]
)
_PRIMARY_KEY: Final = "business_hour_id"
_BUSINESS_HOURS: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "business_hours"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def business_hours_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Contact-center business hours in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/operating-hours/GET/contact_center/business_hours`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/business_hours",
        array_key="business_hours",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return _common.require_records(
        client.get_result_set(request),
        str(_BUSINESS_HOURS.data_set_name),
        (_PRIMARY_KEY,),
    )


@dagster.asset
def business_hours_csv(
    business_hours_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Contact-center business hours in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(business_hours_json)


@dagster.asset(compute_kind=constants.S3)
def business_hours_s3(
    s3_resource: s3.S3Resource, business_hours_csv: io.BytesIO
) -> None:
    """Contact-center business hours in a compressed CSV in S3."""
    utils.upload_to_s3(s3_resource, _BUSINESS_HOURS, business_hours_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[business_hours_s3])
def business_hours_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Contact-center business hours in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _BUSINESS_HOURS
    )
