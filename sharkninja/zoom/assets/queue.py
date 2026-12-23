"""In this module are queue Dagster assets."""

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
        ("queue_id", None),
        ("cc_queue_id", None),
        ("queue_name", None),
        ("agents_count", None),
        ("supervisors_count", None),
        ("channel_types", None),
        ("channel", None),
        ("modified_by", None),
        ("last_modified_time", None),
    ]
)
_PRIMARY_KEY: Final = "cc_queue_id"
_QUEUES: Final = division.UnpartitionedDataSetDef(_constants.ZOOM, "queues")

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def queues_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Contact-center queues in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/#tag/queues/GET/contact_center/queues`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/queues",
        array_key="queues",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return _common.require_records(
        client.get_result_set(request),
        str(_QUEUES.data_set_name),
        (_PRIMARY_KEY,),
    )


@dagster.asset
def queues_csv(queues_json: list[dict[str, Any]]) -> io.BytesIO:
    """Contact-center queues in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(queues_json)


@dagster.asset(compute_kind=constants.S3)
def queues_s3(s3_resource: s3.S3Resource, queues_csv: io.BytesIO) -> None:
    """Contact-center queues in a compressed CSV format in an S3 bucket."""
    utils.upload_to_s3(s3_resource, _QUEUES, queues_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[queues_s3])
def queues_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Contact-center queues in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _QUEUES
    )
