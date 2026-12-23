"""In this module are system-status Dagster assets.

System statuses are the agent-status definitions. They are the dimension
for the fact table `agent_statuses`, which records status history and
carries `status_id` and `status_name` without a table to join to.

The scope `contact_center:read:list_system_statues:admin` (Zoom spells
"statues") is required, and is granted. Every attribute name and column
type below has been checked against a real response: the CSV header
matches this table's columns in order, and the endpoint returned no
field this module does not map.

Note the array key. The records arrive under `statuses`, not under
`system_statuses`, which is the data set's name everywhere else here.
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

_ATTRIBUTE_NAMES: Final = collections.OrderedDict(
    [
        ("status_id", None),
        ("status_name", None),
        ("status_type", None),
        ("status_category", None),
        ("enable", None),
        ("status_assigned_queues", None),
    ]
)
_PRIMARY_KEY: Final = "status_id"
_SYSTEM_STATUSES: Final = division.UnpartitionedDataSetDef(
    _constants.ZOOM, "system_statuses"
)

# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(compute_kind=_common.ZOOM_API)
def system_statuses_json(
    zoom_resource: _zoom_api.Resource,
) -> list[dict[str, Any]]:
    """Contact-center system statuses in JSON.

    The source Zoom API endpoint is documented at
    `https://developers.zoom.us/docs/api/contact-center/
    #tag/agent-statuses/GET/contact_center/system_statuses`.
    """
    request = _zoom_api.ResultSetRequest(
        endpoint="/contact_center/system_statuses",
        array_key="statuses",
        page_size=_constants.MaxPageSize.MEDIUM,
    )
    client = _zoom_api.SerialClient(zoom_resource)
    return _common.require_records(
        client.get_result_set(request),
        str(_SYSTEM_STATUSES.data_set_name),
        (_PRIMARY_KEY,),
    )


@dagster.asset
def system_statuses_csv(
    system_statuses_json: list[dict[str, Any]],
) -> io.BytesIO:
    """Contact-center system statuses in a compressed CSV format."""
    csv_converter = _common.CSVConverter(_ATTRIBUTE_NAMES)
    return csv_converter.convert(system_statuses_json)


@dagster.asset(compute_kind=constants.S3)
def system_statuses_s3(
    s3_resource: s3.S3Resource, system_statuses_csv: io.BytesIO
) -> None:
    """Contact-center system statuses in a compressed CSV in S3."""
    utils.upload_to_s3(s3_resource, _SYSTEM_STATUSES, system_statuses_csv)


@dagster.asset(compute_kind=constants.SNOWFLAKE, deps=[system_statuses_s3])
def system_statuses_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Contact-center system statuses in a Snowflake table."""
    _common.copy_into_table_loaded_time(
        context, s3_resource, snowflake, _SYSTEM_STATUSES
    )
