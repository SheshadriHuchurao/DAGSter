"""In this module are entities shared across this package."""

import collections
import csv
import datetime
import io
import json
import string
import warnings
from typing import Any, Final, NamedTuple

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import division, partition_utils
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.zoom import _constants, _zoom_api

ENGAGEMENT_ID: Final = "engagement_id"
RECORDING_ID: Final = "recording_id"
CHANNEL: Final = "channel"
CHANNELS: Final = "channels"
SYNCHRONOUS_CHANNELS: Final = (
    "voice",
    "video",
)
DATE: Final = "date"
DAILY_PARTITIONS_DEF: Final = dagster.DailyPartitionsDefinition(
    start_date="2024-07-09"
)

# Compute Kind
ZOOM_API: Final = "Zoom API"

# Time parameter prefixes
END_TIME: Final = "end_time_"
EXIT_TIME: Final = "exit_time_"


# Asset utility functions from ``partition_utils`` are imported directly in
# modules that need them.


class PipeRequest(NamedTuple):
    """A request to pipe data from the Zoom API into a Snowflake table."""

    context: dagster.AssetExecutionContext
    zoom_resource: _zoom_api.Resource
    s3_resource: s3.S3Resource
    snowflake: dagster_snowflake.SnowflakeResource
    endpoint: str
    array_key: str
    data_set_name: str
    attribute_names: collections.OrderedDict
    time_parameter_prefix: str = ""
    primary_key: tuple[str, ...] | None = None
    page_size: _constants.MaxPageSize = _constants.MaxPageSize.HEAVY
    start_end_equal: bool = False


def pipe(request: PipeRequest) -> None:
    """Pipes data from the Zoom API into a Snowflake table."""
    if request.start_end_equal:
        tz_unaware_start = datetime.datetime.fromisoformat(
            request.context.partition_key
        )
        start = tz_unaware_start.replace(tzinfo=datetime.timezone.utc)
        end = start
        a_time_range = _zoom_api.TimeRange(start, end)
    else:
        a_time_range = _zoom_api.TimeRange.for_day(
            request.context.partition_key
        )
    zoom_api_request = _zoom_api.ResultSetRequest(
        endpoint=request.endpoint,
        array_key=request.array_key,
        page_size=request.page_size,
        time_range=a_time_range,
        time_parameter_prefix=request.time_parameter_prefix,
    )
    client = _zoom_api.SerialClient(request.zoom_resource)
    result_set = client.get_result_set(zoom_api_request)
    csv_converter = CSVConverter(request.attribute_names)
    if request.primary_key:
        deduplicated = _deduplicate(result_set, request.primary_key)
        in_csv_format = csv_converter.convert(deduplicated)
    else:
        # It is assumed that the API's responses contain no duplicates if no
        # primary key is provided.
        in_csv_format = csv_converter.convert(result_set)
    data_set_def = define_data_set(request.data_set_name)
    partition_utils.upload_to_s3(
        request.context.partition_key,
        request.s3_resource,
        data_set_def,
        in_csv_format,
    )
    merge(
        request.context, request.s3_resource, request.snowflake, data_set_def
    )


def copy_into_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
) -> None:
    """Copies a file from an S3 bucket into a Snowflake table."""
    warnings.warn("Use `copy_partition_into_table`.", DeprecationWarning)
    partition_def = partition_utils.build_partition_def(
        data_set_def, context.partition_key
    )
    with snowflake_resource.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        snowflake_client.copy_into_table(partition_def)


def copy_into_table_loaded_time(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.UnpartitionedDataSetDef,
) -> None:
    """Copies data into a Snowflake table.

    The table must have the column `_loaded_at`. This method populates
    `_loaded_at` with the current time.
    """
    with snowflake_resource.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.create_table_declare_schema()
        snowflake_client.copy_into_table_loaded_time()


def require_records(
    records: list[dict[str, Any]],
    data_set_name: str,
    primary_key: tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    """Returns a result set, deduplicated, raising if it is empty.

    A configuration endpoint that pages can return one record twice when
    somebody edits the configuration between two page requests, and the
    snapshot load has no merge to absorb that. `primary_key` names the
    field that identifies a record, so the repeat is dropped rather than
    landing twice under one `_loaded_at`.

    A configuration endpoint describes current state that always exists:
    an account has queues, flows and dispositions. An empty result set
    therefore means the Zoom API misreported rather than that the data
    set is empty.

    Without this the run stays green and the snapshot still appends, so
    the newest generation holds no rows. A consumer reading the latest
    snapshot -- the intended way to use a current-state dimension --
    would see nothing, with no failed run to alert on.
    """
    if not records:
        raise RuntimeError(
            f"The Zoom API returned no records for {data_set_name}. A "
            "configuration data set is never legitimately empty, so the "
            "snapshot is not appended."
        )
    if not primary_key:
        return records
    # `_deduplicate` drops a record missing any primary-key field, so
    # the result is checked too: a response whose records all lack the
    # key would otherwise reach the snapshot as no rows at all.
    deduplicated = _deduplicate(records, primary_key)
    if not deduplicated:
        raise RuntimeError(
            f"Every record for {data_set_name} is missing one of "
            f"{primary_key}, so none can be identified."
        )
    return deduplicated


def merge(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake_resource: dagster_snowflake.SnowflakeResource,
    data_set_def: division.PartitionedDataSetDef,
) -> None:
    """Merges data from a file in an S3 bucket into a Snowflake table."""
    partition_utils.merge_partitions_into_table(
        context, s3_resource, snowflake_resource, data_set_def
    )


def define_data_set(data_set_name: str) -> division.PartitionedDataSetDef:
    """Defines a data set within the domain "zoom"."""
    return division.PartitionedDataSetDef(_constants.ZOOM, data_set_name)


class CSVConverter:
    """Converts data from JSON to CSV.

    Method:
        convert
        extract_attribute_values
        convert_to_byte_stream
    """

    _SNOWFLAKE_RESERVED: Final = frozenset({"from", "to"})
    _COLUMN_NAME_TEMPLATE: Final = string.Template("${parent}_${child}")

    def __init__(self, attribute_names: collections.OrderedDict) -> None:
        """Initializes an instance of this class.

        Args:
            attribute_names: API response attribute names.
        """
        self._attribute_names = attribute_names
        self._duplicate_names = self._find_duplicates()
        self._text_stream = io.StringIO()
        column_names = self._construct_column_names()
        self._writer = csv.DictWriter(self._text_stream, column_names)
        self._writer.writeheader()

    def convert(self, json_records: list[dict[str, Any]]) -> io.BytesIO:
        """Converts a data set from JSON to a compressed CSV format."""
        for record in json_records:
            self.extract_attribute_values(record)
        return self.convert_to_byte_stream()

    def extract_attribute_values(self, response_piece: dict[str, Any]) -> None:
        """Extracts attribute values from a piece of an API response."""
        extracted: dict[str, Any] = {}
        for attribute_name, child_names in self._attribute_names.items():
            if not child_names:
                column_name = self._normalize_column_name(attribute_name)
                extracted[column_name] = response_piece.get(attribute_name)
            else:
                lower_level = self._get_parent_attribute(
                    response_piece, attribute_name
                )
                for child_name in child_names:
                    column_name = self._normalize_column_name(
                        attribute_name, child_name
                    )
                    extracted[column_name] = lower_level.get(child_name)
        for column_name, value in extracted.items():
            if isinstance(value, list):
                extracted[column_name] = json.dumps(value)
        self._writer.writerow(extracted)

    def convert_to_byte_stream(self) -> io.BytesIO:
        """Returns the extracted data set in a compressed CSV format."""
        return utils.convert_to_byte_stream(self._text_stream)

    @staticmethod
    def _get_parent_attribute(
        response_piece: dict[str, Any], attribute_name: str
    ) -> dict[str, Any]:
        """Returns an attribute whose children become columns.

        An attribute Zoom does not return raises, and so does one that
        is present but is not an object. Either means the response no
        longer matches the shape this converter was configured with, and
        emptying the children instead would publish a row whose columns
        are all null: the load would succeed, the run would be green,
        and the newest snapshot would be the corrupt one, with the last
        good CSV already overwritten in S3.
        """
        parent = response_piece.get(attribute_name)
        if parent is None:
            raise KeyError(
                f'The attribute "{attribute_name}" is absent, so its '
                "children cannot become columns."
            )
        if not isinstance(parent, dict):
            raise TypeError(
                f'The attribute "{attribute_name}" is a '
                f"{type(parent).__name__} rather than an object, so its "
                "children cannot become columns."
            )
        return parent

    def _construct_column_names(self) -> tuple[str, ...]:
        """Constructs column names."""
        column_names = []
        for attribute_name, child_names in self._attribute_names.items():
            if not child_names:
                column_names.append(
                    self._normalize_column_name(attribute_name)
                )
            else:
                for child_name in child_names:
                    column_names.append(
                        self._normalize_column_name(attribute_name, child_name)
                    )
        return tuple(column_names)

    def _normalize_column_name(
        self, attribute_name: str, child_name: str | None = None
    ) -> str:
        """Normalizes a column name, handling duplicates and reserved words."""
        candidate = attribute_name if child_name is None else child_name
        if child_name is not None and child_name in self._duplicate_names:
            candidate = self._COLUMN_NAME_TEMPLATE.substitute(
                parent=attribute_name, child=child_name
            )
        if candidate in self._SNOWFLAKE_RESERVED:
            candidate = f"{candidate}_"
        return candidate

    def _find_duplicates(self) -> frozenset[str]:
        """Finds duplicates in a collection of API response attribute names."""
        names = []
        for attribute_name, child_names in self._attribute_names.items():
            if not child_names:
                names.append(attribute_name)
            else:
                for child_name in child_names:
                    names.append(child_name)
        counter = collections.Counter(names)
        return frozenset(
            {name for name, count in counter.items() if count > 1}
        )


def get_user_details(
    zoom_resource: _zoom_api.Resource,
    user_ids: list[str],
    details_name: str,
) -> list[dict[str, Any]]:
    """Get details on users."""
    endpoint_template = string.Template(
        f"/contact_center/users/${{identifier}}/{details_name}"
    )
    client = _zoom_api.ParallelClient(
        zoom_resource,
        endpoint_template,
        _constants.USER_ID,
        _constants.RateLimit.MEDIUM,
    )
    return client.get_specific_entity_info(user_ids)


def convert_page_to_csv(
    logger: dagster.DagsterLogManager,
    page: list[dict[str, Any]],
    array_key: str,
    included_field_names: tuple[str, ...],
) -> io.BytesIO:
    """Converts a page of an API response into a compressed CSV format.

    Args:
        logger: A Dagster logger for logging messages.
        page: A page of an API response.
        array_key: The key of the array containing data of interest.
        included_field_names: The names of fields in the array. These
            are used as the column names for the CSV format.
    """
    flattened = []
    for response in page:
        if "code" in response:
            continue
        user_id = response[_constants.USER_ID]
        page_size = response[_constants.PAGE_SIZE]
        total_records = response.get(_constants.TOTAL_RECORDS, 0)
        if total_records > page_size:
            logger.warning(
                "Pagination required for user_id=%s: total_records=%d, page_size=%d",
                user_id,
                total_records,
                page_size,
            )
        collection = response.get(array_key, [])
        assert len(collection) == min(total_records, page_size)
        for item in collection:
            item[_constants.USER_ID] = user_id
            flattened.append(item)
    return utils.convert_to_csv(flattened, included_field_names)


def _deduplicate(
    records: list[dict[str, Any]], primary_key: tuple[str, ...]
) -> list[dict[str, Any]]:
    """Deduplicates a list of records based on a primary key.

    This function also filters out records that are missing the primary key.
    """
    seen_keys = set()
    deduplicated = []
    for record in records:
        try:
            key = tuple(record[k] for k in primary_key)
        except KeyError:
            # If a record is missing a primary key, it is omitted.
            continue
        if key not in seen_keys:
            deduplicated.append(record)
            seen_keys.add(key)
    return deduplicated
