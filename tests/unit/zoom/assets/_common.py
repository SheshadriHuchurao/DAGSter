"""In this module are helper functions for testing Zoom assets."""

import collections
import gzip
import io
from collections.abc import Callable
from typing import Any, NamedTuple, cast
from unittest import mock

import pytest

import dagster
import sharkninja.zoom._constants as zoom_constants
from sharkninja.common import constants
from sharkninja.zoom import _zoom_api as zoom_api
from sharkninja.zoom.assets import _common as zoom_common
from tests.unit import _utils


class PipelineTestRequest(NamedTuple):
    """A pipeline test request.

    Attributes:
        pipeline_function: The pipeline asset function to test.
        endpoint: The Zoom API endpoint.
        array_key: The key for the array in the API response.
        data_set_name: The name of the data set.
        attribute_names: The attribute names for the data set.
        time_parameter_prefix: The time parameter prefix.
        primary_key: The destination table's primary key.
        page_size: The Zoom API request page size.
        start_end_equal: Whether the start and end times should be equal.
    """

    pipeline_function: dagster.AssetsDefinition
    endpoint: str
    array_key: str
    data_set_name: str
    attribute_names: collections.OrderedDict
    time_parameter_prefix: str = ""
    primary_key: tuple[str, ...] | None = None
    page_size: zoom_constants.MaxPageSize = zoom_constants.MaxPageSize.HEAVY
    start_end_equal: bool = False


def test_pipeline_asset(test_request: PipelineTestRequest) -> None:
    """Tests a pipeline asset.

    Args:
        test_request: A pipeline test request.
    """
    context = dagster.build_asset_context(partition_key="2026-02-23")
    pipe_request = zoom_common.PipeRequest(
        context=context,
        zoom_resource=mock.sentinel.zoom_resource,
        s3_resource=mock.sentinel.s3_resource,
        snowflake=mock.sentinel.snowflake_resource,
        endpoint=test_request.endpoint,
        array_key=test_request.array_key,
        time_parameter_prefix=test_request.time_parameter_prefix,
        data_set_name=test_request.data_set_name,
        attribute_names=test_request.attribute_names,
        primary_key=test_request.primary_key,
        page_size=test_request.page_size,
        start_end_equal=test_request.start_end_equal,
    )
    with mock.patch.object(zoom_common, "pipe") as pipe_mock:
        test_request.pipeline_function(
            context,
            pipe_request.zoom_resource,
            pipe_request.s3_resource,
            pipe_request.snowflake,
        )
    pipe_mock.assert_called_once_with(pipe_request)


def test_csv_asset(
    csv_asset: dagster.AssetsDefinition,
    json_input: list[dict[str, Any]],
    expected_decoded_output: str,
) -> None:
    """Tests a CSV asset.

    Args:
        csv_asset: A CSV asset.
        json_input: JSON input for the CSV asset.
        expected_decoded_output: The expected decoded output of the CSV asset.
    """
    io_object = cast(
        io.BytesIO,
        csv_asset(json_input),
    )
    compressed = io_object.read()
    decompressed = gzip.decompress(compressed)
    decoded = decompressed.decode()
    assert decoded == expected_decoded_output


def test_s3_asset(
    s3_asset: dagster.AssetsDefinition,
    key_ending: str,
) -> None:
    """Tests an S3 asset.

    Args:
        s3_asset: An S3 asset.
        key_ending: The end of the key the CSV is uploaded to.
    """
    s3_resource = mock.MagicMock()
    csv_stream = io.BytesIO()
    s3_asset(s3_resource, csv_stream)
    s3_resource.get_client.assert_called_once_with()
    s3_client = s3_resource.get_client.return_value
    args = s3_client.upload_fileobj.call_args.args
    assert args[0] == csv_stream
    assert args[1] == constants.BUCKET
    assert args[2].endswith(key_ending)


def test_table_asset(
    table_asset: dagster.AssetsDefinition,
    data_set_name: str,
) -> None:
    """Tests a configuration data set's table asset.

    The load is the shared loaded-time one rather than a forced one. It
    still appends a snapshot per run, because `gzip.compress` stamps the
    current time into the header, so no two runs upload byte-identical
    files and Snowflake never treats one as already loaded.

    Args:
        table_asset: A table asset.
        data_set_name: The name of the table the asset loads.
    """
    context = dagster.build_asset_context()
    context.log.metadata["job_name"] = "a_job"
    context.log.metadata["op_name"] = "an_op"
    s3_resource = mock.MagicMock()
    snowflake_resource = mock.MagicMock()
    table_asset(context, s3_resource, snowflake_resource)
    extractor = _utils.SQLStatementExtractor.from_mock_db_resource(
        snowflake_resource
    )
    assert extractor.get(0) == (
        "CREATE SCHEMA IF NOT EXISTS zoom;\nUSE SCHEMA zoom;\n"
    )
    assert extractor.get(1).startswith("CREATE STAGE IF NOT EXISTS the_stage")
    assert extractor.get(3).startswith(
        f"CREATE TABLE IF NOT EXISTS {data_set_name}"
    )
    # `get` reads the statement's stream, so it is read once.
    copy_statement = extractor.get(5)
    assert copy_statement.startswith(
        f"COPY INTO {data_set_name}\nFROM @the_stage"
    )
    assert "FORCE" not in copy_statement


def test_json_asset(
    json_asset: Callable,
    records: list[dict[str, Any]],
    expected_request: zoom_api.ResultSetRequest,
    expected_records: list[dict[str, Any]] | None = None,
) -> None:
    """Tests a configuration data set's JSON asset.

    An array key is not derivable from a data set's name, and
    `SerialClient` reads a wrong one as an empty page rather than an
    error, so the request is asserted rather than assumed.

    Args:
        json_asset: A JSON asset.
        records: The records the Zoom API returns.
        expected_request: The request the asset is expected to make.
        expected_records: What the asset is expected to return, when that
            differs from `records`.
    """
    resource = mock.Mock()
    with mock.patch("sharkninja.zoom._zoom_api.SerialClient") as client:
        client.return_value.get_result_set.return_value = records
        returned = cast(list, json_asset(resource))
    client.return_value.get_result_set.assert_called_once_with(
        expected_request
    )
    assert returned == (
        records if expected_records is None else expected_records
    )


def test_json_asset_rejects_an_empty_result_set(
    json_asset: Callable,
) -> None:
    """Tests that a configuration data set rejects an empty result set.

    A configuration endpoint describes state that always exists, so an
    empty page means Zoom misreported. Without this the snapshot would
    append a generation with no rows behind a green run.

    Args:
        json_asset: A JSON asset.
    """
    resource = mock.Mock()
    with mock.patch("sharkninja.zoom._zoom_api.SerialClient") as client:
        client.return_value.get_result_set.return_value = []
        with pytest.raises(RuntimeError, match="no records"):
            json_asset(resource)
