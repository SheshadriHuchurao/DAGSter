"""In this module are tests for the module `main`."""

import datetime
import pathlib
from typing import Final
from unittest import mock

import dagster
from sharkninja.common import asset_config, division
from sharkninja.plm import _constants
from sharkninja.plm.assets import main

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_PARTITION_KEY: Final = _constants.PARTITIONS_DEF.get_partition_keys()[1]


def test_plm_local() -> None:
    """Tests the asset `plm_local`."""
    sftp_resource = mock.MagicMock()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    config = asset_config.FileFeedConfig(
        file_path="plm_team/sku_and_battery_relations/test.csv"
    )
    local_path = main.plm_local(context, config, sftp_resource)
    expected_local_path = main._DOWNLOAD_DIR / "test.csv"
    assert local_path == expected_local_path
    sftp_resource.get_client.assert_called_once_with()
    sftp_resource.get_client.return_value.get.assert_called_once_with(
        config.file_path,
        str(local_path),
        max_concurrent_prefetch_requests=64,
    )


def test_plm_in_s3_bucket() -> None:
    """Tests the asset `plm_in_s3_bucket`."""
    s3_resource = mock.MagicMock()
    file_path = pathlib.Path("a/local/file/path")
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    with mock.patch(
        "sharkninja.common.utils.upload_file_to_s3"
    ) as mock_upload:
        main.plm_in_s3_bucket(context, s3_resource, file_path)
    mock_upload.assert_called_once_with(
        s3_resource,
        mock.ANY,
        file_path,
    )
    data_set_def = mock_upload.call_args[0][1]
    assert isinstance(data_set_def, division.UnpartitionedDataSetDef)
    assert data_set_def.path.name == "sku-and-battery-relations.csv.gz"


def test_plm_snowflake_table() -> None:
    """Tests the asset `plm_snowflake_table`."""
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    config = asset_config.FileFeedConfig(
        file_path="plm_team/sku_and_battery_relations/test.csv",
    )
    fixed_time = datetime.datetime(
        2025, 7, 8, 12, 0, tzinfo=datetime.timezone.utc
    )
    with (
        mock.patch(
            "sharkninja.common.snowflake.datetime.datetime"
        ) as mock_datetime,
        mock.patch.object(
            main.sn_snowflake.Client, "create_table_declare_schema"
        ) as mock_create_table,
        mock.patch.object(
            main.sn_snowflake.Client, "_get_column_names"
        ) as mock_get_columns,
    ):
        mock_datetime.now.return_value = fixed_time
        mock_get_columns.return_value = [
            "SKU",
            "BATTERY",
            "LOADED_AT",
            "FILE_NAME",
        ]
        main.plm_snowflake_table(
            context, config, s3_resource, snowflake_resource
        )
    mock_create_table.assert_called_once()
    mock_get_columns.assert_called_once()
    connection = (
        snowflake_resource.get_connection.return_value.__enter__.return_value
    )
    args = connection.execute_string.call_args.args
    assert len(args) == 1
    data_set_def = main._define_data_set(context.partition_key)
    expected_sql = (
        f"COPY INTO {data_set_def.data_set_name} ("
        "sku, battery, loaded_at, file_name)\n"
        "FROM (\n"
        "SELECT $1, $2, '2025-07-08T12:00:00+00:00', 'test.csv'\n"
        "FROM @the_stage)\n"
        f"FILES = ('{data_set_def.path.name}')\n"
        "FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '\"');"
    )
    assert args[0] == expected_sql
