"""Tests for the module `partition_utils`."""

import io
from unittest import mock

from sharkninja.common import division, partition_utils


def test_build_partition_def() -> None:
    """Tests `build_partition_def`."""
    domain_name = division.DomainName("gondor")
    ds_def = division.PartitionedDataSetDef(domain_name, "cities")
    part_def = partition_utils.build_partition_def(ds_def, "2024-10-05")
    assert part_def.data_set_def == ds_def
    assert str(part_def.path).endswith("gondor/cities/2024/10/05.csv.gz")


def test_upload_to_s3() -> None:
    """Tests `upload_to_s3`."""
    s3_resource = mock.Mock()
    domain_name = division.DomainName("rohan")
    ds_def = division.PartitionedDataSetDef(domain_name, "horses")
    file_like_object = io.BytesIO()
    partition_utils.upload_to_s3(
        "2024-10-06", s3_resource, ds_def, file_like_object
    )
    assert s3_resource.get_client.called


def test_copy_partitions_into_table() -> None:
    """Tests `copy_partitions_into_table`."""
    # context = dagster.build_asset_context(partition_key="2024-12-01")
    context = mock.Mock()
    context.partition_keys = ["2024-12-01"]
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()
    connection = mock.Mock()
    cm = mock.MagicMock()
    cm.__enter__.return_value = connection
    snowflake_resource.get_connection.return_value = cm
    domain_name = division.DomainName("mordor")
    ds_def = division.PartitionedDataSetDef(domain_name, "orcs")
    with mock.patch(
        "sharkninja.common.partition_utils.sn_snowflake.Client"
    ) as client_cls:
        client = client_cls.return_value
        partition_utils.copy_partitions_into_table(
            context, s3_resource, snowflake_resource, ds_def
        )
        client_cls.assert_called_once_with(
            context.log, s3_resource, ds_def, connection
        )
        client.create_table_declare_schema.assert_called_once_with()
        copied = client.copy_partitions_into_table.call_args[0][0][0]
        assert copied.data_set_def == ds_def
        assert str(copied.path).endswith("mordor/orcs/2024/12/01.csv.gz")


def test_merge_partitions_into_table() -> None:
    """Tests `merge_partitions_into_table`."""
    context = mock.Mock()
    context.partition_keys = ["2025-11-01", "2025-11-02"]
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()
    connection = mock.Mock()
    cm = mock.MagicMock()
    cm.__enter__.return_value = connection
    snowflake_resource.get_connection.return_value = cm
    domain_name = division.DomainName("gondor")
    ds_def = division.PartitionedDataSetDef(domain_name, "soldiers")
    with mock.patch(
        "sharkninja.common.partition_utils.sn_snowflake.Client"
    ) as client_cls:
        client = client_cls.return_value
        partition_utils.merge_partitions_into_table(
            context, s3_resource, snowflake_resource, ds_def
        )
        client_cls.assert_called_once_with(
            context.log, s3_resource, ds_def, connection
        )
        client.create_table_declare_schema.assert_called_once_with()
        merge_call_args = client.merge_partitions_into_table.call_args
        assert merge_call_args is not None
        merged_partitions = merge_call_args[0][0]
        assert len(merged_partitions) == 2
        assert str(merged_partitions[0].path).endswith(
            "gondor/soldiers/2025/11/01.csv.gz"
        )
        assert str(merged_partitions[1].path).endswith(
            "gondor/soldiers/2025/11/02.csv.gz"
        )


def test_build_partition_def_hourly() -> None:
    """Tests `build_partition_def` with an hourly partition."""
    domain_name = division.DomainName("shire")
    ds_def = division.PartitionedDataSetDef(domain_name, "hobbits")
    part_def = partition_utils.build_partition_def(ds_def, "2024-10-05-15:00")
    assert part_def.data_set_def == ds_def
    assert str(part_def.path).endswith("shire/hobbits/2024/10/05/15.csv.gz")


def test_upload_to_s3_hourly() -> None:
    """Tests `upload_to_s3` with an hourly partition."""
    s3_resource = mock.Mock()
    domain_name = division.DomainName("gondor")
    ds_def = division.PartitionedDataSetDef(domain_name, "guards")
    file_like_object = io.BytesIO()
    partition_utils.upload_to_s3(
        "2024-10-06-01:00", s3_resource, ds_def, file_like_object
    )
    assert s3_resource.get_client.called
