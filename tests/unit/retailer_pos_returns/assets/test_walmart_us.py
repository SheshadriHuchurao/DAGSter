"""Unit tests for the Walmart US asset."""

import csv
import gzip
import io
import pathlib
from unittest import mock

import dagster
from sharkninja.retailer_pos_returns.assets import _common, walmart_us
from tests.unit.retailer_pos_returns.assets import _helpers


def test_walmart_us_snowflake_copies_compressed_rows(
    tmp_path: pathlib.Path,
) -> None:
    """The asset copies Sheet1 rows with the source filename and Excel row numbers."""
    partition_key = "returns.xlsx"
    file_path = _helpers.create_excel_file(
        tmp_path,
        partition_key,
        {
            "Other": {"ignored": ["not return data"]},
            "Sheet1": {
                "item": ["Widget, blue", 'Returned "open"'],
                "quantity": [2, 3],
            },
        },
    )
    sftp_resource = mock.Mock()
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()

    with (
        dagster.build_asset_context(partition_key=partition_key) as context,
        mock.patch.object(
            _common, "download_file", return_value=file_path
        ) as download_mock,
        mock.patch.object(_common, "copy_partition_to_snowflake") as copy_mock,
    ):
        result = walmart_us.walmart_us_snowflake(
            context, sftp_resource, s3_resource, snowflake_resource
        )

    assert result is None
    download_mock.assert_called_once_with(
        context,
        sftp_resource,
        walmart_us.config.sftp_dir,
        _common.DOWNLOAD_DIR / "walmart_us",
    )
    copy_mock.assert_called_once_with(
        context, s3_resource, snowflake_resource, "walmart_us", mock.ANY
    )
    file_stream = copy_mock.call_args.args[4]
    assert isinstance(file_stream, io.BytesIO)
    assert file_stream.tell() == 0
    rows = list(
        csv.DictReader(
            io.StringIO(gzip.decompress(file_stream.read()).decode())
        )
    )
    assert rows == [
        {
            "_source_row_number": "2",
            "item": "Widget, blue",
            "quantity": "2",
            "_file_name": partition_key,
        },
        {
            "_source_row_number": "3",
            "item": 'Returned "open"',
            "quantity": "3",
            "_file_name": partition_key,
        },
    ]
