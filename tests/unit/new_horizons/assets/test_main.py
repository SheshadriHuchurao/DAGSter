"""In this module are tests for the module `main`."""

import pathlib
import zipfile
from typing import Final, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import constants
from sharkninja.new_horizons import _constants
from sharkninja.new_horizons.assets import main

# It is fine for tests to access protected members.
# pylint: disable=protected-access


_PARTITION_KEY: Final = f"{_constants.TO_SNOWFLAKE}/CHINA_BPA_REPORT.txt"


def test_local() -> None:
    """Tests the asset `local`."""
    sftp_resource = mock.MagicMock()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    local_path = main.local(context, sftp_resource)
    expected_local_path = pathlib.Path(
        "./tmp_new_horizons/CHINA_BPA_REPORT.txt"
    )
    assert local_path == expected_local_path
    expected_remote_path = pathlib.Path(f"/NewHorizons/{_PARTITION_KEY}")
    sftp_resource.get_client.assert_called_once_with()
    sftp_resource.get_client.return_value.get.assert_called_once_with(
        str(expected_remote_path),
        str(local_path),
        max_concurrent_prefetch_requests=64,
    )


def test_uncompressed(tmp_path: pathlib.Path) -> None:
    """Tests the asset `uncompressed`."""
    zip_file_path = tmp_path / "test.zip"
    plain_file_path = tmp_path / "plain"
    plain_file_path.write_text("Hi")
    with zipfile.ZipFile(zip_file_path, "w") as zip_file:
        zip_file.write(plain_file_path)
    unzipped_path = main.uncompressed(zip_file_path)
    assert unzipped_path == zip_file_path.with_suffix(".txt")


@pytest.mark.parametrize(
    "file_name,original,expected_new",
    [
        [
            _constants.INV_FILE_NAME,
            (
                "5813FC200EUUK\tEXTRACTOR WAND\tUKINV004\n"
                '5821FFJ200UK\t"7"" BRISTLES".\tUKINV003\n'
                "5822FFJ200UK\tBRISTLES.\tUKINV003"
            ),
            (
                "5813FC200EUUK\tEXTRACTOR WAND\tUKINV004\n"
                '5821FFJ200UK\t"7"" BRISTLES."\tUKINV003\n'
                "5822FFJ200UK\tBRISTLES.\tUKINV003"
            ),
        ],
        [
            "AnyOther.zip",
            'EP1B2B\t"set+4" Meijer’s\tTatyana Gerasimo',
            'EP1B2B\t"set+4" Meijer’s\tTatyana Gerasimo',
        ],
    ],
)
def test_quotation_mark_moved(
    tmp_path: pathlib.Path, file_name: str, original: str, expected_new: str
) -> None:
    """Tests the asset `quotation_mark_moved`."""
    zip_file_path = tmp_path / file_name
    file_path = zip_file_path.with_suffix(".txt")
    file_path.write_text(original)
    main.quotation_mark_moved(file_path)
    new_contents = file_path.read_text()
    assert new_contents == expected_new


def test_backslash_removed(tmp_path: pathlib.Path) -> None:
    """Tests the asset `backslash_removed`."""
    file_path = tmp_path / "some_data.txt"
    file_path.write_text("1\\\t2")
    main.backslash_removed(file_path)
    new_contents = file_path.read_text()
    assert new_contents == "1\t2"


def test_end_padded(tmp_path: pathlib.Path) -> None:
    """Tests the asset `end_padded`."""
    zip_file_path = tmp_path / _constants.SHIP_TO_FILE_NAME
    file_path = zip_file_path.with_suffix(".txt")
    file_path.write_text("a\tb")
    main.end_padded(file_path)
    new_contents = file_path.read_text()
    assert new_contents == "a\tb\t\t\t\t\t"


def test_gzipped(tmp_path: pathlib.Path) -> None:
    """Tests the asset `gzipped`."""
    uncompressed = tmp_path / "uncompressed.txt"
    uncompressed.write_text("Hi")
    expected = uncompressed.with_suffix(".txt.gz")
    with mock.patch(
        "sharkninja.common.utils.gzip_file", return_value=expected
    ) as mock_gzip:
        gzipped_path = cast(pathlib.Path, main.gzipped(uncompressed))
    mock_gzip.assert_called_once_with(uncompressed)
    assert gzipped_path == expected


def test_in_s3_bucket() -> None:
    """Tests the asset `in_s3_bucket`."""
    s3_resource = mock.MagicMock()
    file_path = pathlib.Path("a/file/path")
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    main.in_s3_bucket(context, s3_resource, file_path)
    s3_client = s3_resource.get_client.return_value
    data_set_def = main._define_data_set(context.partition_key)
    s3_client.upload_file.assert_called_once_with(
        str(file_path),
        constants.BUCKET,
        str(data_set_def.path),
    )


def test_snowflake_table() -> None:
    """Tests the asset `snowflake_table`."""
    s3_res = mock.Mock()
    snowflake_res = mock.MagicMock()
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    with mock.patch("sharkninja.common.snowflake.Client") as mock_client_class:
        main.snowflake_table(context, s3_res, snowflake_res)
    mock_client_class.assert_called_once_with(
        context.log, s3_res, mock.ANY, mock.ANY
    )
    mock_client = mock_client_class.return_value
    mock_client.set_up.assert_called_once_with()
    mock_client.truncate_table.assert_called_once_with()
    mock_client.copy_into_table_loaded_time.assert_called_once_with()


def test_dbt_refresh_trigger() -> None:
    """Tests the asset `dbt_refresh_table`."""
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    with mock.patch("requests.post") as mock_requests_post, mock.patch(
        "dagster.EnvVar"
    ) as mock_envvar:
        main.dbt_refresh_trigger(context)
    mock_requests_post.assert_called_once()
    mock_envvar.assert_called_once()
