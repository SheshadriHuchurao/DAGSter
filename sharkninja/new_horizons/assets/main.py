"""This is the main asset module for New Horizons.

Several of the assets are primarily pass-through assets; for most of the
data files, these assets do nothing. These assets exist to remedy
problems discovered in a handful of the data files. One such asset is
`duplicate_value_removed`.
"""

import pathlib
import re
import zipfile
from typing import Final

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants, dbt, division, env_id, sftp
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.new_horizons import _constants

_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_new_horizons")
_ZIP: Final = ".zip"
_TXT: Final = ".txt"
_TXT_GZ: Final = ".txt.gz"


# To be used in another asset, assets must share names with function
# parameters.
# pylint: disable=redefined-outer-name


@dagster.asset(
    compute_kind=constants.SFTP, partitions_def=_constants.PARTITIONS_DEF
)
def local(
    context: dagster.AssetExecutionContext, sftp_resource: sftp.Resource
) -> pathlib.Path:
    """The raw file on the local file system."""
    _DOWNLOAD_DIR.mkdir(exist_ok=True)
    partition_path = pathlib.Path(context.partition_key)
    remote_path = _constants.BASE_REMOTE_DIR / context.partition_key
    local_path = _DOWNLOAD_DIR / partition_path.name
    sftp_client = sftp_resource.get_client()
    sftp_client.get(
        str(remote_path), str(local_path), max_concurrent_prefetch_requests=64
    )
    return local_path


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def uncompressed(local: pathlib.Path) -> pathlib.Path:
    """The file in an uncompressed TSV format."""
    if local.suffix == _ZIP:
        with zipfile.ZipFile(local) as zip_file:
            zip_file.extractall(local.parent)
        return local.with_suffix(_TXT)
    return local


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def utf_8_encoded(uncompressed: pathlib.Path) -> pathlib.Path:
    """The file encoded in UTF-8."""
    try:
        content = uncompressed.read_text()
    except UnicodeDecodeError:
        content = uncompressed.read_text(encoding="iso-8859-1")
        uncompressed.write_text(content)
    # The file path stays the same.
    return uncompressed


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def quotation_mark_moved(utf_8_encoded: pathlib.Path) -> pathlib.Path:
    """The file having each field's last quotation mark moved to the end."""
    if _zip_name(utf_8_encoded) in (
        _constants.INV_FILE_NAME,
        _constants.POSO_FILE_NAME,
    ):
        content = utf_8_encoded.read_text()
        replaced = re.sub(
            r'(\t")([^\t]+)(")([^"\t\n]+)(\t|\n)', r"\1\2\4\3\5", content
        )
        utf_8_encoded.write_text(replaced)
    return utf_8_encoded


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def duplicate_value_removed(
    quotation_mark_moved: pathlib.Path,
) -> pathlib.Path:
    """The file having a duplicate value removed."""
    cfp = "CRD - FACTORY PLANNING"
    cp = "CRD PULL"
    if _zip_name(quotation_mark_moved) == _constants.POSO_FILE_NAME:
        content = quotation_mark_moved.read_text()
        replaced = content.replace(f"{cfp}\t{cfp}\t{cp}", f"{cfp}\t{cp}")
        quotation_mark_moved.write_text(replaced)
    return quotation_mark_moved


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def smoke_test_rows_removed(
    duplicate_value_removed: pathlib.Path,
) -> pathlib.Path:
    """The file having smoke-test rows removed."""
    if _zip_name(duplicate_value_removed) == _constants.POSO_FILE_NAME:
        content = duplicate_value_removed.read_text()
        replaced = re.sub(
            "^.*SMOKE TEST NOT REAL.*\n?", "", content, flags=re.MULTILINE
        )
        duplicate_value_removed.write_text(replaced)
    return duplicate_value_removed


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def backslash_removed(smoke_test_rows_removed: pathlib.Path) -> pathlib.Path:
    """The file having trailing backslashes removed."""
    content = smoke_test_rows_removed.read_text()
    replaced = content.replace("\\\t", "\t")
    smoke_test_rows_removed.write_text(replaced)
    return smoke_test_rows_removed


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def end_padded(backslash_removed: pathlib.Path) -> pathlib.Path:
    """The file having lines padded at the end with delimiters."""
    if _zip_name(backslash_removed) == _constants.SHIP_TO_FILE_NAME:
        padded_lines = []
        content = backslash_removed.read_text()
        raw_lines = content.splitlines()
        for raw_line in raw_lines:
            tab_count = raw_line.count("\t")
            pad = "\t" * (6 - tab_count)
            padded_line = raw_line + pad
            padded_lines.append(padded_line)
        new_content = "\n".join(padded_lines)
        backslash_removed.write_text(new_content)
    return backslash_removed


@dagster.asset(partitions_def=_constants.PARTITIONS_DEF)
def gzipped(end_padded: pathlib.Path) -> pathlib.Path:
    """The file gzipped."""
    return utils.gzip_file(end_padded)


@dagster.asset(
    compute_kind=constants.S3, partitions_def=_constants.PARTITIONS_DEF
)
def in_s3_bucket(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    gzipped: pathlib.Path,
) -> None:
    """The file in an S3 bucket."""
    data_set_def = _define_data_set(context.partition_key)
    utils.upload_file_to_s3(s3_resource, data_set_def, gzipped)


@dagster.asset(
    compute_kind=constants.SNOWFLAKE,
    partitions_def=_constants.PARTITIONS_DEF,
    deps=[in_s3_bucket],
)
def snowflake_table(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """The file's contents in a Snowflake table."""
    data_set_def = _define_data_set(context.partition_key)
    with snowflake.get_connection() as connection:
        snowflake_client = sn_snowflake.Client(
            context.log, s3_resource, data_set_def, connection
        )
        snowflake_client.set_up()
        snowflake_client.create_table_infer_schema()
        snowflake_client.truncate_table()
        snowflake_client.copy_into_table_loaded_time()


@dagster.asset(
    deps=[snowflake_table],
    automation_condition=dagster.AutomationCondition.eager(),
)
def dbt_refresh_trigger(context: dagster.AssetExecutionContext) -> None:
    """Triggers the DBT refresh job after the Snowflake table is updated."""
    # prod job id: 850745
    # test job id: 684823
    # do nothing job id: 858751
    job_id = (
        "850745" if env_id.environment == env_id.Environment.PROD else "858751"
    )
    dbt.trigger_dbt_job_run(context, job_id)


def _define_data_set(partition_key: str) -> division.UnpartitionedDataSetDef:
    path = pathlib.Path(partition_key)
    if path.parts[0] == _constants.TO_SNOWFLAKE:
        domain_name = _constants.NEW_HORIZONS
    else:
        assert path.parts[0] == _constants.TO_SNOWFLAKE_TEST
        domain_name = _constants.NEW_HORIZONS_TEST
    in_snake_case = utils.to_snake_case(path.stem)
    without_new_horizon = in_snake_case.removeprefix("new_horizon_")
    data_set_name = without_new_horizon.removesuffix("_report")
    return division.UnpartitionedDataSetDef(
        domain_name,
        data_set_name,
        extension=_TXT_GZ,
    )


def _zip_name(file_path: pathlib.Path) -> str:
    return file_path.with_suffix(_ZIP).name
