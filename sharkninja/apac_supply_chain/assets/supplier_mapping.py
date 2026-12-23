"""Supplier mapping assets for SFTP ZIP to S3 CSV to Snowflake ingestion."""

import datetime
import pathlib
import tempfile
import zipfile
from typing import Any

import dagster_snowflake
import dotenv
import snowflake.connector.errors as snowflake_errors
from dagster_aws import s3

import dagster
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.resources import utils as apac_utils
from sharkninja.common import constants as common_constants
from sharkninja.common import division, sftp, utils


def get_current_date_folder_sm() -> str:
    """Returns the current date in YYYY-MM-DD format."""
    return datetime.date.today().strftime("%Y-%m-%d")


@dagster.asset
def sm_sftp_to_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    nh_capacity_sftp_resource: sftp.Resource,
) -> None:
    """Supplier mapping data from SFTP ZIP files, stored in S3 as CSV."""
    dotenv.load_dotenv()
    files = _get_sftp_zip_files(nh_capacity_sftp_resource)
    if not files:
        raise FileNotFoundError(
            f"File '{constants.SM_SFTP_FILE_NAME}' was not found in "
            f"SFTP folder '{constants.SM_SFTP_FOLDER}'."
        )

    context.log.info(
        f"Supplier Mapping Report | Found {len(files)} SFTP ZIP file(s)"
    )
    remote_paths = [
        pathlib.Path(constants.SM_SFTP_FOLDER) / file.filename
        for file in files
    ]
    with tempfile.TemporaryDirectory(prefix="supplier_mapping_") as temp_dir:
        local_paths = utils.download_files_from_sftp(
            context,
            remote_paths,
            nh_capacity_sftp_resource,
            pathlib.Path(temp_dir),
        )
        for file, local_path in zip(files, local_paths, strict=True):
            _process_sftp_zip(
                local_path,
                file.filename,
                s3_resource,
                get_current_date_folder_sm(),
                context,
            )


@dagster.asset(deps=["sm_sftp_to_s3"])
def sm_s3_to_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """Supplier mapping CSV data from S3, loaded into Snowflake."""
    dotenv.load_dotenv()
    current_date_folder = get_current_date_folder_sm()
    logger = apac_utils.get_logger()

    with snowflake.get_connection() as connection:
        apac_utils.set_database_and_schema(
            connection,
            logger,
            constants.APAC_SNOWFLAKE_DATABASE,
            constants.APAC_SNOWFLAKE_SCHEMA,
        )
        apac_utils.log_current_db_info(connection, context)

        stage_params = apac_utils.StageParams(
            logger=logger,
            s3_resource=s3_resource,
            connection=connection,
            stage_name=constants.SM_STAGE_NAME,
            s3_path=constants.SM_S3_BASE_PATH,
        )
        file_format_params = apac_utils.FileFormatParams(
            context=context,
            connection=connection,
            parse_format=constants.PARSE_HEADER_FILE_FORMAT,
            skip_format=constants.SKIP_HEADER_FILE_FORMAT,
        )
        if not _setup_snowflake_stage_and_formats(
            stage_params, file_format_params, context
        ):
            raise RuntimeError(
                "Failed to set up supplier mapping Snowflake stage and formats."
            )

        table_params = _build_table_params(
            current_date_folder, context, connection
        )
        if not _load_to_snowflake(table_params, s3_resource, context):
            raise RuntimeError(
                "Failed to load supplier mapping data into Snowflake."
            )


def _get_sftp_zip_files(
    sftp_resource: sftp.Resource,
) -> list[Any]:
    """Returns supplier mapping ZIP files from the configured SFTP folder."""
    return sftp.list_attr(
        apac_utils.get_logger(),
        sftp_resource,
        pathlib.Path(constants.SM_SFTP_FOLDER),
        name_pattern=constants.SM_SFTP_FILE_NAME,
        minimum_age_seconds=constants.SM_SFTP_MINIMUM_AGE,
    )


def _process_sftp_zip(
    zip_path: pathlib.Path,
    zip_name: str,
    s3_resource: s3.S3Resource,
    current_date_folder: str,
    context: dagster.AssetExecutionContext,
) -> None:
    """Converts one supplier mapping ZIP to CSV and uploads it to S3."""
    text_member = _validate_supplier_zip(zip_path, zip_name)
    data_frame = apac_utils.parse_zip_to_dataframe(
        str(zip_path),
        zip_name,
        context,
        csv_read_kwargs={
            "sep": None,
            "engine": "python",
            "encoding": "utf-8-sig",
        },
        member_names={text_member},
    )
    if data_frame.empty:
        raise ValueError(
            f"Supplier mapping archive '{zip_name}' contains no data rows."
        )

    cleaned_data_frame = apac_utils.clean_dataframe(data_frame, zip_name)
    csv_name = f"{pathlib.PurePosixPath(zip_name).stem}.csv"
    csv_path = utils.write_data_frame_to_csv(
        cleaned_data_frame, zip_path.parent / csv_name
    )
    s3_path = apac_utils.generate_s3_path(
        constants.SM_S3_BASE_PATH,
        constants.SM_TABLE_NAME,
        csv_name,
        current_date_folder,
    )
    file_def = division.FileDef()
    object.__setattr__(file_def, "path", pathlib.PurePosixPath(s3_path))
    object.__setattr__(file_def, "extension", "csv")
    utils.upload_file_to_s3(s3_resource, file_def, csv_path)
    context.log.info(
        f"Supplier Mapping Report | Uploaded {zip_name} to "
        f"s3://{common_constants.BUCKET}/{s3_path}"
    )


def _validate_supplier_zip(zip_path: pathlib.Path, zip_name: str) -> str:
    """Returns the sole text member name from a valid supplier archive."""
    try:
        with zipfile.ZipFile(zip_path) as archive:
            text_members = [
                member
                for member in archive.infolist()
                if not member.is_dir()
                and member.filename.lower().endswith(".txt")
            ]
    except zipfile.BadZipFile as error:
        raise ValueError(
            f"Supplier mapping archive '{zip_name}' is not a valid ZIP file."
        ) from error

    if len(text_members) != 1:
        member_names = [member.filename for member in text_members]
        raise ValueError(
            f"Supplier mapping archive '{zip_name}' must contain exactly one "
            f"text file; found {len(text_members)}: {member_names}."
        )
    return text_members[0].filename


def _setup_snowflake_stage_and_formats(
    stage_params: apac_utils.StageParams,
    file_format_params: apac_utils.FileFormatParams,
    context: dagster.AssetExecutionContext,
) -> bool:
    """Creates the supplier mapping Snowflake stage and file formats."""
    try:
        apac_utils.create_stage_in_snowflake(stage_params)
        apac_utils.create_file_formats(file_format_params)
        return True
    except (snowflake_errors.DatabaseError, RuntimeError) as error:
        context.log.error(
            f"Supplier Mapping Report | Error creating stage/formats: {error}",
            exc_info=True,
        )
        return False


def _build_table_params(
    current_date_folder: str,
    context: dagster.AssetExecutionContext,
    connection: Any,
) -> apac_utils.TableParams:
    """Returns parameters for loading the supplier mapping table."""
    full_s3_path = (
        f"{constants.SM_S3_BASE_PATH}/{constants.SM_TABLE_NAME}/"
        f"{current_date_folder}"
    )
    return apac_utils.TableParams(
        context=context,
        connection=connection,
        category_name=constants.SM_TABLE_NAME,
        stage_name=constants.SM_STAGE_NAME,
        parse_format=constants.PARSE_HEADER_FILE_FORMAT,
        skip_format=constants.SKIP_HEADER_FILE_FORMAT,
        full_s3_path=full_s3_path,
        date_folder=current_date_folder,
        report_name="SUPPLIER_MAPPING",
    )


def _load_to_snowflake(
    table_params: apac_utils.TableParams,
    s3_resource: s3.S3Resource,
    context: dagster.AssetExecutionContext,
) -> bool:
    """Loads supplier mapping CSV files from S3 into Snowflake."""
    try:
        apac_utils.create_table_from_all_file(table_params, s3_resource)
        return True
    except RuntimeError as error:
        context.log.error(
            f"Supplier Mapping Report | Error loading data: {error}",
            exc_info=True,
        )
        return False
