"""Assets for the Cosmos material cost table."""

import datetime
import io
import pathlib

import dagster_aws.s3
import dagster_snowflake

import dagster
from sharkninja.apac_supply_chain import constants
from sharkninja.apac_supply_chain.resources import utils as apac_utils
from sharkninja.common import division
from sharkninja.common import utils as common_utils


@dagster.asset
def cosmos_material_sharepoint_to_s3(
    context: dagster.AssetExecutionContext,
    s3_resource: dagster_aws.s3.S3Resource,
) -> dagster.MaterializeResult:
    """Cleaned Cosmos material-cost worksheet in S3 as CSV."""
    sharepoint = apac_utils.get_sharepoint_resource(context)
    site = apac_utils.get_sharepoint_site(
        context,
        sharepoint,
        constants.COSMOS_MATERIAL_SHAREPOINT_SITE_NAME,
    )
    folder = (
        site.lists[constants.COSMOS_MATERIAL_SHAREPOINT_LIBRARY_NAME]
        .drive.root.get_by_path(constants.COSMOS_MATERIAL_SHAREPOINT_FOLDER)
        .get()
        .execute_query()
    )
    source_file = next(
        (
            file
            for file in apac_utils.get_sharepoint_files(folder)
            if file.name == constants.COSMOS_MATERIAL_FILE_NAME
        ),
        None,
    )
    if source_file is None:
        raise FileNotFoundError(
            "SharePoint source file was not found: "
            f"{constants.COSMOS_MATERIAL_FILE_NAME}"
        )

    downloaded_file = apac_utils.download_sharepoint_file(source_file)
    dataframe = apac_utils.parse_bytes_to_dataframe(
        downloaded_file.getvalue(), source_file.name, context
    )
    if dataframe.empty:
        raise ValueError(
            f"The first worksheet in {source_file.name} contains no data."
        )

    cleaned_dataframe = apac_utils.clean_dataframe(dataframe, source_file.name)
    date_folder = datetime.date.today().isoformat()
    s3_path = apac_utils.generate_s3_flat_path(
        constants.COSMOS_MATERIAL_S3_BASE_PATH,
        source_file.name,
        date_folder,
    )
    csv_stream = io.BytesIO(
        cleaned_dataframe.to_csv(index=False).encode("utf-8")
    )
    common_utils.upload_to_s3(
        s3_resource,
        _build_material_data_file_def(s3_path),
        csv_stream,
    )
    context.log.info(
        "Uploaded %d Cosmos material-cost rows to S3 path %s",
        len(cleaned_dataframe),
        s3_path,
    )
    return dagster.MaterializeResult(
        metadata={
            "source_file": source_file.name,
            "row_count": len(cleaned_dataframe),
            "s3_path": s3_path,
        }
    )


@dagster.asset(deps=["cosmos_material_sharepoint_to_s3"])
def cosmos_material_s3_to_snowflake(
    context: dagster.AssetExecutionContext,
    s3_resource: dagster_aws.s3.S3Resource,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> dagster.MaterializeResult:
    """Cosmos material-cost table in APAC Snowflake, loaded from S3."""
    date_folder = datetime.date.today().isoformat()
    logger = apac_utils.get_logger("cosmos_material_data_snowflake")
    database = constants.APAC_SNOWFLAKE_DATABASE
    schema = constants.APAC_SNOWFLAKE_SCHEMA
    if not database or not schema:
        raise ValueError(
            "APAC_SNOWFLAKE_DATABASE and APAC_SNOWFLAKE_SCHEMA must be configured."
        )

    with snowflake.get_connection() as connection:
        apac_utils.set_database_and_schema(
            connection,
            logger,
            database,
            schema,
        )
        apac_utils.log_current_db_info(connection, context)

        stage_cursor = connection.cursor()
        try:
            stage_cursor.execute(
                "DROP STAGE IF EXISTS "
                f"{constants.COSMOS_MATERIAL_STAGE_NAME}"
            )
        finally:
            stage_cursor.close()

        apac_utils.create_stage_in_snowflake(
            apac_utils.StageParams(
                logger=logger,
                s3_resource=s3_resource,
                connection=connection,
                stage_name=constants.COSMOS_MATERIAL_STAGE_NAME,
                s3_path=constants.COSMOS_MATERIAL_S3_BASE_PATH,
            )
        )
        apac_utils.create_file_formats(
            apac_utils.FileFormatParams(
                context=context,
                connection=connection,
                parse_format=constants.PARSE_HEADER_FILE_FORMAT,
                skip_format=constants.SKIP_HEADER_FILE_FORMAT,
            )
        )
        load_result = apac_utils.create_single_table_from_date_folder(
            apac_utils.TableParams(
                context=context,
                connection=connection,
                category_name=constants.COSMOS_MATERIAL_TABLE_NAME,
                stage_name=constants.COSMOS_MATERIAL_STAGE_NAME,
                parse_format=constants.PARSE_HEADER_FILE_FORMAT,
                skip_format=constants.SKIP_HEADER_FILE_FORMAT,
                full_s3_path=(
                    f"{constants.COSMOS_MATERIAL_S3_BASE_PATH}/"
                    f"{date_folder}"
                ),
                date_folder=date_folder,
                report_name=constants.COSMOS_MATERIAL_TABLE_NAME.upper(),
            ),
            s3_resource,
            table_name=constants.COSMOS_MATERIAL_TABLE_NAME,
        )

    if load_result["files_loaded"] == 0:
        raise FileNotFoundError(
            "No Cosmos material-cost CSV was found in the current S3 date "
            f"folder: {date_folder}"
        )
    return dagster.MaterializeResult(metadata=load_result)


def _build_material_data_file_def(s3_path: str) -> division.FileDef:
    """The S3 file definition for the common upload helper."""
    file_def = division.FileDef()
    object.__setattr__(file_def, "path", pathlib.PurePosixPath(s3_path))
    object.__setattr__(
        file_def, "extension", constants.COSMOS_MATERIAL_S3_FILE_EXTENSION
    )
    return file_def
