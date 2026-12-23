"""Dagster assets for loading Verint survey data into Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

from dagster import AssetExecutionContext, EnvVar, asset

from .. import _constants

CREATE_VERINT_TABLE = """
CREATE OR REPLACE TABLE {table_name} (
    "Record ID" VARCHAR(16777216),
    "Overall (Q1)" VARCHAR(16777216),
    "Ease (Q2)" VARCHAR(16777216),
    "Difficulties (Q3)" VARCHAR(16777216),
    "Specific Feedback (Q4)" VARCHAR(16777216),
    "OE Feedback (Q5)" VARCHAR(16777216),
    "Recommend (Q6)" VARCHAR(16777216),
    "12 (Q13_1)" VARCHAR(16777216),
    "Order Number (Q14_1)" VARCHAR(16777216),
    "11 (Q15_1)" VARCHAR(16777216),
    "11 (Q15_2)" VARCHAR(16777216),
    "Phone (Q16_1)" VARCHAR(16777216),
    "Email (Q17_1)" VARCHAR(16777216),
    "ContentSquare (Q18_1)" VARCHAR(16777216),
    "Win-Opp (Q20)" VARCHAR(16777216),
    "Feedback Reason (Q21_1)" VARCHAR(16777216),
    "Concatenate OE-OrderNo_Score_FBReason (Q22)" VARCHAR(16777216),
    "Survey (Q23)" VARCHAR(16777216),
    "deviceType (Q24_1)" VARCHAR(16777216),
    "Deployment_Type (Q25)" VARCHAR(16777216),
    "Survey (Q26)" VARCHAR(16777216),
    "sdkVersion (Q27_1)" VARCHAR(16777216),
    "siteKey (Q28_1)" VARCHAR(16777216),
    "container (Q29_1)" VARCHAR(16777216),
    "configDate (Q30_1)" VARCHAR(16777216),
    "clientDate (Q31_1)" VARCHAR(16777216),
    "url (Q32_1)" VARCHAR(16777216),
    "referrer (Q33_1)" VARCHAR(16777216),
    "initialReferrer (Q34_1)" VARCHAR(16777216),
    "userAgent (Q35_1)" VARCHAR(16777216),
    "visitorId (Q36_1)" VARCHAR(16777216),
    "pagename (Q37_1)" VARCHAR(16777216),
    "pageId (Q38_1)" VARCHAR(16777216),
    "pageViews (Q39_1)" VARCHAR(16777216),
    "screenWidth (Q40_1)" VARCHAR(16777216),
    "screenHeight (Q41_1)" VARCHAR(16777216),
    "viewportWidth (Q42_1)" VARCHAR(16777216),
    "viewportHeight (Q43_1)" VARCHAR(16777216),
    "dpr (Q44_1)" VARCHAR(16777216),
    "Google Analytics (Q45_1)" VARCHAR(16777216),
    "deploymentType (Q46_1)" VARCHAR(16777216),
    "Deployment_Type (Q47)" VARCHAR(16777216),
    "Campaign ID" VARCHAR(16777216),
    "Campaign Name" VARCHAR(16777216),
    "Campaign Type" VARCHAR(16777216),
    "Started" VARCHAR(16777216),
    "Completed" VARCHAR(16777216),
    "Branched Out" VARCHAR(16777216),
    "Over Quota" VARCHAR(16777216),
    "Last Modified" VARCHAR(16777216),
    "Campaign Status" VARCHAR(16777216),
    "Culture" VARCHAR(16777216),
    "Last Page" VARCHAR(16777216),
    "Response Source" VARCHAR(16777216),
    "Source Type" VARCHAR(16777216),
    "Task ID" VARCHAR(16777216),
    "Occurrence" VARCHAR(16777216),
    "Referring URL" VARCHAR(16777216),
    "Web Browser's User Agent" VARCHAR(16777216),
    "Respondent's IP Address" VARCHAR(16777216),
    "Respondent's Hostname" VARCHAR(16777216),
    "Key 1" VARCHAR(16777216),
    "Key 2" VARCHAR(16777216),
    "Key 3" VARCHAR(16777216),
    "Channel" VARCHAR(16777216),
    "Device Type" VARCHAR(16777216),
    "Device Maker" VARCHAR(16777216),
    "Device Name" VARCHAR(16777216),
    "Operating System Name" VARCHAR(16777216),
    "OS Version" VARCHAR(16777216),
    "Pointing Method" VARCHAR(16777216),
    "Browser Maker" VARCHAR(16777216),
    "Browser Family" VARCHAR(16777216),
    "Browser Version" VARCHAR(16777216),
    "City" VARCHAR(16777216),
    "State/Province" VARCHAR(16777216),
    "ZIP/Postal Code" VARCHAR(16777216),
    "Country" VARCHAR(16777216),
    "Latitude" VARCHAR(16777216),
    "Longitude" VARCHAR(16777216),
    "Data Source" VARCHAR(16777216),
    _loaded_at TIMESTAMP_TZ,
    file_name VARCHAR(16777216)
)
"""

CREATE_STAGE = """
CREATE OR REPLACE STAGE verint_stage
    URL = 's3://{bucket}/{prefix}'
    CREDENTIALS = (
        AWS_KEY_ID = '{aws_key_id}'
        AWS_SECRET_KEY = '{aws_secret_key}'
    )
"""

COPY_INTO_TABLE = """
COPY INTO {table_name}
    FROM @verint_stage
    FILE_FORMAT = (
        TYPE=CSV,
        PARSE_HEADER=TRUE,
        FIELD_DELIMITER=',',
        TRIM_SPACE=TRUE,
        FIELD_OPTIONALLY_ENCLOSED_BY='"',
        EMPTY_FIELD_AS_NULL=TRUE,
        SKIP_BLANK_LINES=TRUE,
        REPLACE_INVALID_CHARACTERS=TRUE,
        DATE_FORMAT=AUTO,
        TIME_FORMAT=AUTO,
        TIMESTAMP_FORMAT=AUTO,
        ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE,
        ESCAPE_UNENCLOSED_FIELD=NONE
    )
    MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE
    INCLUDE_METADATA = (
        file_name = METADATA$FILENAME,
        _loaded_at = METADATA$FILE_LAST_MODIFIED
    )
"""


def create_table(cursor) -> None:
    """Create the Verint table in Snowflake."""
    cursor.execute(
        CREATE_VERINT_TABLE.format(table_name=_constants.TABLE_NAME)
    )


def create_stage(cursor, aws_key: str, aws_secret: str) -> None:
    """Create the Snowflake stage used for loading."""
    cursor.execute(
        CREATE_STAGE.format(
            bucket=_constants.S3_BUCKET,
            prefix=_constants.S3_PREFIX,
            aws_key_id=aws_key,
            aws_secret_key=aws_secret,
        )
    )


def copy_into_table(cursor) -> None:
    """Load data from the stage into the table."""
    cursor.execute(COPY_INTO_TABLE.format(table_name=_constants.TABLE_NAME))


@asset(group_name=_constants.GROUP_NAME)
def verint_pipeline(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> None:
    """Load Verint survey response CSVs from S3 into Snowflake."""
    with snowflake.get_connection() as conn:
        cursor = conn.cursor()
        database = EnvVar("SNOWFLAKE_DATABASE").get_value()
        schema = _constants.GROUP_NAME

        cursor.execute(f"USE DATABASE {database}")
        cursor.execute("CREATE SCHEMA IF NOT EXISTS " f"{schema}")
        cursor.execute(f"USE SCHEMA {schema}")
        cursor.execute("USE WAREHOUSE DATA_ENG_LARGE")
        create_table(cursor)
        create_stage(
            cursor,
            str(new_s3_resource.aws_access_key_id),
            str(new_s3_resource.aws_secret_access_key),
        )
        copy_into_table(cursor)
        conn.commit()
        context.log.info(
            f"Verint data loaded successfully into {database}.{schema}.{_constants.TABLE_NAME}"
        )
        cursor.close()
