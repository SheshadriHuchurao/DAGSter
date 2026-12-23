# pylint: disable=too-many-locals,too-many-arguments,too-many-positional-arguments
# pylint: disable=too-many-statements,broad-exception-caught,line-too-long
"""Shared utilities for New Horizon data pipelines.

This module provides common functionality for S3, SFTP, Snowflake, and
configuration management used by the New Horizon data pipelines (e.g. the
``migrated_new_horizon_monthly`` package).
"""

import csv
import os
import re
from datetime import datetime
from io import StringIO
from typing import Any, Optional

import boto3
import pandas as pd
import paramiko
import snowflake.connector
import yaml

from sharkninja.common import alternative_snowflake

# AWS S3 Configuration
_AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
_AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
_AWS_REGION = "us-east-2"
_S3_BUCKET_NAME = os.getenv("AWS_S3_BUCKET_NAME")
_S3_DIRECTORY = "data/emea_data/"


# Snowflake Configuration
def _build_snowflake_config() -> dict[str, Any]:
    """Builds Snowflake connection kwargs with environment-aware auth.

    Mirrors the shared ``SnowflakeResource`` in
    ``sharkninja.common.definitions``: key-pair authentication
    in all environments.
    """
    authentication = alternative_snowflake.get_authentication_arguments()
    config: dict[str, Any] = {
        "user": os.getenv("SNOWFLAKE_USER"),
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
        "database": os.getenv("SNOWFLAKE_DATABASE"),
        "schema": os.getenv("SNOWFLAKE_SCHEMA"),
        "role": os.getenv("SNOWFLAKE_ROLE"),
        **authentication,
    }
    return config


_SNOWFLAKE_CONFIG = _build_snowflake_config()


# ============================================================================
# S3 Utilities
# ============================================================================


def create_s3_client() -> Any:
    """Creates and returns an AWS S3 client.

    An S3 client configured with AWS credentials from environment variables.
    """
    return boto3.client(
        "s3",
        aws_access_key_id=_AWS_ACCESS_KEY_ID,
        aws_secret_access_key=_AWS_SECRET_ACCESS_KEY,
        region_name=_AWS_REGION,
    )


def get_s3_file_list(prefix: str) -> list[str]:
    """Lists files in S3 bucket with the specified prefix.

    Args:
        prefix: The S3 prefix to filter files.

    A list of S3 object keys matching the prefix.
    """
    s3_client = create_s3_client()
    location = _S3_DIRECTORY + prefix
    response = s3_client.list_objects(Bucket=_S3_BUCKET_NAME, Prefix=location)
    file_names = [obj["Key"] for obj in response.get("Contents", [])]
    print(f"List of files in the S3 bucket with prefix '{prefix}':")
    for file_name in file_names:
        print(file_name)
    return file_names


def download_s3_file_list(prefix: str) -> list[str]:
    """Downloads list of files from S3 with the specified prefix.

    Args:
        prefix: The S3 prefix to filter files.

    A list of S3 object keys.
    """
    s3_client = create_s3_client()
    location = _S3_DIRECTORY + prefix
    response = s3_client.list_objects(Bucket=_S3_BUCKET_NAME, Prefix=location)
    return [obj["Key"] for obj in response.get("Contents", [])]


def download_s3_file(filename: str) -> bytes:
    """Downloads a file from S3.

    Args:
        filename: The S3 object key.

    The file content as bytes.
    """
    s3_client = create_s3_client()
    file_obj = s3_client.get_object(Bucket=_S3_BUCKET_NAME, Key=filename)
    return file_obj["Body"].read()


def save_dataframe_to_s3(
    target_df: pd.DataFrame, folder: str, filename: str
) -> None:
    """Saves a DataFrame to S3 as CSV with metadata.

    Args:
        target_df: The DataFrame to save.
        folder: The S3 folder path.
        filename: The filename for the CSV.
    """
    current_datetime = datetime.now()
    print("Adding Metadata")
    target_df["INGEST_TIMESTAMP"] = current_datetime
    target_df["INGEST_JOB"] = "Dagster"
    print("Cleaning Column Names")
    target_df.columns = target_df.columns.str.upper().str.replace(" ", "_")
    print("S3 Preprocessing Checks Passed")

    object_key = _S3_DIRECTORY + folder + filename
    print(f"Object key = {object_key}")
    archive_object_key = f"{_S3_DIRECTORY}{folder}archive/{filename}"
    print(f"Archive Object key = {archive_object_key}")

    csv_buffer = StringIO()
    target_df.to_csv(csv_buffer, index=False, quoting=csv.QUOTE_NONNUMERIC)
    csv_content = csv_buffer.getvalue()

    session = boto3.Session(
        aws_access_key_id=_AWS_ACCESS_KEY_ID,
        aws_secret_access_key=_AWS_SECRET_ACCESS_KEY,
    )

    s3_resource = session.resource("s3")
    print("Uploading Main File")
    s3_resource.Bucket(_S3_BUCKET_NAME).put_object(
        Key=object_key, Body=csv_content
    )
    print(f"DataFrame uploaded to S3 bucket: {_S3_BUCKET_NAME}/{object_key}")

    print("Uploading Archive File")
    s3_resource.Bucket(_S3_BUCKET_NAME).put_object(
        Key=archive_object_key, Body=csv_content
    )
    print(
        f"DataFrame uploaded to S3 bucket: {_S3_BUCKET_NAME}/{archive_object_key}"
    )


# ============================================================================
# Configuration Utilities
# ============================================================================


def load_config_mappings(
    config_file_path: str, source_job_filter: Optional[str] = None
) -> tuple[list[dict[str, Any]], str]:
    """Loads configuration mappings from a YAML file.

    Args:
        config_file_path: Path to the YAML configuration file.
        source_job_filter: Optional filter for source_job field.

    A tuple of (config_mappings, s3_folder).
    """
    with open(config_file_path, "r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    config_mappings = config.get("config_mappings", [])

    if source_job_filter:
        config_mappings = [
            obj
            for obj in config_mappings
            if obj.get("source_job") == source_job_filter
        ]

    common_settings = config.get("common_settings", {})
    s3_folder = common_settings.get("s3_folder", "")
    if not s3_folder:
        raise ValueError("common_settings.s3_folder is missing in config.")

    return config_mappings, s3_folder


# ============================================================================
# SFTP Utilities
# ============================================================================


def create_new_horizons_sftp_connection() -> (
    tuple[paramiko.SFTPClient, paramiko.Transport]
):
    """Creates an SFTP connection to the New Horizons server.

    A tuple of (sftp_client, transport) for the New Horizons SFTP server.
    The caller is responsible for closing both the client and transport.
    """
    host = "usftp.sharkninja.com"
    port = 22
    username = "SN_NewHorizons"
    password = os.getenv("SN_SFTP_NH_PW")

    if password is None:
        raise ValueError("SN_SFTP_NH_PW environment variable is not set.")

    print("Connecting to SFTP server...")
    transport = paramiko.Transport((host, port))
    transport.connect(username=username, password=password)

    sftp_maybe = paramiko.SFTPClient.from_transport(transport)
    if sftp_maybe is None:
        transport.close()
        raise RuntimeError("Failed to create SFTP client from transport.")

    return sftp_maybe, transport


def read_sftp_file_content(
    sftp: paramiko.SFTPClient,
    transport: paramiko.Transport,
    file_path: str,
) -> str:
    """Reads file content from SFTP and closes connections.

    Args:
        sftp: The SFTP client.
        transport: The paramiko transport.
        file_path: The remote file path.

    The file content as a string.
    """
    print(f"Fetching file: {file_path}")
    try:
        with sftp.open(file_path, "r") as remote_file:
            file_content = remote_file.read().decode("utf-8")
            print("File read successfully from SFTP.")
    finally:
        sftp.close()
        transport.close()
    return file_content


def prepare_dataframe_columns(
    df: pd.DataFrame, column_list: list[str]
) -> pd.DataFrame:
    """Prepares a DataFrame with only the specified columns.

    Creates a new DataFrame containing only columns from column_list.
    Missing columns are filled with None.

    Args:
        df: The source DataFrame.
        column_list: List of column names to include.

    A new DataFrame with only the specified columns.
    """
    upload_df = pd.DataFrame()

    for column in column_list:
        if column in df.columns:
            upload_df[column] = df[column]
        else:
            upload_df[column] = None

    return upload_df


def _create_sftp_connection(
    host: Optional[str] = None,
    port: int = 22,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> paramiko.SFTPClient:
    """Creates an SFTP connection.

    Args:
        host: SFTP server hostname (defaults to SN_SFTP_HOST env var).
        port: SFTP server port (default 22).
        username: SFTP username (defaults to SN_SFTP_USER env var).
        password: SFTP password (defaults to SN_SFTP_PASSWORD env var).

    A connected SFTP client.
    """
    host = host or os.getenv("SN_SFTP_HOST")
    username = username or os.getenv("SN_SFTP_USER")
    password = password or os.getenv("SN_SFTP_PASSWORD")

    if not host or not username or not password:
        raise ValueError(
            "SFTP credentials not configured. Set SN_SFTP_HOST, "
            "SN_SFTP_USER, and SN_SFTP_PASSWORD environment variables."
        )

    transport = paramiko.Transport((host, port))
    transport.banner_timeout = 200
    transport.connect(username=username, password=password)
    sftp_client = paramiko.SFTPClient.from_transport(transport)
    if sftp_client is None:
        raise RuntimeError("Failed to create SFTP client.")
    return sftp_client


def list_sftp_files(folder_path: str) -> Optional[list[str]]:
    """Lists files in an SFTP directory.

    Args:
        folder_path: The remote directory path.

    A list of filenames in the directory, or None on error.
    """
    sftp = _create_sftp_connection()

    try:
        files = sftp.listdir(folder_path)
        return files
    except paramiko.ssh_exception.SSHException as e:
        print(f"SSH connection error: {e}")
    except EOFError as eof_error:
        print(f"EOF error: {eof_error}")
    except Exception as e:
        print(f"Unexpected error: {e}")
    finally:
        sftp.close()

    return None


def download_sftp_file(folder_path: str, file_name: str) -> Any:
    """Downloads a file from SFTP.

    Args:
        folder_path: The remote directory path.
        file_name: The filename to download.

    A file-like object containing the file data.
    """
    sftp = _create_sftp_connection()
    remote_path = f"{folder_path}/{file_name}"
    data = sftp.open(remote_path)
    return data


def extract_date_from_filename(file_name: str) -> Optional[str]:
    """Extracts date from filename in dd_mm_yyyy format.

    Args:
        file_name: The filename to parse.

    The extracted date string, or None if not found.
    """
    date_pattern = r"\d{2}_\d{2}_\d{4}"
    match = re.search(date_pattern, file_name)
    return match.group() if match else None


def remove_long_commas(input_string: str) -> str:
    """Removes sequences of 5 or more commas and replaces with newline.

    Args:
        input_string: The string to process.

    The processed string with long comma sequences replaced.
    """
    pattern = r",{5,}"
    return re.sub(pattern, "\n", input_string)


def clean_and_convert(value: Any) -> Optional[float]:
    """Cleans and converts a value to float.

    Args:
        value: The value to convert.

    The converted float value, or None if conversion fails.
    """
    value = str(value).strip()

    if value.endswith("-"):
        try:
            return -float(value[:-1])
        except ValueError:
            return None
    else:
        value = re.sub(r"[^0-9.-]", "", value)
        try:
            return float(value)
        except ValueError:
            return None


# ============================================================================
# Snowflake Utilities
# ============================================================================


def run_snowflake_query(query: str) -> None:
    """Executes a Snowflake query without returning results.

    Args:
        query: The SQL query to execute.
    """
    conn = snowflake.connector.connect(**_SNOWFLAKE_CONFIG)
    cursor = conn.cursor()
    cursor.execute(query)
    cursor.close()
    conn.close()


def return_snowflake_data(query: str) -> pd.DataFrame:
    """Executes a Snowflake query and returns results as a DataFrame.

    Args:
        query: The SQL query to execute.

    A DataFrame containing the query results.
    """
    try:
        conn = snowflake.connector.connect(**_SNOWFLAKE_CONFIG)
        cursor = conn.cursor()
        cursor.execute(query)
        result = cursor.fetchall()

        columns = [desc[0].lower() for desc in cursor.description]
        dataframe = pd.DataFrame(result, columns=columns)

        cursor.close()
        conn.close()

        return dataframe
    except Exception as e:
        print(e)
        raise


# Alias for backward compatibility
return_data = return_snowflake_data


def s3_csv_to_snowflake(s3_folder: str, data_mappings: list[dict]) -> None:
    """Loads CSV files from S3 into Snowflake tables.

    Args:
        s3_folder: The S3 folder containing CSV files.
        data_mappings: List of mapping configurations for data ingestion.
    """
    if not data_mappings:
        print("No mappings found in config file")
        return

    conn = snowflake.connector.connect(**_SNOWFLAKE_CONFIG)
    cursor = conn.cursor()

    def create_temp_table(
        connection: Any, schema: str, temp_table_name: str, target_table: str
    ) -> None:
        """Creates a temporary table by cloning the target table."""
        temp_cursor = connection.cursor()
        create_query = f"CREATE OR REPLACE TEMPORARY TABLE {schema}.{temp_table_name} CLONE {schema}.{target_table}"
        print(create_query)
        temp_cursor.execute(create_query)
        truncate_query = f"TRUNCATE TABLE {schema}.{temp_table_name}"
        print(truncate_query)
        temp_cursor.execute(truncate_query)
        temp_cursor.close()

    def merge_with_existing_table(
        connection: Any,
        schema: str,
        temp_table: str,
        target_table: str,
        join_columns: list[str],
        update_columns: list[str],
    ) -> None:
        """Merges data from temp table into target table."""
        temp_cursor = connection.cursor()

        join_condition = " AND ".join(
            [
                f"target.{col} = source.{col}"
                for col in join_columns
                if col not in ["INGEST_TIMESTAMP", "INGEST_JOB"]
            ]
        )

        set_clause = ", ".join(
            [
                f"target.{col} = source.{col}"
                for col in update_columns + ["INGEST_TIMESTAMP", "INGEST_JOB"]
            ]
        )

        insert_columns = ", ".join(update_columns + join_columns)
        insert_values = ", ".join(
            [f"source.{col}" for col in update_columns + join_columns]
        )

        merge_query = f"""
            MERGE INTO {schema}.{target_table} AS target
            USING {schema}.{temp_table} AS source
            ON {join_condition}
            WHEN MATCHED THEN
                UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN
                INSERT ({insert_columns})
                VALUES ({insert_values})
        """
        print(merge_query)
        temp_cursor.execute(merge_query)
        temp_cursor.close()

    def delete_and_insert(
        connection: Any,
        schema: str,
        temp_table: str,
        target_table: str,
        join_columns: list[str],
        update_columns: list[str],
    ) -> None:
        """Deletes matching records and inserts new data."""
        temp_cursor = connection.cursor()

        join_condition = " AND ".join(
            [
                f"target.{col} = source.{col}"
                for col in join_columns
                if col not in ["INGEST_TIMESTAMP", "INGEST_JOB"]
            ]
        )

        delete_query = f"""
            DELETE FROM {schema}.{target_table} AS target
            WHERE EXISTS (
                SELECT 1 FROM {schema}.{temp_table} AS source
                WHERE {join_condition}
            )
        """
        print(delete_query)
        temp_cursor.execute(delete_query)

        insert_columns = ", ".join(update_columns + join_columns)
        insert_query = f"""
            INSERT INTO {schema}.{target_table} ({insert_columns})
            SELECT {insert_columns}
            FROM {schema}.{temp_table}
        """
        print(insert_query)
        temp_cursor.execute(insert_query)
        temp_cursor.close()

    def append(
        connection: Any,
        schema: str,
        temp_table: str,
        target_table: str,
    ) -> None:
        """Appends all data from temp table to target table."""
        temp_cursor = connection.cursor()
        append_query = f"""
            INSERT INTO {schema}.{target_table}
            SELECT * FROM {schema}.{temp_table}
        """
        print(append_query)
        temp_cursor.execute(append_query)
        temp_cursor.close()

    def truncate(
        connection: Any,
        schema: str,
        temp_table: str,
        target_table: str,
    ) -> None:
        """Truncates target table and loads data from temp table."""
        temp_cursor = connection.cursor()
        truncate_query = f"TRUNCATE TABLE {schema}.{target_table}"
        print(truncate_query)
        temp_cursor.execute(truncate_query)

        insert_query = f"""
            INSERT INTO {schema}.{target_table}
            SELECT * FROM {schema}.{temp_table}
        """
        print(insert_query)
        temp_cursor.execute(insert_query)
        temp_cursor.close()

    def get_column_list(table_name: str, schema_name: str) -> list[str]:
        """Gets list of columns for a table."""
        database = os.getenv("SNOWFLAKE_DATABASE")
        column_data = return_snowflake_data(
            f"""
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE table_catalog='{database}' AND
            table_name = '{table_name}' and
            TABLE_SCHEMA = '{schema_name}' AND
            COLUMN_NAME not in ('INGEST_TIMESTAMP', 'INGEST_JOB')
            ORDER BY ORDINAL_POSITION ASC
        """
        )
        return column_data["column_name"].tolist()

    def add_column(
        table_name: str, schema_name: str, database_name: str, column_name: str
    ) -> None:
        """Adds a column to a Snowflake table."""
        alter_query = f"""
            ALTER TABLE {database_name}.{schema_name}.{table_name}
            ADD COLUMN "{column_name}" VARCHAR(16777216)
        """
        print(alter_query)
        cursor.execute(alter_query)

    def check_table_exists_and_create(
        file_path: str,
        snowflake_table_name: str,
        snowflake_database_name: str,
        snowflake_schema_name: str,
    ) -> None:
        """Checks if table exists and creates/updates it as needed."""
        table_exists_query = f"""
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_CATALOG = '{snowflake_database_name}'
            AND TABLE_SCHEMA = '{snowflake_schema_name}'
            AND TABLE_NAME = '{snowflake_table_name}'
        """
        cursor.execute(table_exists_query)
        result = cursor.fetchone()
        table_exists = result[0] if result else 0

        s3_client = boto3.client(
            "s3",
            aws_access_key_id=_AWS_ACCESS_KEY_ID,
            aws_secret_access_key=_AWS_SECRET_ACCESS_KEY,
            region_name=_AWS_REGION,
        )

        cleaned_file_path = file_path.replace(
            "s3://sn-snowflake/data/emea_data/", ""
        )
        file_obj = s3_client.get_object(
            Bucket=_S3_BUCKET_NAME, Key=cleaned_file_path
        )
        file_content = file_obj["Body"].read().decode("utf-8")
        csv_reader = csv.reader(StringIO(file_content))
        headers = next(csv_reader)

        if table_exists == 0:
            columns_def = ", ".join(
                [f'"{header}" VARCHAR(16777216)' for header in headers]
            )
            create_table_query = f"""
                CREATE TABLE {snowflake_database_name}.{snowflake_schema_name}.{snowflake_table_name} (
                    {columns_def},
                    INGEST_TIMESTAMP TIMESTAMP_NTZ,
                    INGEST_JOB VARCHAR(16777216)
                )
            """
            print(create_table_query)
            cursor.execute(create_table_query)
            print(
                f"Table '{snowflake_schema_name}.{snowflake_table_name}' created."
            )
        else:
            columns = get_column_list(
                snowflake_table_name, snowflake_schema_name
            )
            for header in headers:
                if header not in columns:
                    database_name = os.getenv("SNOWFLAKE_DATABASE")
                    if database_name:
                        add_column(
                            snowflake_table_name,
                            snowflake_schema_name,
                            database_name,
                            header,
                        )
            print(
                f"Table '{snowflake_schema_name}.{snowflake_table_name}' already exists."
            )

        cursor.close()

    for mapping in data_mappings:
        source_job = mapping["source_job"]
        ingest_method = mapping["ingest_method"]
        s3_prefix = s3_folder + mapping["s3_filename"]
        print(f"S3 Prefix : {s3_prefix}")
        snowflake_database = mapping["snowflake_database"]
        snowflake_schema = mapping["snowflake_schema"]
        snowflake_table = mapping["snowflake_table"]
        snowflake_temp_table = snowflake_table + "_tmp_tbl"

        print("transferring csv to snowflake")
        list_files_query = (
            f"LIST '@DATA_LAKE_UK.INGEST.S3_EMEA_STAGE/{s3_prefix}'"
        )
        print(list_files_query)
        files = return_snowflake_data(list_files_query)

        for file_path in files["name"]:
            print("Check Table Exists")
            check_table_exists_and_create(
                file_path,
                snowflake_table,
                snowflake_database,
                snowflake_schema,
            )

            print("creating temp table")
            create_temp_table(
                conn, snowflake_schema, snowflake_temp_table, snowflake_table
            )
            file_path = file_path.replace(
                "s3://sn-snowflake/data/emea_data/", ""
            )

            copy_command = f"""
            COPY INTO {snowflake_database}.{snowflake_schema}.{snowflake_temp_table}
            FROM '@DATA_LAKE_UK.INGEST.S3_EMEA_STAGE/{file_path}'
            FILE_FORMAT = (FORMAT_NAME = 'DATA_LAKE_UK.INGEST.CSV_FORMAT_PARSE_HEADER')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            PURGE = TRUE;
            """
            print(copy_command)
            cursor.execute(copy_command)

            result = cursor.fetchone()
            if result and result[0] == "LOAD_FAILED":
                print(
                    f"The COPY INTO command for {source_job} : {snowflake_table} failed."
                )
            else:
                print(
                    f"The COPY INTO command for {source_job} : {snowflake_table} succeeded."
                )

            if ingest_method.lower() == "merge":
                merge_with_existing_table(
                    conn,
                    snowflake_schema,
                    snowflake_temp_table,
                    snowflake_table,
                    mapping["join_columns"],
                    mapping["update_columns"],
                )

            if ingest_method.lower() == "delete_insert":
                delete_and_insert(
                    conn,
                    snowflake_schema,
                    snowflake_temp_table,
                    snowflake_table,
                    mapping["join_columns"],
                    mapping["update_columns"],
                )

            if ingest_method.lower() == "append":
                append(
                    conn,
                    snowflake_schema,
                    snowflake_temp_table,
                    snowflake_table,
                )

            if ingest_method.lower() == "truncate":
                truncate(
                    conn,
                    snowflake_schema,
                    snowflake_temp_table,
                    snowflake_table,
                )

    cursor.close()
    conn.close()


# ============================================================================
# Configuration Utilities
# ============================================================================


def get_config_file(config_file_path: str) -> list[dict]:
    """Loads configuration from a YAML file.

    Args:
        config_file_path: Path to the YAML configuration file.

    A list of configuration mappings from the YAML file.
    """
    with open(config_file_path, "r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    return config.get("config_mappings", [])
