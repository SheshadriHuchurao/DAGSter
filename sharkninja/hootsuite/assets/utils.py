import csv
import json
import os
from typing import Dict, List

import boto3
import paramiko
import snowflake.connector

from dagster import OpExecutionContext
from sharkninja.common import alternative_snowflake

GA_METRIC_COLUMNS: List[str] = [
    "ga:1-day active users",
    "ga:28-day active users",
    "ga:7-day active users",
    "ga:Active users",
    "ga:Add to carts",
    "ga:Ad unit exposure",
    "ga:Average purchase revenue",
    "ga:ARPPU",
    "ga:Average purchase revenue per user",
    "ga:ARPU",
    "ga:Average session duration",
    "ga:Bounce rate",
    "ga:Cart-to-view rate",
    "ga:Checkouts",
    "ga:Crash-affected users",
    "ga:Crash-free users rate",
    "ga:DAU / MAU",
    "ga:DAU / WAU",
    "ga:Ecommerce purchases",
    "ga:Engaged sessions",
    "ga:Engagement rate",
    "ga:Event count",
    "ga:Event count per user",
    "ga:Events per session",
    "ga:Event value",
    "ga:First-time purchaser rate",
    "ga:First time purchasers",
    "ga:First-time purchasers per new user",
    "ga:Gross item revenue",
    "ga:Gross purchase revenue",
    "ga:Item discount amount",
    "ga:Item-list click events",
    "ga:Item list click through rate",
    "ga:Item-list view events",
    "ga:Item promotion click through rate",
    "ga:Item refund amount",
    "ga:Item revenue",
    "ga:Items added to cart",
    "ga:Items checked out",
    "ga:Items clicked in list",
    "ga:Items clicked in promotion",
    "ga:Items purchased",
    "ga:Items viewed",
    "ga:Items viewed in list",
    "ga:Items viewed in promotion",
    "ga:Item view events",
    "ga:Key events",
    "ga:New users",
    "ga:Promotion clicks",
    "ga:Promotion views",
    "ga:Publisher ad clicks",
    "ga:Publisher ad impressions",
    "ga:Purchase revenue",
    "ga:Purchaser rate",
    "ga:Purchase-to-view rate",
    "ga:Refund amount",
    "ga:Views",
    "ga:Views per session",
    "ga:Views per user",
    "ga:Scrolled users",
    "ga:Session key event rate",
    "ga:Sessions",
    "ga:Sessions per user",
    "ga:Shipping amount",
    "ga:Tax amount",
    "ga:Total ad revenue",
    "ga:Total purchasers",
    "ga:Total revenue",
    "ga:Total users",
    "ga:Transactions",
    "ga:Transactions per purchaser",
    "ga:User engagement",
    "ga:User key event rate",
    "ga:WAU / MAU",
    "ga:Average web_vitals_measurement_value",
    "ga:Count web_vitals_measurement_value",
    "ga:web_vitals_measurement_value",
    "ga:Key event count for purchase",
    "ga:Session key event rate for purchase",
    "ga:User key event rate for purchase",
]

EXPECTED_COLUMNS: Dict[str, List[str]] = {
    "facebook_content": [
        "content_id",
        "created_time",
        "native_content_id",
        "company_id",
        "social_platform_id",
        "title",
        "body",
        "reactions_sorry",
        "photo_views",
        "post_impressions_fan_paid_unique",
        "post_impressions_paid",
        "reactions_all_unique",
        "reactions_anger",
        "reactions_like",
        "comments_unique",
        "other_clicks",
        "post_impressions",
        "post_impressions_fan_unique",
        "shares",
        "shares_unique",
        "post_impressions_fan",
        "post_impressions_unique",
        "post_impressions_viral",
        "post_impressions_viral_unique",
        "reactions_love",
        "video_complete_views_organic",
        "video_complete_views_organic_unique",
        "video_complete_views_paid_unique",
        "video_plays",
        "video_views_organic_unique",
        "video_views_paid",
        "likes_unique",
        "post_impressions_organic",
        "post_impressions_paid_unique",
        "video_complete_views_paid",
        "video_length",
        "post_impressions_fan_paid",
        "post_impressions_organic_unique",
        "reactions_haha",
        "reactions_wow",
        "video_views_clicked_to_play",
        "comments",
        "link_clicks",
        "video_views_organic",
        "post_video_views",
        "post_video_complete_views_30s_paid",
        "post_video_complete_views_30s_unique",
        "post_video_views_10s_autoplayed",
        "post_video_views_sound_on",
        "post_video_complete_views_30s_autoplayed",
        "video_avg_time_watched",
        "post_video_views_unique",
        "post_video_views_10s_sound_on",
        "post_video_view_time",
        "post_video_complete_views_30s_organic",
        "post_video_views_10s",
        "post_likes",
        "post_consumptions_by_type__other",
        "post_video_views_autoplayed",
        "post_video_view_time_organic",
        "post_video_complete_views_30s_clicked_to_play",
        "post_video_views_10s_clicked_to_play",
        "post_video_views_10s_organic",
        "post_video_views_10s_unique",
        "post_video_views_10s_paid",
        "post_clicks",
        "video_views_paid_unique",
        "post_reactions_love",
        "post_reactions_anger",
        "post_reactions_haha",
        "post_reactions_sorry",
        "post_reactions_wow",
        "blue_reels_play_count",
        "fb_reels_total_plays",
        "fb_reels_replay_count",
        "post_video_followers",
        "post_engagement",
        "post_engagement_rate_v2",
        "post_media_view",
        "post_media_view_organic",
        "post_media_view_paid",
        "post_media_view_follower",
        "post_media_view_non_follower",
        "post_type",
        "post_media_type",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
    "facebook_metrics_daily": [
        "social_platform_id",
        "company_id",
        "date",
        "page_fan_removes_unique",
        "page_impressions_unique_paid",
        "reactions_anger",
        "video_views_30_secs",
        "video_views_30_secs_repeat_views",
        "page_impressions_paid",
        "page_impressions_viral",
        "page_posts_impressions_unique",
        "page_fan_adds",
        "page_fan_adds_unique_paid",
        "page_posts_impressions",
        "page_posts_impressions_organic",
        "reactions_like",
        "video_views_30_secs_paid",
        "video_views_30_secs_unique",
        "video_views_autoplayed",
        "video_views_paid",
        "page_fan_adds_unique",
        "page_fans",
        "page_impressions_unique",
        "page_posts_impressions_viral_unique",
        "page_impressions_organic",
        "page_posts_impressions_paid",
        "page_posts_impressions_unique_organic",
        "reactions_love",
        "page_fan_adds_unique_unpaid",
        "page_impressions",
        "page_impressions_unique_organic",
        "page_impressions_unique_viral",
        "page_posts_impressions_paid_unique",
        "page_posts_impressions_viral",
        "reactions_wow",
        "video_views_30_secs_click_to_play",
        "video_views_organic",
        "page_fan_removes",
        "page_views",
        "reactions_sorry",
        "video_views",
        "video_views_30_secs_organic",
        "video_views_repeats",
        "video_views_unique",
        "reactions_haha",
        "video_views_click_to_play",
        "page_reactions",
        "video_views_30_secs_autoplayed",
        "page_virality_rate",
        "inbound_messages",
        "page_daily_average_reach",
        "received_pms",
        "num_posts",
        "page_post_engagements",
        "page_follows",
        "page_daily_follows_unique",
        "page_daily_unfollows_unique",
        "page_engagement_rate_v2",
        "page_media_view",
        "page_media_view_organic",
        "page_media_view_paid",
        "page_media_view_follower",
        "page_media_view_non_follower",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
    "instagram_business_content": [
        "content_id",
        "created_time",
        "native_content_id",
        "company_id",
        "social_platform_id",
        "title",
        "body",
        "reach",
        "taps_forward",
        "taps_back",
        "engagement",
        "comments",
        "saved",
        "exits",
        "impressions",
        "likes",
        "replies",
        "engagement_rate",
        "plays",
        "ig_reels_avg_watch_time",
        "ig_reels_video_view_total_time",
        "shares",
        "follows",
        "profile_visits",
        "profile_activity",
        "post_views",
        "post_type",
        "post_media_type",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
    "instagram_business_metrics_daily": [
        "social_platform_id",
        "company_id",
        "date",
        "follower_count",
        "total_follower_count",
        "profile_views",
        "reach",
        "impressions",
        "published_posts",
        "inbound_direct_messages",
        "inbound_messages",
        "profile_daily_average_reach",
        "total_media_count",
        "profile_accounts_engaged",
        "profile_engagement_rate",
        "profile_lost_followers",
        "page_views",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
    "youtube_content": [
        "content_id",
        "created_time",
        "native_content_id",
        "company_id",
        "social_platform_id",
        "title",
        "body",
        "estimated_red_minutes_watched",
        "videos_removed_from_playlists",
        "average_view_percentage",
        "likes",
        "views",
        "comments",
        "dislikes",
        "red_views",
        "videos_added_to_playlists",
        "average_view_duration",
        "shares",
        "estimated_minutes_watched",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
    "youtube_metrics_daily": [
        "social_platform_id",
        "company_id",
        "date",
        "average_view_percentage",
        "comments",
        "engagements",
        "average_view_duration",
        "dislikes",
        "likes",
        "estimated_minutes_watched",
        "red_views",
        "shares",
        "subscribers_gained",
        "videos_removed_from_playlists",
        "views",
        "subscribers_lost",
        "videos_added_to_playlists",
        "subscribers_count",
        "number_of_content",
        *GA_METRIC_COLUMNS,
        "hootsuite_date",
    ],
}


def connect_to_sftp(
    context: OpExecutionContext, hostname, username, password, port=22
):
    try:
        transport = paramiko.Transport((hostname, port))
        transport.connect(username=username, password=password)
        sftp = paramiko.SFTPClient.from_transport(transport)
        context.log.info("Connection established successfully!")
        return sftp
    except Exception as e:
        context.log.info(f"Failed to connect: {e}")
        return None


def create_s3_client(
    context: OpExecutionContext,
    aws_access_key_id=None,
    aws_secret_access_key=None,
):
    try:
        return boto3.client(
            "s3",
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )
    except Exception as e:
        context.log.info(f"Error creating S3 client: {e}")
        raise


def load_tracker(context, s3_client, bucket_name, tracker_key):
    tracker = {}
    try:
        s3_client.download_file(bucket_name, tracker_key, "local_tracker.json")
        with open("local_tracker.json", "r") as f:
            tracker = json.load(f)
    except Exception:
        context.log.info("Tracker file not found. Creating a new one...")
    return tracker


def save_tracker(context, s3_client, bucket_name, tracker_key, tracker):
    """Save the SFTP tracker file to S3."""
    with open("local_tracker.json", "w") as f:
        json.dump(tracker, f)
    s3_client.upload_file("local_tracker.json", bucket_name, tracker_key)
    context.log.info("Tracker saved successfully")


def add_column_if_missing(
    rows: List[List[str]], column_name: str, default_value: str
) -> List[List[str]]:
    """Add a column with a default value when missing from the CSV rows."""

    if not rows:
        return rows

    header = rows[0]
    if column_name in header:
        return rows

    header.append(column_name)
    for row in rows[1:]:
        row.append(default_value)

    return rows


def reorder_and_fill_rows(
    rows: List[List[str]], expected_columns: List[str]
) -> List[List[str]]:
    """Reorder CSV rows to the expected schema and append missing fields."""

    if not rows:
        return rows

    header = rows[0]
    header_index = {column: idx for idx, column in enumerate(header)}
    ordered_columns = expected_columns + [
        column for column in header if column not in expected_columns
    ]

    new_rows: List[List[str]] = [ordered_columns]
    for row in rows[1:]:
        new_row = [
            row[header_index[column]] if column in header_index else ""
            for column in ordered_columns
        ]
        new_rows.append(new_row)

    return new_rows


def process_single_file(
    context,
    sftp,
    s3_client,
    bucket_name,
    remote_file_path,
    file,
    date_folder,
    snowflake_conn=None,
):
    """Process a single file from SFTP to S3."""
    base_file_name = file.split(".")[0]
    # Updated S3 key to include 'hootsuite/' folder
    s3_key = f"hootsuite/{base_file_name}/{base_file_name}_{date_folder}.csv"
    local_temp_file = f"temp_{file}"

    # Download file and add date column
    sftp.get(remote_file_path, local_temp_file)
    with open(local_temp_file, newline="") as temp_file:
        rows = [row for row in csv.reader(temp_file)]

    rows = add_column_if_missing(rows, "hootsuite_date", date_folder)

    if base_file_name in EXPECTED_COLUMNS:
        rows = reorder_and_fill_rows(rows, EXPECTED_COLUMNS[base_file_name])

    with open(local_temp_file, "w", newline="") as temp_file:
        writer = csv.writer(temp_file)
        writer.writerows(rows)

    # Upload to S3
    s3_client.upload_file(local_temp_file, bucket_name, s3_key)

    # Create Snowflake table
    if snowflake_conn:
        with open(local_temp_file, "r") as temp_file:
            column_names = temp_file.readline().strip().split(",")
        create_snowflake_table(
            context, snowflake_conn, base_file_name, column_names
        )

    # Clean up local
    os.remove(local_temp_file)

    return s3_key


def download_and_upload_to_s3(
    context: OpExecutionContext,
    sftp,
    bucket_name,
    remote_export_folder="export",
    file_type=None,
    aws_access_key_id=None,
    aws_secret_access_key=None,
    snowflake_conn=None,
):
    """Main function to download files from SFTP and upload to S3."""
    try:
        context.log.info("Starting SFTP download and S3 upload...")
        # Create S3 client
        s3 = create_s3_client(
            context, aws_access_key_id, aws_secret_access_key
        )
        # Load tracker
        tracker_key = "hootsuite/hootsuite_sftp_tracker.json"
        tracker = load_tracker(context, s3, bucket_name, tracker_key)
        # Process files in SFTP date folders
        date_folders = sftp.listdir(remote_export_folder)
        for date_folder in date_folders:
            remote_date_folder_path = f"{remote_export_folder}/{date_folder}"
            files = sftp.listdir(remote_date_folder_path)
            for file in files:
                base_file_name = file.split(".")[0]
                # Skip files that don't match the type filter
                if file_type and base_file_name != file_type:
                    continue
                # Skip processed files
                s3_key = f"hootsuite/{base_file_name}/{base_file_name}_{date_folder}.csv"
                if s3_key in tracker:
                    continue
                # Process File
                remote_file_path = f"{remote_date_folder_path}/{file}"
                s3_key = process_single_file(
                    context,
                    sftp,
                    s3,
                    bucket_name,
                    remote_file_path,
                    file,
                    date_folder,
                    snowflake_conn,
                )
                # Update Tracker
                tracker[s3_key] = {
                    "source_folder": remote_date_folder_path,
                    "filename": file,
                    "uploaded_at": date_folder,
                }
        # Save Tracker
        save_tracker(context, s3, bucket_name, tracker_key, tracker)
        context.log.info("Process completed successfully!")

    except Exception as e:
        context.log.info(f"An error occurred: {e}")


def connect_to_snowflake(context: OpExecutionContext):
    authentication = alternative_snowflake.get_authentication_arguments()
    try:
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            **authentication,
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("HOOTSUITE_SCHEMA"),
        )
        context.log.info("Connected to Snowflake successfully!")
        return conn
    except Exception as e:
        context.log.info(f"Failed to connect to Snowflake: {e}")
        return None


def create_snowflake_table(
    context: OpExecutionContext, conn, table_name, column_names
):
    try:
        cursor = conn.cursor()
        uppercase_columns = [column.upper() for column in column_names]
        escaped_columns = [
            f'"{col.replace("\"", "\"\"")}" STRING'
            for col in uppercase_columns
        ]
        create_table_query = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            {', '.join(escaped_columns)}
        )
        """
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(create_table_query)
        conn.commit()
        context.log.info(
            f"Table '{table_name}' created successfully in Snowflake with columns: {uppercase_columns}!"
        )
    except Exception as e:
        context.log.info(f"Error creating table in Snowflake: {e}")
        raise


def create_snowflake_stage(
    context: OpExecutionContext,
    snowflake_connection,
    stage_name,
    s3_bucket,
    s3_path,
    access_key,
    secret_key,
):
    stage_path = f"s3://{s3_bucket}/{s3_path}"
    context.log.info(f"Stage path: {stage_path}")
    create_stage_sql = f"""
    CREATE STAGE IF NOT EXISTS {stage_name}
    URL = '{stage_path}'
    CREDENTIALS = (AWS_KEY_ID='{access_key}' AWS_SECRET_KEY='{secret_key}')
    DIRECTORY = (ENABLE = true);
    """
    cursor = snowflake_connection.cursor()
    try:
        cursor.execute(create_stage_sql)
        context.log.info(
            f"Stage {stage_name} created successfully in Snowflake."
        )
        cursor.close()
    except Exception as e:
        context.log.error(f"Error : {e}")
        raise
    return stage_name


def copy_into_snowflake_with_date(
    context: OpExecutionContext, snowflake_connection, table_name, stage_name
):
    alter_sql = f"""
        ALTER TABLE {table_name}
        ADD COLUMN IF NOT EXISTS loaded_at TIMESTAMP_LTZ;
    """
    update_sql = f"""
        UPDATE {table_name}
        SET loaded_at = CURRENT_TIMESTAMP();
    """
    copy_sql = f"""
        COPY INTO {table_name}
        FROM @{stage_name}
        FILE_FORMAT = (TYPE = 'CSV' FIELD_DELIMITER = ',' FIELD_OPTIONALLY_ENCLOSED_BY='"' PARSE_HEADER = true)
        ON_ERROR = 'CONTINUE'
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
    """
    cursor = snowflake_connection.cursor()
    try:
        cursor.execute(copy_sql)
        cursor.execute(alter_sql)
        cursor.execute(update_sql)
        context.log.info(
            f"Data copied successfully into {table_name} from {stage_name} with loaded_at timestamp."
        )
        cursor.close()
    except Exception as e:
        context.log.error(f"Error copying data into Snowflake: {e}")
        raise
