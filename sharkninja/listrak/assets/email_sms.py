import re
import zipfile
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any, Final

from dagster_aws import s3
from dagster_sling import DagsterSlingTranslator, SlingResource, sling_assets

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    AutomationCondition,
    BackfillPolicy,
    DailyPartitionsDefinition,
    MaterializeResult,
    MultiPartitionKey,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    asset,
    build_schedule_from_partitioned_job,
    define_asset_job,
    multi_asset,
)
from sharkninja.common import constants as common_constants
from sharkninja.common import env_id, sftp

from .. import constants

s3_path = env_id.path / "data" / "listrak" / "email_sms"


class ListrakFile:
    """Class to represent a file from the Listrak SFTP server."""

    def __init__(self, key: str, filename: str):
        self.key = key
        self.filename = filename
        self.path = s3_path / filename

    def get_key(self) -> str:
        return self.key

    def get_filename(self) -> str:
        return self.filename

    def get_stream(self) -> str:
        return f"{str(self.path)}.csv"

    def get_sling_asset_key(self) -> str:
        return f"listrak_{self.key}"

    def get_archive_asset_key(self) -> str:
        return f"listrak_{self.key}_archive"


class AllListrakFiles:
    """Class to hold all Listrak files."""

    def __init__(self):
        self.files = [
            ListrakFile("email_unsubscribe", "Email_unsubscribe_*"),
            ListrakFile("email_subscribed", "Email_Subscribed_*"),
            ListrakFile("sms_sharkninja_opt_out", "SMS_SharkNinja_Opt_Out_*"),
            ListrakFile("sms_ninja_opt_in", "SMS_Ninja_Opt_In_*"),
            ListrakFile(
                "sms_subscribe_sharkclean", "SMS_Subscribe_SharkClean_*"
            ),
            ListrakFile(
                "sms_subscribed_sharkninjamasterlist",
                "SMS_Subscribed_SharkNinjaMasterList_*",
            ),
            # ListrakFile("contact_email_activity", "SN-LISTRAK-CONTACT-EMAIL-ACTIVITY_*"),
            # ListrakFile("contact_email_aggregate", "SN-LISTRAK-CONTACT-EMAIL-AGGREGATE_*"),
            ListrakFile(
                "email_unsubscribe_activity",
                "SN-LISTRAK-EMAIL-UNSUBSCRIBE_ACTIVITY_*",
            ),
            ListrakFile("sms_activity", "SN-LISTRAK-SMS-ACTIVITY_*"),
            ListrakFile("sms_opt_outs", "SN-LISTRAK-SMS-OPT-OUTS_*"),
            ListrakFile("sms_opt_ins", "SN-LISTRAK-SMS_OPT_INS_*"),
            ListrakFile(
                "subscriber_activity", "SN-LISTRAK-SUBSCRIBER-ACTIVITY_*"
            ),
        ]

    def list_files(self) -> list[ListrakFile]:
        return self.files

    def get_from_key(self, key: str) -> ListrakFile:
        for file in self.files:
            if file.get_key() == key:
                return file
            if file.get_sling_asset_key() == key:
                return file
            if file.get_archive_asset_key() == key:
                return file
        raise ValueError(f"No file found for key: {key}")

    def get_from_stream(self, stream: str) -> ListrakFile:
        for file in self.files:
            if file.get_stream() == stream:
                return file
        raise ValueError(f"No file found for stream: {stream}")


ALL_LISTRAK_FILES: Final = AllListrakFiles()

listrak_multi_partition = MultiPartitionsDefinition(
    {
        "file_key": StaticPartitionsDefinition(
            [f.get_key() for f in ALL_LISTRAK_FILES.list_files()]
        ),
        "date": DailyPartitionsDefinition(
            start_date=datetime(2025, 6, 1), end_offset=1
        ),
    }
)


def s3_archive_file_regex(
    file_match: str, s3_client, source_path: Path, archive_path: Path
):
    s3_files = s3_client.list_objects_v2(
        Bucket=common_constants.NEW_AWS_BUCKET,
        Prefix=str(source_path),
    )
    print(s3_files)
    error = None
    for f in s3_files["Contents"]:
        key: str = f["Key"]
        filename = key.split("/")[-1]
        print(f"Inspecting file {filename} for match with {file_match}")
        if re.match(file_match, filename):
            print(f"File {filename} matched")
            try:
                s3_client.copy_object(
                    Bucket=common_constants.NEW_AWS_BUCKET,
                    CopySource={
                        "Bucket": common_constants.NEW_AWS_BUCKET,
                        "Key": key,
                    },
                    Key=str(archive_path / filename),
                )
                s3_client.delete_object(
                    Bucket=common_constants.NEW_AWS_BUCKET,
                    Key=key,
                )
            except Exception as e:
                print(f"Error archiving file {filename}: {e}")
                error = e
        else:
            print(f"File {filename} did not match {file_match}")
    if error:
        raise error


@asset(group_name=constants.GROUP_NAME, partitions_def=listrak_multi_partition)
def listrak_local_download(
    context: AssetExecutionContext,
    listrak_email_sms_sftp: sftp.Resource,
) -> list[Path]:
    """Downloads file from SFTP."""
    constants.DOWNLOAD_DIR.mkdir(exist_ok=True)
    keys_by_dimension: MultiPartitionKey = (
        context.partition_key.keys_by_dimension
    )
    file_key = keys_by_dimension["file_key"]  # type: ignore
    date = keys_by_dimension["date"]  # type: ignore
    year, month, day = date.split("-")

    sftp_client = listrak_email_sms_sftp.get_client()
    file_list = sftp_client.listdir(str(constants.SFTP_REMOTE_DIR))
    downloaded_files: list[Path] = []
    for filename in file_list:
        if re.match(
            ALL_LISTRAK_FILES.get_from_key(file_key)
            .get_filename()
            .replace("*", f"{year}{month}{day}.*"),
            filename,
        ):
            remote_path = constants.SFTP_REMOTE_DIR / filename
            local_path = constants.DOWNLOAD_DIR / filename
            sftp_client.get(
                str(remote_path),
                str(local_path),
                max_concurrent_prefetch_requests=64,
            )
            context.log.info(f"Downloaded {filename} to {local_path.parent}")
            downloaded_files.append(local_path)

    return downloaded_files


@asset(group_name=constants.GROUP_NAME, partitions_def=listrak_multi_partition)
def listrak_unzip(listrak_local_download: list[Path]) -> list[Path]:
    """Unzips local file to its csv."""
    f_array: list[Path] = []
    for f in listrak_local_download:
        if f.suffix == ".zip":
            with zipfile.ZipFile(f, "r") as zip_file:
                zip_file.extractall(f.parent)
            # assumes the file is a csv after unzipping
            # non-csv files will still be attempted in the upload asset
            f_array.append(f.with_suffix(".csv"))
        else:
            f_array.append(f)
    return f_array


@asset(group_name=constants.GROUP_NAME, partitions_def=listrak_multi_partition)
def listrak_s3_upload(
    context: AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
    listrak_unzip: list[Path],
) -> None:
    """Uploads csv to S3 bucket."""
    s3_client = new_s3_resource.get_client()
    error = None
    for f in listrak_unzip:
        try:
            s3_client.upload_file(
                str(f),
                common_constants.NEW_AWS_BUCKET,
                str(s3_path / f.name),
            )
        except FileNotFoundError as e:
            context.log.info(
                f"File not found: {e}, trying .txt extension instead"
            )
            local_path_txt = f.with_suffix(".txt")
            try:
                s3_client.upload_file(
                    str(local_path_txt),
                    common_constants.NEW_AWS_BUCKET,
                    str(s3_path / local_path_txt.name),
                )
            except FileNotFoundError as e:
                context.log.error(
                    f"File not found: {e}, unable to upload to S3."
                )
                error = e
    if error:
        context.log.error(f"Error uploading files to S3: {error}")
        raise error


@multi_asset(
    specs=[
        AssetSpec(
            key=f.get_archive_asset_key(),
            deps=[f.get_sling_asset_key()],
            automation_condition=AutomationCondition.eager(),
        )
        for f in ALL_LISTRAK_FILES.list_files()
    ],
    group_name=constants.GROUP_NAME,
    can_subset=True,
)
def listrak_multi_archive(
    context: AssetExecutionContext, new_s3_resource: s3.S3Resource
):
    """Archives matching file regex in s3."""
    s3_client = new_s3_resource.get_client()
    for k in context.selected_asset_keys:
        asset_key_str = k.to_user_string()
        try:
            s3_archive_file_regex(
                file_match=ALL_LISTRAK_FILES.get_from_key(asset_key_str)
                .get_filename()
                .replace("*", ".*"),
                s3_client=s3_client,
                source_path=s3_path,
                archive_path=s3_path / "archive",
            )
        except Exception as e:
            context.log.error(f"Error in archiving job {asset_key_str}: {e}")
        else:
            yield MaterializeResult(asset_key=k)


replication_config = {
    "source": "AWS_S3",
    "target": "SNOWFLAKE",
    "defaults": {
        "mode": "incremental",
        "object": "listrak.{stream_file_folder}_{stream_file_name}",
        "update_key": "_sling_loaded_at",
        "source_options": {
            "format": "csv",
        },
        "columns": {
            "*": "string",
        },
    },
    "streams": {
        f.get_stream(): {"object": f"listrak.{f.get_key()}"}
        for f in ALL_LISTRAK_FILES.list_files()
    },
    "env": {
        "SLING_LOADED_AT_COLUMN": "timestamp",
        "SLING_STREAM_URL_COLUMN": True,
    },
}


class CustomSlingTranslator(DagsterSlingTranslator):
    def get_asset_spec(
        self, stream_definition: Mapping[str, Any]
    ) -> AssetSpec:
        default_spec = super().get_asset_spec(stream_definition)
        this_file_obj = ALL_LISTRAK_FILES.get_from_stream(
            stream_definition["name"]
        )
        return default_spec.replace_attributes(
            key=AssetKey(this_file_obj.get_sling_asset_key()),
            group_name="listrak",
            deps=["listrak_s3_upload"],
            automation_condition=AutomationCondition.any_deps_updated().since_last_handled()
            & ~AutomationCondition.any_deps_in_progress()
            & ~AutomationCondition.in_progress(),
        )


@sling_assets(
    replication_config=replication_config,
    dagster_sling_translator=CustomSlingTranslator(),
    backfill_policy=BackfillPolicy.single_run(),
)
def listrak_email_sms_data(context, sling: SlingResource):
    yield from sling.replicate(context=context)
    for row in sling.stream_raw_logs():
        context.log.info(row)


listrak_email_sms_sftp_to_s3 = define_asset_job(
    name="listrak_email_sms_sftp_to_s3",
    selection=["listrak_local_download", "listrak_unzip", "listrak_s3_upload"],
)


listrak_email_sms_sftp_to_s3_schedule = build_schedule_from_partitioned_job(
    job=listrak_email_sms_sftp_to_s3,
    hour_of_day=8,
    minute_of_hour=0,
    default_status=env_id.default_schedule_status,
)
