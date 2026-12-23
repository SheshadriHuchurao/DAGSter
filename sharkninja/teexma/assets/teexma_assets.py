"""Dagster assets for the TEEXMA pipeline."""

import dataclasses
import datetime
import json
import pathlib
import shutil
import tempfile
import time
import uuid
from typing import Any, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, env_id, utils

from .. import _api, _constants, _extract, _snowflake

Manifest = dict[str, Any]


@dagster.asset(
    group_name=_constants.GROUP_NAME, compute_kind=common_constants.S3
)
def teexma_files_in_s3(
    context: dagster.AssetExecutionContext,
    new_s3_resource: s3.S3Resource,
) -> Manifest:
    """A full TEEXMA snapshot in S3, in one new run folder for each data set.

    One step extracts and uploads, so the local files never outlive it.
    """
    snapshot_dir = pathlib.Path(
        tempfile.mkdtemp(prefix=_constants.LOCAL_DIR_PREFIX)
    )
    try:
        client = _api.Client(
            dagster.EnvVar(_constants.USERNAME_ENV_VAR).get_value(),
            dagster.EnvVar(_constants.PASSWORD_ENV_VAR).get_value(),
            context.log,
        )
        _extract.extract_all(client, snapshot_dir, context.log)
        counts = _checked_counts(snapshot_dir)
        context.add_output_metadata(
            {
                data_set: dagster.MetadataValue.int(n)
                for data_set, n in counts.items()
            }
        )
        s3_client = new_s3_resource.get_client()
        bucket = common_constants.NEW_AWS_BUCKET
        run_folder = f"{time.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}"
        for data_set in _constants.DATA_SETS:
            prefix = f"{s3_prefix(data_set)}/{run_folder}"
            for file in sorted((snapshot_dir / data_set).glob("*.json.gz")):
                utils.upload_file_to_s3(
                    new_s3_resource,
                    _SnapshotFile(key=f"{prefix}/{file.name}"),
                    file,
                    bucket=bucket,
                )
            context.log.info(
                "Uploaded %s to s3://%s/%s", data_set, bucket, prefix
            )
        # A failed upload must keep the previous snapshot, so old run
        # folders are deleted only after every upload succeeds.
        for data_set in _constants.DATA_SETS:
            _delete_other_runs(s3_client, bucket, data_set, run_folder)
    finally:
        # Free text in the local files can name a person, so a failed cleanup
        # fails the step.
        shutil.rmtree(snapshot_dir)
    return {"run_folder": run_folder, "counts": counts}


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={"manifest": dagster.AssetIn("teexma_files_in_s3")},
)
def teexma_snowflake_stages(
    context: dagster.AssetExecutionContext,
    manifest: Manifest,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> Manifest:
    """Snowflake tables and stages for every TEEXMA data set."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_and_set_schema()
        for data_set in _constants.DATA_SETS:
            client.create_table(_constants.table_name(data_set))
            client.create_stage_from_env_vars(
                s3_prefix(data_set), _constants.stage_name(data_set)
            )
    return manifest


@dagster.asset(
    group_name=_constants.GROUP_NAME,
    compute_kind=common_constants.SNOWFLAKE,
    ins={"manifest": dagster.AssetIn("teexma_snowflake_stages")},
)
def teexma_load_to_snowflake(
    context: dagster.AssetExecutionContext,
    manifest: Manifest,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> None:
    """TEEXMA tables in Snowflake, replaced with the latest full snapshot."""
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        loaded = client.load_snapshot(
            manifest["run_folder"], manifest["counts"]
        )
    for data_set, count in loaded.items():
        context.log.info(
            "Loaded %d rows into %s", count, _constants.table_name(data_set)
        )


def s3_prefix(data_set: str) -> str:
    """The S3 prefix of a data set, scoped to the deployment environment.

    A dev or branch run then never touches production files.
    """
    return f"{env_id.path}/{_constants.S3_PREFIX}/{data_set}"


def _checked_counts(snapshot_dir: pathlib.Path) -> dict[str, int]:
    """The manifest row counts, after a check that every data set has files."""
    counts = json.loads(
        (snapshot_dir / _constants.MANIFEST_FILE).read_text(encoding="utf-8")
    )
    for data_set in _constants.DATA_SETS:
        has_files = any((snapshot_dir / data_set).glob("*.json.gz"))
        if not counts.get(data_set) or not has_files:
            raise _api.TeexmaError(f"The snapshot has no files for {data_set}")
    return cast(dict[str, int], counts)


def _delete_other_runs(
    s3_client: Any, bucket: str, data_set: str, run_folder: str
) -> None:
    """Deletes the files of other runs that are older than the keep window.

    Fails if S3 reports an object it could not delete.
    """
    prefix = f"{s3_prefix(data_set)}/"
    current = f"{prefix}{run_folder}/"
    cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(
        hours=_constants.S3_KEEP_RECENT_HOURS
    )
    keys = [
        obj["Key"]
        for page in s3_client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix
        )
        for obj in page.get("Contents", [])
        if not obj["Key"].startswith(current) and obj["LastModified"] < cutoff
    ]
    for start in range(0, len(keys), _constants.S3_DELETE_BATCH_SIZE):
        batch = keys[start : start + _constants.S3_DELETE_BATCH_SIZE]
        response = s3_client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": key} for key in batch]},
        )
        errors = response.get("Errors") or []
        if errors:
            first = errors[0]
            raise _api.TeexmaError(
                f"S3 did not delete {len(errors)} old snapshot files, e.g. "
                f"{first.get('Key')} ({first.get('Code')})"
            )


@dataclasses.dataclass(frozen=True)
class _SnapshotFile(division.FileDef):
    """A snapshot file in S3, at a key in a run folder."""

    key: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "path", pathlib.Path(self.key))
