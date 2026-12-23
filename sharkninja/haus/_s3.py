"""S3 helper for Haus: uploads one run's records as a JSON snapshot."""

import datetime
import io
import json
import types
from typing import Any, Protocol, cast

from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, utils


class ModelResult(Protocol):
    """One run over every model: the records, and the models left out."""

    @property
    def records(self) -> list[dict[str, Any]]:
        """One dict per model that returned data."""

    @property
    def skipped(self) -> list[str]:
        """``country/product_line`` of models answering 404."""

    @property
    def failed(self) -> list[str]:
        """``country/product_line: reason`` of failed models."""


def upload_json_snapshot(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    s3_prefix: str,
    file_name: str,
    records: list[dict[str, Any]],
) -> str:
    """Uploads the records as one JSON array under a per-run folder.

    Each run keeps its own snapshot so Snowflake can be rebuilt from S3.

    Returns:
        The file path relative to ``s3_prefix`` (its stage-relative path).
    """
    run_timestamp = datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H-%M-%SZ"
    )
    relative_path = f"{run_timestamp}-{context.run_id}/{file_name}"
    key = f"{s3_prefix}/{relative_path}"

    body = io.BytesIO(json.dumps(records).encode())
    file_def = cast(division.FileDef, types.SimpleNamespace(path=key))
    utils.upload_to_s3(s3_resource, file_def, body, constants.NEW_AWS_BUCKET)
    context.log.info(
        "Uploaded %d records to s3://%s/%s",
        len(records),
        constants.NEW_AWS_BUCKET,
        key,
    )
    return relative_path


def upload_model_snapshot(
    context: dagster.AssetExecutionContext,
    s3_resource: s3.S3Resource,
    s3_prefix: str,
    file_name: str,
    result: ModelResult,
) -> str:
    """Uploads one run's per-model records and reports the models on the asset.

    The metadata shows in the UI, so a model dropping out is visible without
    logs.

    Returns:
        The file path relative to ``s3_prefix`` (its stage-relative path).
    """
    context.add_output_metadata(
        {
            "models_loaded": len(result.records),
            "models_loaded_keys": dagster.MetadataValue.json(
                [f"{r['country']}/{r['product_line']}" for r in result.records]
            ),
            "models_not_serving": dagster.MetadataValue.json(result.skipped),
            "models_failed": dagster.MetadataValue.json(result.failed),
        }
    )
    return upload_json_snapshot(
        context, s3_resource, s3_prefix, file_name, result.records
    )
