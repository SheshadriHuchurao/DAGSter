"""S3 helpers for direct boto3 usage in asset functions."""

import logging
import re
from typing import Any, Optional


def download_s3_bytes(s3_client: Any, bucket: str, key: str) -> bytes:
    """A single S3 object's contents as bytes."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return response["Body"].read()  # type: ignore[no-any-return]


def find_latest_s3_file_by_name(
    s3_client: Any,
    bucket: str,
    prefix: str,
    file_pattern: str,
    logger: Optional[logging.Logger] = None,
) -> Optional[str]:
    """Returns the lexicographically last S3 key matching *file_pattern* under *prefix*.

    Uses ``list_objects_v2`` pagination and matches each key's basename against
    *file_pattern* (a ``re`` pattern).  Returns ``None`` when no key matches.
    """
    matched_keys, total_scanned = list_s3_keys_by_pattern(
        s3_client, bucket, prefix, file_pattern
    )

    if not matched_keys:
        if logger:
            logger.warning(
                "No S3 keys matched pattern %r under %s/%s "
                "(%d keys scanned)",
                file_pattern,
                bucket,
                prefix,
                total_scanned,
            )
        return None

    matched_keys.sort()
    result = matched_keys[-1]
    if logger:
        logger.info(
            "Scanned %d key(s), matched %d; selected latest: %s",
            total_scanned,
            len(matched_keys),
            result,
        )
    return result


def list_s3_keys_by_pattern(
    s3_client: Any, bucket: str, prefix: str, file_pattern: str
) -> tuple[list[str], int]:
    """The S3 keys under *prefix* whose basename matches *file_pattern*, and the scanned count."""
    compiled = re.compile(file_pattern)
    matched_keys: list[str] = []
    total_scanned = 0
    continuation_token: Optional[str] = None

    while True:
        kwargs: dict[str, str] = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            kwargs["ContinuationToken"] = continuation_token

        response = s3_client.list_objects_v2(**kwargs)

        for obj in response.get("Contents", []):
            total_scanned += 1
            key: str = obj["Key"]
            basename = key.rsplit("/", maxsplit=1)[-1]
            if compiled.search(basename):
                matched_keys.append(key)

        if not response.get("IsTruncated"):
            break
        continuation_token = response.get("NextContinuationToken")

    return matched_keys, total_scanned


def get_s3_head(s3_client: Any, bucket: str, key: str) -> dict[str, Any]:
    """The head_object metadata of an S3 object, such as ETag and LastModified."""
    return s3_client.head_object(Bucket=bucket, Key=key)  # type: ignore[no-any-return]


def get_s3_etag(s3_client: Any, bucket: str, key: str) -> str:
    """The ETag header for an S3 object, useful for change detection."""
    return get_s3_head(s3_client, bucket, key)["ETag"]  # type: ignore[no-any-return]
