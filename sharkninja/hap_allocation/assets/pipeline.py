"""HAP allocation and forecast extracts, appended from S3 into Snowflake.

A file that does not load is not recorded, so the next run tries it again.
"""

import datetime
import io
import re
from typing import Any

import dagster_snowflake
from botocore import exceptions as botocore_exceptions
from dagster_aws import s3 as aws_s3
from snowflake.connector import errors as snowflake_errors

import dagster as dg
from sharkninja.common import constants
from sharkninja.hap_allocation import _constants, _extract, _snowflake

_FILE_PATTERN = re.compile(_constants.FILE_PATTERN)
_ASSET_KEY = dg.AssetKey(["hap_allocation_forecast"])


class LoadConfig(dg.Config):
    """Run options. skip_keys are S3 keys of extracts that can never load.

    The run records them as loaded without reading them.
    """

    skip_keys: list[str] = []


@dg.asset(
    name=_ASSET_KEY.path[-1],
    group_name=_constants.GROUP_NAME,
    compute_kind=constants.SNOWFLAKE,
    pool=_constants.POOL,
    check_specs=[
        dg.AssetCheckSpec(
            name=_constants.FRESHNESS_CHECK,
            asset=_ASSET_KEY,
            description=(
                "Warns when the newest HAP extract is older than "
                f"{_constants.MAX_EXTRACT_AGE}: HAP may have stopped exporting."
            ),
        ),
    ],
)
def hap_allocation_forecast_asset(
    context: dg.AssetExecutionContext,
    config: LoadConfig,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: aws_s3.S3Resource,
) -> dg.MaterializeResult:
    """Every row of every HAP extract, appended with its file and its time."""
    s3_client = new_s3_resource.get_client()
    extracts = _list_extracts(s3_client, context)
    if not extracts:
        # The freshness check reports an empty folder; the run has nothing
        # to fail on.
        context.log.warning(
            "No HAP extracts in s3://%s/%s",
            _constants.BUCKET,
            _constants.PREFIX,
        )
        return dg.MaterializeResult(
            metadata={"file_count": dg.MetadataValue.int(0)},
            check_results=[_freshness_check(extracts)],
        )

    database = _get_database()
    with snowflake.get_connection() as conn:
        client = _snowflake.Client(context.log, conn)
        client.create_and_set_schema()
        client.create_tables()

        new_extracts = _new_or_changed(extracts, client.get_loaded_etags())
        context.log.info(
            "%d of %d HAP extracts are new or changed",
            len(new_extracts),
            len(extracts),
        )

        to_load = _record_skipped(
            client, new_extracts, config.skip_keys, context
        )
        staged_rows, failures = _load_extracts(
            (client, database), s3_client, to_load, context
        )

    check_results = [_freshness_check(extracts)]
    if failures:
        _raise_for_failures(failures, check_results, context)

    return dg.MaterializeResult(
        metadata={
            "staged_row_count": dg.MetadataValue.int(staged_rows),
            "file_count": dg.MetadataValue.int(len(to_load)),
            "skipped_count": dg.MetadataValue.int(
                len(extracts) - len(new_extracts)
            ),
            "snowflake_table": dg.MetadataValue.text(
                f"{database}.{_constants.SCHEMA}.{_constants.TABLE}"
            ),
        },
        check_results=check_results,
    )


def _record_skipped(
    client: _snowflake.Client,
    new_extracts: list[_extract.Extract],
    skip_keys: list[str],
    context: dg.AssetExecutionContext,
) -> list[_extract.Extract]:
    """The extracts to load, after recording the ones in skip_keys as loaded.

    The run warns about a skip key that names no new extract: it can be a typo.
    """
    for extract in new_extracts:
        if extract.key in skip_keys:
            client.record_file(extract.key, extract.etag)
            context.log.warning("Recorded %s without loading it", extract.key)
    unmatched = set(skip_keys) - {e.key for e in new_extracts}
    if unmatched:
        context.log.warning(
            "skip_keys that name no new extract: %s", sorted(unmatched)
        )
    return [e for e in new_extracts if e.key not in skip_keys]


def _load_extracts(
    target: tuple[_snowflake.Client, str],
    s3_client: Any,
    extracts: list[_extract.Extract],
    context: dg.AssetExecutionContext,
) -> tuple[int, dict[str, str]]:
    """Rows staged from the extracts, and the reason each bad one failed.

    The target is the client and the database to stage into.
    """
    client, database = target
    staged_rows = 0
    failures: dict[str, str] = {}
    for extract in extracts:
        try:
            staged_rows += _load_extract(
                client, database, s3_client, extract, context
            )
        # Bad data, or a file moved after the listing. A lost connection
        # (OperationalError) still ends the run.
        except (
            RuntimeError,
            ValueError,
            snowflake_errors.ProgrammingError,
            botocore_exceptions.ClientError,
        ) as error:
            context.log.error("Could not load %s: %s", extract.key, error)
            failures[extract.key] = str(error)
    return staged_rows, failures


def _new_or_changed(
    extracts: list[_extract.Extract], loaded_etags: dict[str, str]
) -> list[_extract.Extract]:
    """The extracts not yet loaded, or re-sent with new contents."""
    return [e for e in extracts if loaded_etags.get(e.key) != e.etag]


def _raise_for_failures(
    failures: dict[str, str],
    check_results: list[dg.AssetCheckResult],
    context: dg.AssetExecutionContext,
) -> None:
    """Fails the run naming every extract that did not load.

    This path returns no MaterializeResult, so the error names failed checks.
    """
    for check in check_results:
        context.log.info(
            "Check %s %s: %s",
            check.check_name,
            "passed" if check.passed else "failed",
            check.metadata,
        )
    failed_checks = {
        c.check_name: c.metadata for c in check_results if not c.passed
    }
    raise RuntimeError(
        f"{len(failures)} HAP extracts did not load and will be tried "
        f"again next run: {failures}. Failed checks: {failed_checks or 'none'}"
    )


def _load_extract(
    client: _snowflake.Client,
    database: str,
    s3_client: Any,
    extract: _extract.Extract,
    context: dg.AssetExecutionContext,
) -> int:
    """Rows staged from one extract, after appending them to the table."""
    if not extract.name_is_plausible:
        raise RuntimeError(
            f"the name says {extract.extracted_at} but S3 last modified the "
            f"file at {extract.last_modified}, so the name is wrong"
        )

    csv_bytes = _download(s3_client, extract)
    extract_df = _extract.parse(csv_bytes, extract)

    if extract_df.empty:
        # Recorded so the next run does not download it again.
        client.record_file(extract.key, extract.etag)
        context.log.info("%s has no rows", extract.file_name)
        return 0

    duplicates = int(
        extract_df.duplicated(
            [c.upper() for c in _constants.KEY_COLUMNS]
        ).sum()
    )
    if duplicates:
        context.log.warning(
            "%s repeats %d business keys; the latest last_updated_at wins",
            extract.file_name,
            duplicates,
        )

    staged = client.stage(extract_df, database)
    client.load_file(extract.key, extract.etag)
    context.log.info("Appended %d rows from %s", staged, extract.file_name)
    return staged


def _freshness_check(extracts: list[_extract.Extract]) -> dg.AssetCheckResult:
    """Whether HAP is still exporting."""
    # A wrong future name would report the feed fresh until that time.
    plausible = [e for e in extracts if e.name_is_plausible]
    if not plausible:
        return dg.AssetCheckResult(
            check_name=_constants.FRESHNESS_CHECK,
            passed=False,
            severity=dg.AssetCheckSeverity.WARN,
            metadata={"newest_extract_at": "no extracts"},
        )
    # The name's extract time, not the S3 time, which a re-sync of old files
    # would refresh. The name is in UTC.
    newest = max(e.extracted_at for e in plausible).replace(
        tzinfo=datetime.UTC
    )
    age = _utc_now() - newest
    return dg.AssetCheckResult(
        check_name=_constants.FRESHNESS_CHECK,
        passed=age <= _constants.MAX_EXTRACT_AGE,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "newest_extract_at": newest.isoformat(),
            "hours_since_newest_extract": round(
                age / datetime.timedelta(hours=1), 1
            ),
        },
    )


def _list_extracts(
    s3_client: Any, context: dg.AssetExecutionContext
) -> list[_extract.Extract]:
    """Every HAP extract directly under the prefix, oldest first.

    Sub-folders are not listed, so an archived copy cannot load again.
    """
    extracts = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=_constants.BUCKET, Prefix=_constants.PREFIX, Delimiter="/"
    ):
        for obj in page.get("Contents", []):
            extract = _to_extract(obj, context)
            if extract:
                extracts.append(extract)
    return sorted(extracts, key=lambda e: (e.extracted_at, e.key))


def _to_extract(
    obj: dict[str, Any], context: dg.AssetExecutionContext
) -> _extract.Extract | None:
    """The extract for one S3 object, or None if it is not a HAP extract."""
    key: str = obj["Key"]
    file_name = key.rsplit("/", maxsplit=1)[-1]
    match = _FILE_PATTERN.match(file_name)
    if not match:
        if file_name:
            context.log.warning("Ignoring %s: not a HAP extract name", key)
        return None
    try:
        extracted_at = datetime.datetime.strptime(
            match.group(1), _constants.FILE_TIMESTAMP_FORMAT
        )
    except ValueError:
        context.log.warning("Ignoring %s: the timestamp is not a date", key)
        return None
    return _extract.Extract(
        key=key,
        etag=obj["ETag"],
        extracted_at=extracted_at,
        last_modified=obj["LastModified"],
    )


def _download(s3_client: Any, extract: _extract.Extract) -> bytes:
    """An extract's contents, if S3 still holds the listed version.

    A managed download retries each part; one read of a large file can time out.
    """
    buffer = io.BytesIO()
    s3_client.download_fileobj(_constants.BUCKET, extract.key, buffer)
    # Recording the listed ETag for replaced bytes would load them twice.
    head = s3_client.head_object(Bucket=_constants.BUCKET, Key=extract.key)
    if head["ETag"] != extract.etag:
        raise RuntimeError("S3 replaced the file during the run")
    return buffer.getvalue()


def _utc_now() -> datetime.datetime:
    """The current time, in UTC."""
    return datetime.datetime.now(datetime.UTC)


def _get_database() -> str:
    """Resolved SNOWFLAKE_DATABASE, upper-cased."""
    database = dg.EnvVar("SNOWFLAKE_DATABASE").get_value()
    if not database:
        raise RuntimeError(
            "SNOWFLAKE_DATABASE environment variable is not set or is empty"
        )
    return database.upper()
