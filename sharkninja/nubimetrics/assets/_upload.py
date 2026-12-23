"""Uploading Nubimetrics JSON records to S3 for Snowflake to COPY from.

``utils.upload_to_s3`` is shaped around a ``division.FileDef`` dataset and a
ready-made byte stream, which does not fit an API module holding records in
memory or producing them lazily. This is that missing shape.

Module-local rather than in ``sharkninja/common``, matching how meltwater keeps
its own ``assets/_upload.py``. Only ``upload_json_array`` would be shared with
meltwater today; the newline-delimited path, the environment-scoped prefix and
the per-market ``scope`` all exist for this module's five-market fan-out. Moving
one function into ``common/`` would have meant refactoring a live pipeline to
serve a new one, so the duplication is deliberate. Extract it when a second
module genuinely needs the streaming path.

Two payload shapes, both loadable by a Snowflake JSON file format declared with
``STRIP_OUTER_ARRAY = TRUE``:

- ``upload_json_array`` serializes the whole list to one JSON array. Simple, and
  fine while a payload comfortably fits in memory.
- ``upload_ndjson`` streams an iterable to newline-delimited JSON through a
  temporary file, so neither the records nor the serialized body are ever all
  held at once. Use it when the row count is unbounded or vendor-driven.

``STRIP_OUTER_ARRAY`` only strips an outer array, so it leaves newline-delimited
objects alone; one file format serves both shapes.
"""

import collections.abc
import io
import json
import math
import pathlib
import tempfile
from typing import Any, NamedTuple, Optional

from dagster_aws import s3

import dagster
from sharkninja.common import constants, division, env_id, utils


# Colons are awkward in S3 keys, so this is hyphenated rather than the zulu
# format used elsewhere.
def _file_def(key: str) -> division.FileDef:
    """A file definition standing for one fully-formed S3 key.

    ``utils.upload_to_s3`` and ``utils.upload_file_to_s3`` are the shared upload
    path AGENTS.md requires, and both read the key from ``file_def.path``.
    FileDef declares ``path`` as ``init=False`` because its dataset subclasses
    derive it, so it has to be set after construction.

    A function rather than a subclass: apac_supply_chain subclasses FileDef for
    the same purpose and then suppresses too-few-public-methods, which a plain
    factory avoids entirely.
    """
    file_def = division.FileDef()
    object.__setattr__(file_def, "path", pathlib.PurePosixPath(key))
    object.__setattr__(file_def, "extension", "json")
    return file_def


class Destination(NamedTuple):
    """Where a staged payload goes: the resource, the prefix, and the name.

    One argument instead of four. The two staging wrappers previously took the
    resource, prefix, file name and scope as separate parameters, which tripped
    too-many-arguments and, worse, put two bare strings next to each other where
    a caller could transpose them silently. Grouping them also means a caller
    builds the destination once and reuses it for both payload shapes.

    Attributes:
        s3_resource: The Dagster S3 resource to upload through.
        s3_prefix: The prefix the Snowflake stage is created over.
        file_name: The object's file name inside the run-scoped path.
        scope: Distinguishes several callers inside ONE run - a market code,
            say. Without it two assets staging the same file name in one run
            compute the same key and overwrite each other.
    """

    s3_resource: s3.S3Resource
    s3_prefix: str
    file_name: str
    scope: Optional[str] = None


def run_scoped_relative_path(
    run_id: str, file_name: str, scope: Optional[str] = None
) -> str:
    """A stage-relative path unique to one run, and to one ``scope`` within it.

    Derived from the run id alone - deliberately NOT from the clock. A retried
    attempt keeps the same run id but would get a new timestamp, so a
    clock-derived key sent the retry to a path Snowflake's load history had
    never seen; the append-only COPY behind CATEGORIES would then load the same
    snapshot a second time. Keying on the run id makes a retry land on the same
    object, which the load history skips, while a genuinely new run still gets
    a new path.

    The cost is that S3 listings no longer sort chronologically. The Dagster run
    id is the useful handle anyway, and correctness outranks browsability here.

    ``scope`` separates several callers inside ONE run. A Dagster run id is
    shared by every asset in that run, and the timestamp has one-second
    resolution, so two assets uploading the same file name in the same run
    would otherwise compute the same key and silently overwrite each other.
    Pass whatever distinguishes them - a market code, a dataset name - or omit
    it when a run has only one caller per file name.

    Environment scoping is NOT applied here. This returns a path relative to
    a Snowflake stage, and the stage is created over the prefix, so an env
    segment added here would sit below it and leave the stage itself spanning
    environments. Scope the prefix instead - see ``env_scoped_prefix``.
    """
    prefix = f"{scope}/" if scope else ""
    return f"{prefix}{run_id}/{file_name}"


def env_scoped_prefix(prefix: str) -> str:
    """``prefix`` with the deployment environment in front.

    Matches every other S3 path builder in this repo. Applied to the PREFIX
    rather than the stage-relative path so the Snowflake stage is scoped too:
    a dev or branch-deployment stage then cannot see production files at all,
    and the two sets of objects can be lifecycled separately.

    ``env_id.path`` is ``prod``, ``stg``, or ``dev/<user>``.
    """
    return f"{env_id.path}/{prefix}"


def upload_json_array(
    s3_resource: s3.S3Resource,
    bucket: str,
    key: str,
    records: list[dict[str, Any]],
) -> int:
    """The record count, after staging the list as one JSON array.

    Holds the whole serialized body in memory, so prefer ``upload_ndjson``
    when the row count is not known to be small.
    """
    body = "[" + ",".join(_dump(record) for record in records) + "]"
    utils.upload_to_s3(
        s3_resource,
        _file_def(key),
        io.BytesIO(body.encode("utf-8")),
        bucket=bucket,
    )
    return len(records)


def upload_ndjson(
    s3_resource: s3.S3Resource,
    bucket: str,
    key: str,
    records: collections.abc.Iterable[dict[str, Any]],
) -> int:
    """The record count, after streaming the records as newline-delimited JSON.

    Written to a temporary file one record at a time and uploaded with
    ``upload_fileobj``, which multiparts large files. Peak memory is therefore
    one record plus boto3's part buffer, whatever the total size - as opposed
    to holding the record list, one serialized string of it, and a request body
    built from that string all at once.

    The temporary file is removed whether the upload succeeds, the upload
    fails, or the source iterable raises part-way through - the last of which
    is the common case while a vendor is rejecting the fetch.

    The trade is memory for disk, and the disk side is not free. The largest
    market-month measured over 100,000 listings at roughly 2.7 KB each, so one
    file can exceed 270 MB; five markets uploading concurrently inside one run
    can therefore exceed 1.3 GB of ephemeral disk, and a lookback-window run
    covering two months more again. Better than holding the same data in memory
    three times over, but a real ceiling: exhausting the ephemeral disk fails
    every concurrent market at once, so it needs checking against the container
    size rather than assumed. Feeding upload_fileobj a generator-backed
    file-like object would remove the ceiling, at the cost of a read-buffer
    adapter here.
    """
    count = 0
    # mkstemp rather than NamedTemporaryFile: the path is needed before the try
    # so the finally can always remove it, and NamedTemporaryFile would have to
    # be created, closed and reopened to get one - two create calls for a name.
    descriptor, name = tempfile.mkstemp(suffix=".json")
    temp_path = pathlib.Path(name)
    try:
        # The whole write-then-upload sequence sits inside the try: an
        # exception raised by `records` part-way through iteration must not
        # leave the file behind.
        with open(descriptor, "w", encoding="utf-8") as body:
            for record in records:
                body.write(_dump(record))
                body.write("\n")
                count += 1
        utils.upload_file_to_s3(
            s3_resource, _file_def(key), temp_path, bucket=bucket
        )
    finally:
        temp_path.unlink(missing_ok=True)
    return count


def stage_json_array(
    context: dagster.AssetExecutionContext,
    records: list[dict[str, Any]],
    destination: Destination,
) -> str:
    """The stage-relative path of a record list written as one JSON array.

    The asset-facing wrapper: it picks the bucket, builds the run-scoped key,
    logs and attaches the standard metadata. Domains called this identically,
    so it lives here rather than being copied per module.

    Pass ``scope`` when several assets in ONE run stage the same file name -
    without it they compute the same key and overwrite each other.
    """
    bucket = constants.NEW_AWS_BUCKET
    relative_path = run_scoped_relative_path(
        context.run_id, destination.file_name, scope=destination.scope
    )
    key = f"{destination.s3_prefix}/{relative_path}"
    count = upload_json_array(destination.s3_resource, bucket, key, records)
    context.log.info(f"Uploaded {count} records to s3://{bucket}/{key}")
    context.add_output_metadata({"record_count": count, "s3_key": key})
    return relative_path


def stage_ndjson(
    context: dagster.AssetExecutionContext,
    records: collections.abc.Iterable[dict[str, Any]],
    destination: Destination,
) -> tuple[str, int]:
    """The stage-relative path and record count of a streamed NDJSON payload.

    Returns the relative path and the record count. Takes an iterable rather
    than a list so an unbounded dataset is never held whole: a fetch generator
    is consumed one record at a time straight into the upload.

    Metadata is left to the caller, which usually has more to report than the
    count - and wants it attached before any validation that might raise.
    """
    bucket = constants.NEW_AWS_BUCKET
    relative_path = run_scoped_relative_path(
        context.run_id, destination.file_name, scope=destination.scope
    )
    key = f"{destination.s3_prefix}/{relative_path}"
    count = upload_ndjson(destination.s3_resource, bucket, key, records)
    context.log.info(f"Streamed {count} records to s3://{bucket}/{key}")
    return relative_path, count


def _dump(record: dict[str, Any]) -> str:
    """One record as strict JSON, with non-finite floats coerced to null.

    ``json.loads`` accepts the non-standard NaN, Infinity and -Infinity
    literals, and ``json.dumps`` re-emits them bare - so a vendor sending
    double.NaN for one field would put an invalid token in the file. Snowflake
    rejects it, and because the COPY uses ON_ERROR='ABORT_STATEMENT' the whole
    load fails, every retry identically.

    allow_nan=False makes json.dumps raise instead, which is caught here and
    turned into null: a single unusable number should cost that field, not the
    whole dataset. Raising would be the alternative, but the raw payload is
    stored alongside, so nothing is actually lost by nulling.
    """
    try:
        return json.dumps(record, allow_nan=False)
    except ValueError:
        return json.dumps(_finite_only(record), allow_nan=False)


def _finite_only(value: Any) -> Any:
    """``value`` with every non-finite float replaced by None, recursively."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _finite_only(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_finite_only(item) for item in value]
    return value
