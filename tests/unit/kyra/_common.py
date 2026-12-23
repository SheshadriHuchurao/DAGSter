"""Stubs for testing the Kyra social posts ingestion without S3 or Snowflake."""

import contextlib
import datetime
import io
import logging
import pathlib
import types
from collections.abc import Callable
from typing import Any, cast
from unittest import mock

from sharkninja.kyra import _constants, _snowflake
from sharkninja.kyra.assets import social_media_posts

SQL_DIR = pathlib.Path(_snowflake.__file__).parent / "sql"
PROD_FEED = _constants.FEEDS[0]
STAGING_FEED = _constants.FEEDS[1]
NOW = datetime.datetime(2026, 11, 2, 12, 0, tzinfo=datetime.timezone.utc)
DATABASE = "TEST_DB"
HEADER = "post_id,platform,username,post_url\n1,tiktok,a,b\n"

Rows = list[tuple[Any, ...]] | Callable[["StubClient"], list[tuple]]


def render(stem: str, mapping: dict[str, str]) -> str:
    """Renders a domain SQL script the way BaseClient._execute_script does."""
    return SQL_DIR.joinpath(f"{stem}.sql").read_text().format_map(mapping)


def hourly(day: str, hhmm: str = "0030") -> str:
    """An hourly export file name."""
    return f"sharkninja_full_export_{day}-{hhmm}.csv"


def s3_object(
    name: str,
    hours_ago: float = 1,
    folder: str = _constants.EXPORT_PREFIX,
    size: int = 10,
) -> dict[str, Any]:
    """An S3 listing entry as boto3 returns it."""
    return {
        "Key": f"{folder}/{name}",
        "LastModified": NOW - datetime.timedelta(hours=hours_ago),
        "Size": size,
    }


class StubS3Client:
    """Lists the given objects and serves the same header for every file."""

    def __init__(
        self, objects: list[dict[str, Any]], header: str = HEADER
    ) -> None:
        self.objects = objects
        self.header = header
        self.header_bytes: bytes | None = None
        self.reads: list[dict[str, str]] = []

    def get_paginator(self, operation: str) -> Any:
        """A paginator yielding the objects as one page."""
        assert operation == "list_objects_v2"
        return types.SimpleNamespace(paginate=self._paginate)

    def _paginate(self, **request: str) -> list[dict[str, Any]]:
        prefix = request["Prefix"]
        return [
            {
                "Contents": [
                    o for o in self.objects if o["Key"].startswith(prefix)
                ]
            }
        ]

    def get_object(self, **request: str) -> dict[str, Any]:
        """The header bytes, recording what was asked for."""
        self.reads.append(
            {
                "bucket": request["Bucket"],
                "key": request["Key"],
                "range": request["Range"],
            }
        )
        body = (
            self.header.encode()
            if self.header_bytes is None
            else self.header_bytes
        )
        return {"Body": io.BytesIO(body)}


class StubClient:
    """Records the scripts run and replays canned rows for each."""

    def __init__(self, rows: dict[str, Rows] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.staged: list[dict[str, str]] = []
        self.created_schema = False
        self._rows = rows or {}

    def create_and_set_schema(self) -> None:
        """Records a request to create the schema."""
        self.created_schema = True

    def create_stage_from_resource(
        self, s3_resource: object, bucket: str, s3_prefix: str, stage_name: str
    ) -> None:
        """Records the bucket, prefix and name of the requested stage."""
        del s3_resource
        self.staged.append(
            {
                "bucket": bucket,
                "s3_prefix": s3_prefix,
                "stage_name": stage_name,
            }
        )

    def execute_domain_script(
        self, file_stem: str, field_mapping: dict[str, str] | None = None
    ) -> list[tuple]:
        """Renders the script, then replays rows. A callable gets this stub.

        Rendering fails on a placeholder the asset stopped passing.
        """
        mapping = field_mapping or {}
        self.calls.append((file_stem, mapping))
        render(file_stem, mapping)
        rows = self._rows.get(file_stem, [])
        return rows(self) if callable(rows) else list(rows)

    @property
    def scripts(self) -> list[str]:
        """The stems executed, in order."""
        return [stem for stem, _ in self.calls]

    def mappings(self, stem: str) -> list[dict[str, str]]:
        """Every mapping the asset passed to one script."""
        return [mapping for s, mapping in self.calls if s == stem]


def loaded_results(client: StubClient) -> list[tuple]:
    """select_copy_results rows saying every file in the last COPY loaded."""
    file_list = client.mappings("load_files")[-1]["file_list"]
    names = [n.strip(" '") for n in file_list.split(",")]
    return [(n, "LOADED", 100, 100, 0, None) for n in names]


def context() -> Any:
    """A stand-in for the asset execution context."""
    return cast(
        Any,
        types.SimpleNamespace(log=logging.getLogger("test")),
    )


def materialize(
    feed: _constants.Feed,
    s3_client: StubS3Client,
    rows: dict[str, Rows],
    is_prod: bool = True,
) -> tuple[StubClient, Any]:
    """A feed's asset run against stubs: the stub client and the result."""
    stub = StubClient(rows)
    snowflake = types.SimpleNamespace(
        get_connection=lambda: contextlib.nullcontext(object())
    )
    s3_resource = types.SimpleNamespace(get_client=lambda: s3_client)
    asset = social_media_posts.build_ingest_asset(feed)
    compute = cast(Any, asset.op.compute_fn).decorated_fn
    with contextlib.ExitStack() as stack:
        stack.enter_context(
            mock.patch.object(
                _snowflake,
                "KyraSnowflakeClient",
                return_value=stub,
            )
        )
        stack.enter_context(
            mock.patch.object(social_media_posts, "_now", return_value=NOW)
        )
        stack.enter_context(
            mock.patch.dict("os.environ", {"SNOWFLAKE_DATABASE": DATABASE})
        )
        stack.enter_context(
            mock.patch.object(
                social_media_posts, "_is_prod", return_value=is_prod
            )
        )
        result = compute(context(), s3_resource, snowflake)
    return stub, result
