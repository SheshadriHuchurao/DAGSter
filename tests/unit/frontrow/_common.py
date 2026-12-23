"""In this module are helper functions for testing the FrontRow assets."""

import contextlib
import logging
import pathlib
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from sharkninja.frontrow import _constants as constants
from sharkninja.frontrow.assets import frontrow_ingestion

SQL_DIR = pathlib.Path(frontrow_ingestion.__file__).parent.parent / "sql"


def feed(name: str) -> constants.Feed:
    """Returns the feed with this name.

    By name and never by index into FEEDS: that tuple is a zone/dataset cross
    product, so inserting a dataset would silently retarget every assertion.
    """
    return next(f for f in constants.FEEDS if f.name == name)


MEDIA = feed("eu_media")
SALES = feed("eu_sales")
PRODUCTS = feed("eu_asin_sku")
NA_MEDIA = feed("na_media")


def render(stem: str, mapping: dict[str, str]) -> str:
    """Renders a domain SQL script the way BaseClient._execute_script does."""
    return SQL_DIR.joinpath(f"{stem}.sql").read_text().format_map(mapping)


def statements(sql: str) -> list[str]:
    """The script's statements, with comments and blank lines stripped."""
    body = "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    )
    return [s.strip() for s in body.split(";") if s.strip()]


class StubClient:
    """A client which records the scripts run and replays canned rows."""

    def __init__(self, rows: dict[str, list[tuple]] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.staged: list[dict[str, str]] = []
        self.created_schema = False
        self._rows = rows or {}

    def create_and_set_schema(self) -> None:
        """Records that the schema would have been created and selected."""
        self.created_schema = True

    def execute_domain_script(
        self, file_stem: str, field_mapping: dict[str, str] | None = None
    ) -> list[tuple]:
        """Records the call and replays whatever rows were canned for it.

        The template is rendered with the mapping it was actually given, so a
        placeholder the asset stops passing -- or one a script starts needing
        -- raises here rather than at 05:30 in production.
        """
        self.calls.append((file_stem, field_mapping or {}))
        render(file_stem, field_mapping or {})
        return self._rows.get(file_stem, [])

    def create_stage_from_resource(
        self,
        s3_resource: object,
        bucket: str,
        s3_prefix: str,
        stage_name: str,
    ) -> None:
        """Records the bucket and prefix the stage would have pointed at."""
        del s3_resource
        self.staged.append(
            {
                "bucket": bucket,
                "s3_prefix": s3_prefix,
                "stage_name": stage_name,
            }
        )

    @property
    def scripts(self) -> list[str]:
        """The stems executed, in order."""
        return [stem for stem, _ in self.calls]


class StubSnowflakeResource:
    """Hands out a connection without going anywhere near Snowflake."""

    def __init__(self) -> None:
        self.connections = 0

    @contextlib.contextmanager
    def get_connection(self) -> Iterator[object]:
        """Counts the connections opened and yields a placeholder."""
        self.connections += 1
        yield object()


def client(**rows: list[tuple]) -> Any:
    """A stub client which replays the given rows per script stem."""
    return cast(Any, StubClient(rows))


def counts(
    total: int, distinct: int, null_keys: int | None, run_rows: int
) -> Any:
    """The batch counts an asset would have read from the landing table."""
    return frontrow_ingestion._BatchCounts(  # pylint: disable=protected-access
        total, distinct, null_keys, run_rows
    )


def context() -> Any:
    """A stand-in for the asset execution context."""
    return cast(
        Any, SimpleNamespace(log=logging.getLogger("test"), run_id="run-77")
    )


def snowflake_client() -> frontrow_ingestion.FrontrowSnowflakeClient:
    """A real client over a placeholder connection."""
    return frontrow_ingestion.FrontrowSnowflakeClient(
        logger=logging.getLogger("test"), connection=cast(Any, object())
    )


def run_ingest(the_feed: constants.Feed, stub: Any) -> Any:
    """Runs a feed's ingest asset body against a caller-owned stub."""
    resource = SimpleNamespace(
        get_connection=lambda: contextlib.nullcontext(object())
    )
    asset = frontrow_ingestion.build_ingest_asset(the_feed)
    # The undecorated function, so the asset body runs without Dagster's
    # resource binding -- the point is the order of its Snowflake calls.
    compute = cast(Any, asset.op.compute_fn).decorated_fn
    with mock.patch.object(
        frontrow_ingestion, "FrontrowSnowflakeClient", return_value=stub
    ):
        return compute(context(), cast(Any, object()), cast(Any, resource))


def materialize(
    the_feed: constants.Feed, **rows: list[tuple]
) -> tuple[Any, Any]:
    """A feed's ingest asset run against stubs: the stub and the result."""
    stub = StubClient(rows)
    return stub, run_ingest(the_feed, cast(Any, stub))
