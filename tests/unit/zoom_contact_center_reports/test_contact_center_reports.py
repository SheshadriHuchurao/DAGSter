from datetime import datetime, timedelta, timezone
from typing import Any, Generator

import pytest
import requests
from typing_extensions import Literal

import dagster
from sharkninja.zoom_contact_center_reports.assets import (
    agent_timecard,
    engagement,
)
from sharkninja.zoom_contact_center_reports.resources import (
    ZoomContactCenterResource,
)


class DummyZoomResource:
    # Minimal stand-in for the real Zoom resource, returning deterministic pages
    def __init__(
        self,
        pages: list[dict[str, Any]],
        agent_timecard_pages: list[dict[str, Any]] | None = None,
    ) -> None:
        self._pages = pages
        self._agent_timecard_pages = agent_timecard_pages or []

    def iter_historical_engagement_pages(
        self, start_date: str, end_date: str, page_size: int = 30
    ) -> Generator[dict[str, Any], None, None]:
        for page in self._pages:
            yield page

    def iter_historical_agent_timecard_pages(
        self, start_date: str, end_date: str, page_size: int = 30
    ) -> Generator[dict[str, Any], None, None]:
        for page in self._agent_timecard_pages:
            yield page


class DummyS3Client:
    # Captures put_object calls so we can assert S3 writes
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        self.puts.append(kwargs)


class DummyS3Resource:
    # Provides a get_client() that returns our dummy S3 client
    def __init__(self, client: DummyS3Client) -> None:
        self._client = client

    def get_client(self) -> DummyS3Client:
        return self._client


class DummyCursor:
    # Records executed SQL statements from the loader asset
    def __init__(self) -> None:
        self.executed: list[str] = []

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return []

    def __enter__(self) -> "DummyCursor":
        return self

    def __exit__(
        self, exc_type: type | None, exc: BaseException | None, tb: Any
    ) -> Literal[False]:
        return False


class DummyConnection:
    # Context manager wrapper for DummyCursor, mimicking Snowflake connection
    def __init__(self, cursor: DummyCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> DummyCursor:
        return self._cursor

    def __enter__(self) -> "DummyConnection":
        return self

    def __exit__(
        self, exc_type: type | None, exc: BaseException | None, tb: Any
    ) -> Literal[False]:
        return False


class DummySnowflakeResource:
    # Exposes get_connection() that returns our dummy connection/cursor
    def __init__(self, cursor: DummyCursor) -> None:
        self._cursor = cursor

    def get_connection(self) -> DummyConnection:
        return DummyConnection(self._cursor)


class MinimalLog:
    def info(self, msg: str) -> None:
        pass


class MinimalContext:
    # Lightweight stand-in for AssetExecutionContext
    def __init__(
        self,
        resources: dict[str, Any],
        partition_key: str,
        op_config: dict[str, Any],
    ) -> None:
        self.resources = resources
        self.partition_key = partition_key
        self.op_config = op_config
        self.log = MinimalLog()


def _asset_context(
    resources: dict[str, Any],
    partition_key: str,
    op_config: dict[str, Any],
) -> MinimalContext:
    # Build a minimal context sufficient for asset functions under test
    return MinimalContext(resources, partition_key, op_config)


def test_zoom_historic_engagement_to_s3_csv_writes_pages():
    # Two pages: first with 2 engagements, second with 1
    pages = [
        {"engagements": [{"engagement_id": "e1"}, {"engagement_id": "e2"}]},
        {"engagements": [{"engagement_id": "e3"}]},
    ]
    zoom_res = DummyZoomResource(pages)
    s3_client = DummyS3Client()
    s3_res = DummyS3Resource(s3_client)

    ctx = dagster.build_op_context(
        resources={
            "zoom_contact_center_resource": zoom_res,
            "new_s3_resource": s3_res,
        },
        partition_key="2025-02-10",
        config={
            "s3_bucket": "bucket",
            "s3_prefix": "prefix/sub",
            "list_key": "engagements",
            "field_names": ["engagement_id"],
        },
    )

    engagement.zoom_historic_engagement_to_s3_csv(ctx)
    assert len(s3_client.puts) == 2
    keys = [p["Key"] for p in s3_client.puts]

    assert keys[0].endswith("page_1.csv")
    assert keys[1].endswith("page_2.csv")

    # Validate CSV content: header row should be present
    bodies = [p["Body"].decode("utf-8") for p in s3_client.puts]
    header = bodies[0].splitlines()[0]
    assert "engagement_id" in header
    # Assert total engagement rows written across pages is 3
    total_rows = sum(len(b.splitlines()) - 1 for b in bodies)
    assert total_rows == 3


def test_zoom_historic_agent_timecard_to_s3_csv_writes_pages():
    pages = [
        {"users": [{"start_time": "t1"}, {"start_time": "t2"}]},
        {"users": [{"start_time": "t3"}]},
    ]
    zoom_res = DummyZoomResource(pages=[], agent_timecard_pages=pages)
    s3_client = DummyS3Client()
    s3_res = DummyS3Resource(s3_client)

    ctx = dagster.build_op_context(
        resources={
            "zoom_contact_center_resource": zoom_res,
            "new_s3_resource": s3_res,
        },
        partition_key="2025-02-10",
        config={},
    )

    agent_timecard.zoom_historic_agent_timecard_to_s3_csv(ctx)
    assert len(s3_client.puts) == 2
    keys = [p["Key"] for p in s3_client.puts]

    assert keys[0].endswith("page_1.csv")
    assert keys[1].endswith("page_2.csv")

    bodies = [p["Body"].decode("utf-8") for p in s3_client.puts]
    header = bodies[0].splitlines()[0]
    assert "users" in header
    assert "source_file_name" in header
    total_rows = sum(len(b.splitlines()) - 1 for b in bodies)
    assert total_rows == 3


def test_zoom_load_historic_agent_timecard_to_snowflake_executes_copy_sql():
    cursor = DummyCursor()
    sf_res = DummySnowflakeResource(cursor)

    ctx = dagster.build_op_context(
        resources={"snowflake": sf_res},
        partition_key="2025-02-10",
        config={},
    )

    agent_timecard.zoom_load_historic_agent_timecard_to_snowflake(ctx)
    copy_statements = [sql for sql in cursor.executed if "COPY INTO" in sql]
    assert copy_statements
    assert "historic_agent_timecard_2025-02-10" in copy_statements[-1]


def test_zoom_load_historic_engagement_to_snowflake_executes_copy_sql():
    cursor = DummyCursor()
    sf_res = DummySnowflakeResource(cursor)

    ctx = dagster.build_op_context(
        resources={"snowflake": sf_res},
        partition_key="2025-02-10",
        config={},
    )

    engagement.zoom_load_historic_engagement_to_snowflake(ctx)
    copy_statements = [sql for sql in cursor.executed if "COPY INTO" in sql]
    assert copy_statements
    assert "TRY_PARSE_JSON" in copy_statements[-1]


def test_iter_historical_engagement_pages_raises_on_429(monkeypatch):
    """Simulates a 429 response and asserts HTTPError after max retries."""

    class DummyResp:
        status_code = 429
        headers = {}
        text = "Rate limit exceeded"

        def json(self):
            return {"code": 429, "message": "Rate limit"}

        def raise_for_status(self):
            raise requests.HTTPError("429 Too Many Requests")

    # Patch requests.get used inside the resource
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: DummyResp())

    # Mock time.sleep to avoid actual delays during retries
    import time

    monkeypatch.setattr(time, "sleep", lambda seconds: None)

    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    monkeypatch.setattr(
        ZoomContactCenterResource,
        "headers",
        property(lambda self: {"Authorization": "Bearer test"}),
    )

    class DummyLog:
        def info(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

        def debug(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    with pytest.raises(requests.HTTPError):
        # Generator is lazy, must consume it to trigger the error
        generator = zr.iter_historical_engagement_pages(
            start_date="2025-02-10T00:00:00Z",
            end_date="2025-02-10T23:59:59Z",
        )
        # Consume generator to execute the code and raise error
        list(generator)


def test_parse_retry_after_with_numeric_seconds():
    """Test parsing Retry-After header with numeric seconds."""
    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    class DummyLog:
        def debug(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    assert zr._parse_retry_after("120") == 120.0
    assert zr._parse_retry_after("45.5") == 45.5
    assert zr._parse_retry_after("0") == 0.0


def test_parse_retry_after_with_iso8601_datetime():
    """Test parsing Retry-After header with ISO 8601 datetime format."""
    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    class DummyLog:
        def debug(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    future_time = datetime.now(timezone.utc) + timedelta(seconds=120)
    iso_string = future_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    result = zr._parse_retry_after(iso_string)

    # Should be approximately 120 seconds (allow small delta for execution time)
    assert 119.0 <= result <= 121.0


def test_parse_retry_after_with_invalid_format():
    """Test parsing Retry-After header with invalid format returns 0."""
    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    class DummyLog:
        def debug(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    # Invalid string that's neither a number nor a valid datetime
    assert zr._parse_retry_after("invalid") == 0.0
    assert zr._parse_retry_after("not-a-date") == 0.0
    assert zr._parse_retry_after("") == 0.0


def test_parse_retry_after_with_actual_zoom_datetime_format():
    """Test with the actual format returned by Zoom API that caused the original bug."""
    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    class DummyLog:
        def debug(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    test_datetime = "2026-08-23T00:00:00Z"
    result = zr._parse_retry_after(test_datetime)

    assert result >= 0.0


def test_429_retry_with_datetime_retry_after(monkeypatch):
    """Test that 429 responses with datetime Retry-After headers are handled correctly."""
    call_count = 0

    class DummyResp:
        def __init__(self):
            nonlocal call_count
            call_count += 1
            # First call returns 429, second call succeeds
            if call_count == 1:
                self.status_code = 429
                # Use the actual datetime format from the bug report
                self.headers = {"Retry-After": "2025-12-12T00:00:00Z"}
            else:
                self.status_code = 200
                self.headers = {}

        text = "Success"

        def json(self):
            if self.status_code == 429:
                return {"code": 429, "message": "Rate limit"}
            return {"next_page_token": "", "engagements": []}

        def raise_for_status(self):
            if self.status_code == 429:
                raise requests.HTTPError("429 Too Many Requests")

    # Patch requests.get to return our dummy response
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: DummyResp())

    # Mock time.sleep to avoid actual delays
    import time

    sleep_calls = []
    monkeypatch.setattr(
        time, "sleep", lambda seconds: sleep_calls.append(seconds)
    )

    zr = ZoomContactCenterResource(
        account_id="acct", client_id="cid", client_secret="secret"
    )

    monkeypatch.setattr(
        ZoomContactCenterResource,
        "headers",
        property(lambda self: {"Authorization": "Bearer test"}),
    )

    class DummyLog:
        def info(self, *_args, **_kwargs):
            pass

        def warning(self, *_args, **_kwargs):
            pass

        def debug(self, *_args, **_kwargs):
            pass

    zr._logger = DummyLog()

    # This should succeed after retrying once
    generator = zr.iter_historical_engagement_pages(
        start_date="2025-02-10T00:00:00Z",
        end_date="2025-02-10T23:59:59Z",
    )
    pages = list(generator)

    # Should have gotten one page (the successful response)
    assert len(pages) == 1

    # Should have slept once (for the 429 retry)
    assert len(sleep_calls) == 1

    # The sleep duration should be >= 0 (parsed from the datetime)
    assert sleep_calls[0] >= 0.0
