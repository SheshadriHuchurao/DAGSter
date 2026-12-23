"""Tests for the Quilt.AI delivery sensor."""

import datetime
import re
from typing import Any, Final, Optional
from unittest import mock

import dagster
from sharkninja.quilt import definitions as quilt_definitions

_T01: Final = "quilt/2026-10-26/trends/T01.json"
_D01: Final = "quilt/2026-10-26/discourse/D01.json"
_FIRST_UPLOAD: Final = datetime.datetime(2026, 10, 26, tzinfo=datetime.UTC)


def test_first_listing_requests_a_run_keyed_by_its_fingerprint() -> None:
    """A first tick requests a run; folder markers do not change its key."""
    result = _evaluate(_fake_s3([_object(_T01)]))
    run_key = _run_key(result)
    assert isinstance(result, dagster.SensorResult)
    assert run_key == result.cursor
    assert re.fullmatch(r"[0-9a-f]{64}", run_key)

    with_markers = _fake_s3(
        [
            _object("quilt/2026-10-26/"),
            _object(_T01),
            _object("quilt/2026-10-26/_SUCCESS"),
        ]
    )
    assert _run_key(_evaluate(with_markers)) == run_key


def test_unchanged_listing_is_skipped() -> None:
    """A tick that sees the listing of the last requested run skips."""
    fake = _fake_s3([_object(_T01)])
    cursor = _run_key(_evaluate(fake))
    assert isinstance(_evaluate(fake, cursor=cursor), dagster.SkipReason)


def test_new_or_overwritten_file_requests_another_run() -> None:
    """A new ETag or a new file requests a run with a new key."""
    cursor = _run_key(_evaluate(_fake_s3([_object(_T01)])))
    overwritten = _fake_s3([_object(_T01, etag='"etag-2"')])
    added = _fake_s3([_object(_T01), _object(_D01)])
    overwritten_key = _run_key(_evaluate(overwritten, cursor=cursor))
    added_key = _run_key(_evaluate(added, cursor=cursor))
    assert overwritten_key != cursor
    assert added_key != cursor


def test_file_changed_back_to_earlier_contents_requests_a_new_run() -> None:
    """Contents A, then B, then A again request three distinct runs."""
    second = _FIRST_UPLOAD + datetime.timedelta(hours=1)
    third = _FIRST_UPLOAD + datetime.timedelta(hours=2)
    first_key = _run_key(_evaluate(_fake_s3([_object(_T01)])))
    second_key = _run_key(
        _evaluate(
            _fake_s3([_object(_T01, etag='"etag-2"', modified=second)]),
            cursor=first_key,
        )
    )
    third_key = _run_key(
        _evaluate(_fake_s3([_object(_T01, modified=third)]), cursor=second_key)
    )
    assert len({first_key, second_key, third_key}) == 3


def test_empty_prefix_is_skipped() -> None:
    """A tick skips when the prefix has no run files."""
    assert isinstance(_evaluate(_fake_s3([])), dagster.SkipReason)


def test_active_load_skips_without_listing() -> None:
    """A tick skips without an S3 call while a load is active."""
    fake = _fake_s3([_object(_T01)])
    result = _evaluate(fake, active_runs=["active-run"])
    assert isinstance(result, dagster.SkipReason)
    fake.get_client.assert_not_called()


def _object(
    key: str,
    etag: str = '"etag-1"',
    modified: datetime.datetime = _FIRST_UPLOAD,
) -> dict[str, Any]:
    """One S3 listing entry."""
    return {"Key": key, "ETag": etag, "LastModified": modified}


def _fake_s3(objects: list[dict[str, Any]]) -> mock.MagicMock:
    """An S3 resource whose client lists the given objects."""
    fake = mock.MagicMock()
    client = fake.get_client.return_value
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": objects}
    ]
    return fake


def _evaluate(
    fake: mock.MagicMock,
    cursor: Optional[str] = None,
    active_runs: Optional[list[str]] = None,
) -> dagster.SensorResult | dagster.SkipReason:
    """The sensor's result for one tick."""
    with dagster.DagsterInstance.local_temp() as instance:
        with mock.patch.object(
            dagster.DagsterInstance,
            "get_runs",
            return_value=active_runs or [],
        ):
            context = dagster.build_sensor_context(
                instance=instance, cursor=cursor
            )
            result = quilt_definitions.quilt_delivery_sensor(
                context, new_s3_resource=fake
            )
    assert isinstance(result, (dagster.SensorResult, dagster.SkipReason))
    return result


def _run_key(result: dagster.SensorResult | dagster.SkipReason) -> str:
    """The run key of the single run that a tick requested."""
    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests is not None
    assert len(result.run_requests) == 1
    run_key = result.run_requests[0].run_key
    assert run_key is not None
    return run_key
