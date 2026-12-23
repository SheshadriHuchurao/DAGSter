"""In this module are tests for the module `interaction_detail`."""

from __future__ import annotations

import csv
import gzip
import io
import json
from typing import Any, Callable, cast
from unittest import mock

import pytest

import dagster
from sharkninja.zoom.assets import interaction_detail


def _detail_record() -> dict[str, Any]:
    """Returns an interaction-detail record with all required fields."""
    return {
        "interaction_id": "I1",
        "summary": {
            "evaluation_score": 1,
            "sentiment_score": 2.2,
            "engagement_score": 3.3,
        },
        "metrics": {
            "talk_to_listen_ratio": 4,
            "longest_monolog": 5,
            "talk_speed": 6,
            "filler_words": 7,
            "patience": 8,
        },
        "start_time": "2024-01-01T00:00:00Z",
        "duration": 30,
        "queue_id": "Q1",
        "queue_name": "Queue",
        "recording_url": "http://rec",
        "screen_recording_urls": ["http://screen1", "http://screen2"],
        "transcript_body": {
            "meeting_id": "m1",
            "account_id": "a1",
            "host_id": "h1",
            "recording_start": "rs",
            "recording_end": "re",
            "language": "en",
            "speakers": [
                {
                    "email_address": "agent@example.com",
                    "user_name": "agent_user",
                    "username": "agentuser",
                    "display_name": "Agent Display",
                }
            ],
            "items": [],
        },
        "language": "en",
        "interaction_summary": "ok",
        "interaction_info": {
            "from": "userA",
            "to": "userB",
            "interaction_id": "I1",
            "agent_name": "Agent",
            "consumer_name": "Consumer",
            "channel_type": "AUDIO",
            "evaluator_name": "Eval",
            "scorecard_name": "Score",
            "scorecard_id": "sid",
            "evaluator_user_id": "euid",
            "evaluation_score": 9.1,
            "evaluations": [],
            "associated_ids": [],
        },
        "screen_recording_status": "READY",
        "engagement_id": "E1",
        "silence_events": [],
        "crosstalk_events": [],
        "hold_events": [],
        "direction": "inbound",
        "analysis": {
            "topics": [],
            "indicators": [],
            "next_steps": [{"next_step": "Call back tomorrow"}],
            "good_questions": [],
        },
    }


def test_interaction_details_csv(capsys: pytest.CaptureFixture) -> None:
    """Tests `interaction_details_csv`."""
    records = [
        _detail_record(),
        {"interaction_id": "I2", "errorCode": 400},
        {"interaction_id": "I3"},
    ]
    asset = cast(
        Callable[
            [dagster.AssetExecutionContext, list[dict[str, Any]]], io.BytesIO
        ],
        interaction_detail.interaction_details_csv,
    )
    context = dagster.build_asset_context()
    io_object = asset(context, records)
    captured = capsys.readouterr()
    assert 'Error in record for "I2"' in captured.err
    assert (
        'Missing attribute in record for "I3".\n'
        'Error: \'The attribute "summary" is absent' in captured.err
    )
    decoded = gzip.decompress(io_object.getvalue()).decode()
    reader = csv.DictReader(io.StringIO(decoded))
    rows = list(reader)
    assert len(rows) == 1
    row = rows[0]
    assert row["interaction_id"] == "I1"
    assert row["summary_evaluation_score"] == "1"
    assert row["interaction_info_evaluation_score"] == "9.1"
    assert row["language"] == "en"
    assert row["transcript_body_language"] == "en"
    expected_urls = json.dumps(["http://screen1", "http://screen2"])
    assert row["screen_recording_urls"] == expected_urls


def test_interaction_details_s3() -> None:
    # The redacted twin of this asset carried the only coverage of the upload
    # wiring, and it is removed with the legacy redaction, so pin the surviving
    # one here: the data set it uploads under is what the Snowflake MERGE later
    # reads, and it must be the unredacted prefix.
    """Tests `interaction_details_s3`."""
    context = dagster.build_op_context(partition_key="2026-04-01")
    csv_formatted = io.BytesIO(b"csv")
    with mock.patch(
        "sharkninja.zoom.assets.interaction_detail.partition_utils.upload_to_s3"
    ) as upload_to_s3:
        upload_to_s3.return_value = None
        interaction_detail.interaction_details_s3(
            context, mock.sentinel.s3_resource, csv_formatted
        )
    upload_to_s3.assert_called_once()
    args = upload_to_s3.call_args.args
    assert args[0] == "2026-04-01"
    assert args[1] is mock.sentinel.s3_resource
    assert "interaction-details" in str(args[2].path)
    assert "redacted" not in str(args[2].path)
    assert args[3] is csv_formatted


def test_interaction_details_table() -> None:
    # This asset's materialisation is what triggers the standalone PII-redaction
    # pipeline (its key is named in pii_redaction config as source_asset_key),
    # so its wiring is load-bearing for redaction and not only for this table.
    """Tests `interaction_details_table`."""
    context = dagster.build_asset_context(partition_key="2026-04-01")
    with mock.patch(
        "sharkninja.zoom.assets.interaction_detail._common.merge"
    ) as merge:
        interaction_detail.interaction_details_table(
            context, mock.sentinel.s3_resource, mock.sentinel.snowflake
        )
    merge.assert_called_once()
    args = merge.call_args.args
    assert args[0] is context
    assert args[1] is mock.sentinel.s3_resource
    assert args[2] is mock.sentinel.snowflake
    assert "interaction-details" in str(args[3].path)
    assert "redacted" not in str(args[3].path)
