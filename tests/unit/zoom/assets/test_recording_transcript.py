"""In this module are tests for the module `recording_transcript`."""

from __future__ import annotations

import io
from unittest import mock

import pytest

import dagster
from sharkninja.common import partition_utils
from sharkninja.zoom.assets import _common, recording_transcript
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_recording_ids_channels() -> None:
    """Tests the asset `recording_ids_channels`."""
    context = dagster.build_asset_context(partition_key="2025-02-06")
    s3_resource = mock.Mock()
    snowflake_resource = mock.MagicMock()

    connection = mock.Mock()
    cursor = mock.Mock()
    cursor.fetchall.return_value = [("1", "voice")]
    connection.cursor.return_value = cursor
    snowflake_resource.get_connection.return_value.__enter__.return_value = (
        connection
    )

    with mock.patch(
        "sharkninja.zoom.assets.recording_transcript.sn_snowflake.Client"
    ) as client_cls:
        result = recording_transcript.recording_ids_channels(
            context, s3_resource, snowflake_resource
        )

    client_cls.assert_called_once_with(
        context.log,
        s3_resource,
        recording_transcript._RECORDING_TRANSCRIPTS,
        connection,
    )
    client_cls.return_value.create_table_declare_schema.assert_called_once_with()

    cursor.execute.assert_called_once()
    executed_query = cursor.execute.call_args.args[0]
    assert "recordings" in executed_query
    assert "recording_transcripts" in executed_query
    assert "2025-02-06 00:00:00+0000" in executed_query
    assert "2025-02-06 23:59:59+0000" in executed_query
    assert result == [("1", "voice")]


def test_recording_transcripts_json() -> None:
    """Tests the asset `recording_transcripts_json`."""
    ids_channels = [("r1", "voice"), ("r2", "voice"), ("r3", "video")]
    zoom_resource = mock.Mock()

    with mock.patch("sharkninja.zoom._zoom_api.ParallelClient") as client_cls:
        client_instance = client_cls.return_value
        client_instance.get_specific_entity_info.side_effect = [
            [
                {_common.RECORDING_ID: "r1", _common.CHANNEL: "voice"},
                {_common.RECORDING_ID: "r2", _common.CHANNEL: "voice"},
            ],
            [{_common.RECORDING_ID: "r3", _common.CHANNEL: "video"}],
        ]
        results = recording_transcript.recording_transcripts_json(
            ids_channels, zoom_resource
        )

    assert results == [
        {_common.RECORDING_ID: "r1", _common.CHANNEL: "voice"},
        {_common.RECORDING_ID: "r2", _common.CHANNEL: "voice"},
        {_common.RECORDING_ID: "r3", _common.CHANNEL: "video"},
    ]

    first_call = client_cls.call_args_list[0]
    assert first_call.args[0] is zoom_resource
    assert (
        first_call.args[1].template
        == "/contact_center/recording/transcripts/download/${identifier}?type=voice"
    )
    assert first_call.args[2] == _common.RECORDING_ID

    second_call = client_cls.call_args_list[1]
    assert (
        second_call.args[1].template
        == "/contact_center/recording/transcripts/download/${identifier}?type=video"
    )

    get_calls = client_instance.get_specific_entity_info.call_args_list
    assert get_calls[0].args[0] == ["r1", "r2"]
    assert get_calls[1].args[0] == ["r3"]


def test_recording_transcripts_csv() -> None:
    """Tests the asset `recording_transcripts_csv`."""
    transcripts_json = [
        {
            _common.RECORDING_ID: "abc",
            "transcript": "hello there",
            "ignored": "value",
        }
    ]
    expected = "recording_id,transcript\r\nabc,hello there\r\n"
    test_common.test_csv_asset(
        recording_transcript.recording_transcripts_csv,
        transcripts_json,
        expected,
    )


def test_recording_transcripts_s3(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the asset `recording_transcripts_s3`."""
    context = dagster.build_asset_context(partition_key="2025-02-06")
    s3_resource = mock.Mock()
    csv_stream = io.BytesIO()
    upload_mock = mock.Mock(return_value=None)
    monkeypatch.setattr(partition_utils, "upload_to_s3", upload_mock)

    recording_transcript.recording_transcripts_s3(
        context, s3_resource, csv_stream
    )

    upload_mock.assert_called_once_with(
        "2025-02-06",
        s3_resource,
        recording_transcript._RECORDING_TRANSCRIPTS,
        csv_stream,
    )


def test_recording_transcripts_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the asset `recording_transcripts_table`."""
    context = dagster.build_asset_context(partition_key="2025-02-06")
    s3_resource = mock.Mock()
    snowflake_resource = mock.Mock()
    copy_mock = mock.Mock()
    monkeypatch.setattr(
        partition_utils, "copy_partitions_into_table", copy_mock
    )

    recording_transcript.recording_transcripts_table(
        context, s3_resource, snowflake_resource
    )

    copy_mock.assert_called_once_with(
        context,
        s3_resource,
        snowflake_resource,
        recording_transcript._RECORDING_TRANSCRIPTS,
    )
