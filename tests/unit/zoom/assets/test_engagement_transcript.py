"""In this module are tests for the module `engagement_transcript`."""

import gzip
import io
from typing import cast
from unittest.mock import Mock, patch

import dagster
from sharkninja.zoom.assets import engagement_transcript


def test_engagement_batches_for_transcripts() -> None:
    """Tests `engagement_batches_for_transcripts`."""
    # Mock Snowflake resource and connection
    mock_snowflake_resource = Mock()
    mock_conn = Mock()
    mock_cursor = Mock()
    mock_conn.cursor.return_value = mock_cursor

    # Set up context manager properly
    mock_connection_context = Mock()
    mock_connection_context.__enter__ = Mock(return_value=mock_conn)
    mock_connection_context.__exit__ = Mock(return_value=None)
    mock_snowflake_resource.get_connection.return_value = (
        mock_connection_context
    )

    # Mock the table existence check first (returns 1 meaning table exists)
    # Then mock the main query results
    mock_cursor.fetchone.return_value = (1,)  # Table exists
    mock_cursor.fetchall.return_value = [
        (
            "engagement1",
            "https://api.zoom.us/v2/contact_center/engagements/transcripts/download/transcript123",
        ),
        (
            "engagement2",
            "https://api.zoom.us/v2/contact_center/engagements/transcripts/download/transcript456",
        ),
    ]

    # Create context with partition key
    context = dagster.build_asset_context(partition_key="2024-01-15")

    # Mock the environment variable
    with patch.dict("os.environ", {"SNOWFLAKE_DATABASE": "TEST_DB"}):
        result = engagement_transcript.engagement_batches_for_transcripts(
            context, mock_snowflake_resource
        )

    # Verify results
    expected = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        },
        {
            "engagement_id": "engagement2",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript456"
            ),
        },
    ]

    assert result == expected

    # Verify SQL was executed 5 times (total debug query, transcripts debug query,
    # table check, main query, processed debug query)
    assert mock_cursor.execute.call_count == 5
    # The second call should have the partition date parameter
    second_call_args = mock_cursor.execute.call_args_list[1]
    assert second_call_args[0][1] == (
        "2024-01-15",
    )  # Check the parameters tuple
    # Mock cursor close is called once (main cursor only)
    assert mock_cursor.close.call_count == 1


def test_engagement_batches_for_transcripts_no_table() -> None:
    """Tests engagement_batches_for_transcripts when engagement_transcripts table doesn't exist."""
    # Mock Snowflake resource and connection
    mock_snowflake_resource = Mock()
    mock_conn = Mock()
    mock_cursor = Mock()
    mock_conn.cursor.return_value = mock_cursor

    # Set up context manager properly
    mock_connection_context = Mock()
    mock_connection_context.__enter__ = Mock(return_value=mock_conn)
    mock_connection_context.__exit__ = Mock(return_value=None)
    mock_snowflake_resource.get_connection.return_value = (
        mock_connection_context
    )

    # Mock the table existence check first (returns 0 meaning table doesn't exist)
    # Then mock the main query results
    mock_cursor.fetchone.return_value = (0,)  # Table doesn't exist
    mock_cursor.fetchall.return_value = [
        (
            "engagement1",
            "https://api.zoom.us/v2/contact_center/engagements/transcripts/download/transcript123",
        ),
    ]

    # Create context with partition key
    context = dagster.build_asset_context(partition_key="2024-01-15")

    # Mock the environment variable
    with patch.dict("os.environ", {"SNOWFLAKE_DATABASE": "TEST_DB"}):
        result = engagement_transcript.engagement_batches_for_transcripts(
            context, mock_snowflake_resource
        )

    # Verify results
    expected = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        },
    ]

    assert result == expected

    # Verify SQL was executed 4 times (total debug query, transcripts debug query,
    # table check, main query without exclusion)
    assert mock_cursor.execute.call_count == 4
    second_call_args = mock_cursor.execute.call_args_list[1]
    assert second_call_args[0][1] == (
        "2024-01-15",
    )  # Check the parameters tuple
    mock_cursor.close.assert_called_once()


def test_engagement_transcript_urls() -> None:
    """Tests `engagement_transcript_urls`."""
    engagement_batches = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        },
        {
            "engagement_id": "engagement2",
            "transcript_url": "",  # Empty URL should be filtered out
        },
        {
            "engagement_id": "engagement3",
            # No transcript_url key
        },
        {
            "engagement_id": "engagement4",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript456"
            ),
        },
    ]

    # Create a dagster context for the test
    context = dagster.build_asset_context(partition_key="2024-01-15")

    result = engagement_transcript.engagement_transcript_urls(
        context, engagement_batches
    )

    expected = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        },
        {
            "engagement_id": "engagement4",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript456"
            ),
        },
    ]

    assert result == expected


def test_engagement_transcripts_csv() -> None:
    """Tests `engagement_transcripts_csv`."""
    # Mock Zoom resource
    mock_zoom_resource = Mock()
    mock_zoom_resource.headers = {"Authorization": "Bearer test_token"}

    transcript_urls = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        }
    ]

    expected_decoded_csv_data = (
        "engagement_id,transcript_url,transcript_content\r\n"
        "engagement1,https://api.zoom.us/v2/contact_center/engagements/"
        "transcripts/download/transcript123,"
        '"Customer: Hello, I need help with my product."\r\n'
    )

    # Create a mock context for the test
    mock_context = dagster.build_asset_context(partition_key="2024-01-15")

    # Mock the download transcript function
    with patch(
        "sharkninja.zoom.assets.engagement_transcript._download_transcript"
    ) as mock_download:
        mock_download.return_value = (
            "Customer: Hello, I need help with my product."
        )

        # Call the asset directly with the context
        result = engagement_transcript.engagement_transcripts_csv(
            mock_context, mock_zoom_resource, transcript_urls
        )

    # Test the result
    byte_stream = cast(io.BytesIO, result)
    byte_stream.seek(0)  # Reset position for reading
    compressed = byte_stream.read()
    decompressed = gzip.decompress(compressed)
    decoded = decompressed.decode()
    assert decoded == expected_decoded_csv_data


@patch("sharkninja.zoom.assets.engagement_transcript._download_transcript")
def test_engagement_transcripts_csv_success(mock_download_transcript):
    """Tests `engagement_transcripts_csv` with successful download."""
    mock_zoom_resource = Mock()
    mock_zoom_resource.headers = {"Authorization": "Bearer test_token"}

    mock_download_transcript.return_value = (
        "Customer: Hello, I need help with my product.\n"
        "Agent: How can I assist you today?"
    )

    transcript_urls = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        }
    ]

    # Use Dagster's build_asset_context for proper context
    context = dagster.build_asset_context()

    result = engagement_transcript.engagement_transcripts_csv(
        context, mock_zoom_resource, transcript_urls
    )

    # Verify it's a BytesIO object with compressed CSV data
    assert isinstance(result, io.BytesIO)

    # Decompress and check content
    result.seek(0)
    compressed = result.read()
    decompressed = gzip.decompress(compressed)
    csv_content = decompressed.decode()

    # Should contain header and data row
    assert "engagement_id,transcript_url,transcript_content" in csv_content
    assert "engagement1" in csv_content
    assert "Customer: Hello, I need help with my product." in csv_content

    mock_download_transcript.assert_called_once_with(
        mock_zoom_resource, "transcript123", "engagement1"
    )


@patch("sharkninja.zoom.assets.engagement_transcript._download_transcript")
def test_engagement_transcripts_csv_not_found(mock_download_transcript):
    """Tests `engagement_transcripts_csv` with 404 response raises exception."""
    mock_zoom_resource = Mock()
    mock_zoom_resource.headers = {"Authorization": "Bearer test_token"}

    mock_download_transcript.side_effect = RuntimeError(
        "Transcript not found for engagement engagement1"
    )

    transcript_urls = [
        {
            "engagement_id": "engagement1",
            "transcript_url": (
                "https://api.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/transcript123"
            ),
        }
    ]

    context = dagster.build_asset_context()

    # Test that it raises a RuntimeError
    try:
        engagement_transcript.engagement_transcripts_csv(
            context, mock_zoom_resource, transcript_urls
        )
        assert False, "Expected RuntimeError to be raised"
    except RuntimeError as e:
        assert "Transcript not found for engagement engagement1" in str(e)


def test_engagement_transcripts_csv_invalid_url():
    """Tests `engagement_transcripts_csv` with invalid URL format raises exception."""
    mock_zoom_resource = Mock()
    mock_zoom_resource.headers = {"Authorization": "Bearer test_token"}

    transcript_urls = [
        {
            "engagement_id": "engagement1",
            "transcript_url": "https://invalid.url/no/transcript/id",
        }
    ]

    context = dagster.build_asset_context()

    # Test that it raises a RuntimeError
    try:
        engagement_transcript.engagement_transcripts_csv(
            context, mock_zoom_resource, transcript_urls
        )
        assert False, "Expected RuntimeError to be raised"
    except RuntimeError as e:
        assert (
            "Invalid transcript URL format for engagement engagement1"
            in str(e)
        )
