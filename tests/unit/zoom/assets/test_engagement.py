"""In this module are tests for the module `engagement`."""

import pytest

from sharkninja.zoom.assets import engagement
from tests.unit.zoom.assets import _common as test_common

# It is fine for tests to access protected members.
# pylint: disable=protected-access


class _StubParallelClient:
    """A stubbed `ParallelClient` that records initialization arguments."""

    def __init__(self) -> None:
        self.resource = object()
        self.endpoint_template = object()
        self.id_name = object()
        self.return_value: list[dict[str, object]] = []
        self.received_ids: list[str] | None = None

    def get_specific_entity_info(
        self, ids: list[str]
    ) -> list[dict[str, object]]:
        """Returns the predefined value while recording the passed IDs."""
        self.received_ids = ids
        return self.return_value


def test_engagements_json_fetches_entities(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that `engagements_json` fetches engagement entities."""
    stub_client = _StubParallelClient()
    stub_client.return_value = [
        {
            "start_time": "2024-04-01T00:00:00Z",
            "engagement_id": "123",
        }
    ]

    def _factory(
        resource: object, endpoint_template: object, id_name: object
    ) -> _StubParallelClient:
        stub_client.resource = resource
        stub_client.endpoint_template = endpoint_template
        stub_client.id_name = id_name
        return stub_client

    monkeypatch.setattr(engagement._zoom_api, "ParallelClient", _factory)

    zoom_resource = object()
    engagement_ids = ["abc", "xyz"]

    actual = engagement.engagements_json(zoom_resource, engagement_ids)

    assert actual == stub_client.return_value
    assert stub_client.resource is zoom_resource
    assert stub_client.endpoint_template == engagement._ENDPOINT_TEMPLATE
    assert stub_client.id_name == engagement._common.ENGAGEMENT_ID
    assert stub_client.received_ids == engagement_ids


def test_engagements_json_missing_start_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that `engagements_json` raises when `start_time` is missing."""
    stub_client = _StubParallelClient()
    stub_client.return_value = [
        {
            "engagement_id": "missing_start",
        }
    ]

    monkeypatch.setattr(
        engagement._zoom_api,
        "ParallelClient",
        lambda *args, **kwargs: stub_client,
    )

    with pytest.raises(
        RuntimeError,
        match=r"Engagement missing_start is missing its `start_time`.",
    ):
        engagement.engagements_json(object(), ["missing_start"])


def test_engagements_csv() -> None:
    """Tests `engagements_csv`."""
    engagements_json = [
        {
            "start_time": "2024-08-07T23:59:26Z",
            "duration": 959,
            "engagement_id": "xkxeQwoNS1KUVQZ626w7bQ",
            "channel_types": ["chat"],
            "consumers": [{"consumer_display_name": "Peter"}],
            "events": [
                {
                    "start_time": "2024-08-07T23:59:26Z",
                    "duration": 9,
                    "direction": "inbound",
                    "channel_type": "chat",
                    "channel": "messaging",
                    "channel_source": "web_chat",
                    "event_type": "Start",
                    "flow_id": "ugfw5vo7SvS_eZRcjQIHqg",
                    "flow_name": "Shark Web Chat - US",
                },
            ],
            "direction": "inbound",
            "flows": [
                {
                    "flow_id": "ugfw5vo7SvS_eZRcjQIHqg",
                    "flow_name": "Shark Web Chat - US",
                }
            ],
            "queues": [
                {
                    "queue_id": "ZWQ14144314DBB629336BE6C978AAFD3721",
                    "cc_queue_id": "qgMOG8U_ThCS045Un4Bmvw",
                    "queue_name": "US_Shark_Chat",
                }
            ],
            "channels": [
                {"channel": "messaging", "channel_source": "web_chat"}
            ],
            "queue_wait_type": "live_waiting",
            "flow_duration": 57,
            "waiting_duration": 900,
            "handling_duration": 0,
            "wrap_up_duration": 0,
            "voice_mail": 0,
            "transcript_url": (
                "https://www.zoom.us/v2/contact_center/engagements/"
                "transcripts/download/xkxeQwoNS1KUVQZ626w7bQ"
            ),
            "end_time": "2024-08-08T00:15:25Z",
            "talk_duration": 0,
        }
    ]
    expected_decoded_csv_data = (
        "start_time,end_time,duration,engagement_id,channels,"
        "direction,flows,queues,agents,queue_wait_type,talk_duration,"
        "flow_duration,waiting_duration,handling_duration,wrap_up_duration,"
        "voice_mail,dispositions,notes,transcript_url,survey_id\r\n"
        "2024-08-07T23:59:26Z,2024-08-08T00:15:25Z,959,"
        "xkxeQwoNS1KUVQZ626w7bQ,\"[{'channel': 'messaging', "
        "'channel_source': 'web_chat'}]\",inbound,\"[{'flow_id': "
        "'ugfw5vo7SvS_eZRcjQIHqg', 'flow_name': "
        "'Shark Web Chat - US'}]\",\"[{'queue_id': "
        "'ZWQ14144314DBB629336BE6C978AAFD3721', 'cc_queue_id': "
        "'qgMOG8U_ThCS045Un4Bmvw', 'queue_name': 'US_Shark_Chat'}]\""
        ",,live_waiting,0,57,900,0,0,0,,,"
        "https://www.zoom.us/v2/contact_center/engagements/transcripts/"
        "download/xkxeQwoNS1KUVQZ626w7bQ,\r\n"
    )
    test_common.test_csv_asset(
        engagement.engagements_csv, engagements_json, expected_decoded_csv_data
    )
