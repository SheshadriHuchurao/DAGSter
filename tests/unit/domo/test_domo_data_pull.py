from unittest import mock

from dagster_aws import s3

from sharkninja.domo.assets._common import get_data_domo


def iter_lines(decode_unicode=False):
    return ["1,2,3"]


def get_client():
    client = mock.MagicMock()
    client.upload_file = lambda x, y, z: None
    return client


def mocked_requests_get(*args, **kwargs):
    class MockResponse:
        def __init__(self, iter_lines, status_code):
            self.iter_lines = iter_lines
            self.status_code = status_code
            self.encoding = "utf-8"

        def raise_for_status(self):
            pass

    return MockResponse(iter_lines, 200)


def mocked_requests_post(*args, **kwargs):
    class MockResponse:
        def __init__(self, json_data, status_code):
            self.json_data = json_data
            self.status_code = status_code

        def json(self):
            return self.json_data

        def raise_for_status(self):
            pass

    return MockResponse({"access_token": "12313"}, 200)


@mock.patch("requests.get", side_effect=mocked_requests_get)
@mock.patch("requests.post", side_effect=mocked_requests_post)
def test_the_hub_dataset_job(mocked_requests_get, mocked_requests_post):

    mock_s3_resource = mock.MagicMock(spec=s3.s3_resource)
    mock_s3_resource.get_client = get_client
    result = get_data_domo(mock_s3_resource, "123")
    mocked_requests_get.assert_called_once()
    assert result is None
