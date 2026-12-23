"""In this module are tests for the module `definitions`."""

import contextlib
import datetime
import uuid

import pytest

import dagster
from sharkninja.amzn_sp import _account_info, _constants, definitions
from sharkninja.amzn_sp.assets import sales_by_zip
from sharkninja.common import snowflake as sn_snowflake

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.mark.parametrize(
    "schedule_fn,report_type",
    [
        (definitions._sales_daily_schedule, "sales"),
        (definitions._inventory_daily_schedule, "inventory"),
        (definitions._traffic_daily_schedule, "traffic"),
    ],
)
def test_daily_schedule(
    schedule_fn: dagster.ScheduleDefinition, report_type: str
) -> None:
    """Tests the daily schedule functions."""
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2025, 12, 15, 0, 5, tzinfo=datetime.UTC
        )
    )
    run_requests = schedule_fn(context)
    assert isinstance(run_requests, list)
    assert len(run_requests) == len(_account_info.ACCOUNTS)
    account_names = set()
    for request in run_requests:
        assert isinstance(request, dagster.RunRequest)
        assert isinstance(request.partition_key, dagster.MultiPartitionKey)
        snake_case_account_name = request.partition_key.keys_by_dimension[
            _constants.ACCOUNT
        ]
        account = _account_info.get_account_by_snake_case_name(
            snake_case_account_name
        )
        account_names.add(account.name)
        date_str = request.partition_key.keys_by_dimension[_constants.DATE]
        assert date_str == "2025-12-12"
        assert request.run_key == request.partition_key
        assert request.tags == {
            "amzn_sp_daily_report_type": report_type,
            "amzn_sp_daily_report_type_account": f"{report_type}_{snake_case_account_name}",
        }
    assert len(account_names) == len(_account_info.ACCOUNTS)


def test_traffic_hourly_schedule() -> None:
    """Tests the function `_traffic_hourly_schedule`."""
    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2025, 6, 24, 10, 7, tzinfo=datetime.UTC
        )
    )
    run_request = definitions._traffic_hourly_schedule(context)
    assert isinstance(run_request, dagster.RunRequest)
    assert run_request.partition_key == "2025-06-24-07:00"


def test_sales_by_zip_schedule_builds_run_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests the function `_sales_by_zip_schedule`."""
    FakeSnowflakeClient.clients = []
    FakeSnowflakeClient.results = [
        ("US", datetime.date(2025, 12, 20)),
        ("United Kingdom", datetime.date(2025, 12, 21)),
    ]
    connection = object()
    fake_resource = FakeSnowflakeResource(connection)
    fake_s3 = object()

    def fake_uuid4() -> uuid.UUID:
        return uuid.UUID("00000000-0000-0000-0000-000000000000")

    monkeypatch.setattr(uuid, "uuid4", fake_uuid4)
    monkeypatch.setattr(sn_snowflake, "Client", FakeSnowflakeClient)

    context = dagster.build_schedule_context(
        scheduled_execution_time=datetime.datetime(
            2025, 12, 22, 0, 0, tzinfo=datetime.UTC
        ),
        resources={
            "s3_resource": fake_s3,
            "snowflake": fake_resource,
        },
    )
    # The resources are passed via the context.
    # pylint: disable=no-value-for-parameter
    run_requests = definitions._sales_by_zip_schedule(context)
    # pylint: enable=no-value-for-parameter

    assert isinstance(run_requests, list)
    assert len(run_requests) == 2
    assert len(FakeSnowflakeClient.clients) == 1
    client = FakeSnowflakeClient.clients[0]
    assert client.log is context.log
    assert client.s3_resource is fake_s3
    assert client.data_set_def is sales_by_zip.DATA_SET_DEF
    assert client.connection is connection
    assert client.create_schema_called is True
    assert client.domain_script == "select_next_date_per_account"

    expected_tags = [
        {
            "amzn_sp_daily_report_type": "sales_by_zip",
            "amzn_sp_daily_report_type_account": "sales_by_zip_us",
        },
        {
            "amzn_sp_daily_report_type": "sales_by_zip",
            "amzn_sp_daily_report_type_account": "sales_by_zip_united_kingdom",
        },
    ]
    expected_keys = [
        {
            _constants.DATE: "2025-12-20",
            _constants.ACCOUNT: "us",
        },
        {
            _constants.DATE: "2025-12-21",
            _constants.ACCOUNT: "united_kingdom",
        },
    ]
    for request, tags, keys in zip(
        run_requests, expected_tags, expected_keys, strict=True
    ):
        assert isinstance(request, dagster.RunRequest)
        assert isinstance(request.partition_key, dagster.MultiPartitionKey)
        assert request.partition_key.keys_by_dimension == keys
        assert request.run_key == "00000000-0000-0000-0000-000000000000"
        assert request.tags == tags


class FakeSnowflakeResource:
    """Snowflake resource that returns a prepared connection."""

    def __init__(self, connection: object) -> None:
        self._connection = connection

    def get_connection(self) -> contextlib.AbstractContextManager[object]:
        """Connection context manager."""
        return contextlib.nullcontext(self._connection)


class FakeSnowflakeClient:
    """Snowflake client used for schedule tests."""

    clients: list["FakeSnowflakeClient"] = []
    results: list[tuple[str, datetime.date]] = []

    def __init__(
        self,
        log: dagster.DagsterLogManager,
        s3_resource: object,
        data_set_def: object,
        connection: object,
    ) -> None:
        self.log = log
        self.s3_resource = s3_resource
        self.data_set_def = data_set_def
        self.connection = connection
        self.create_schema_called = False
        self.domain_script = ""
        self.clients.append(self)

    def create_and_set_schema(self) -> None:
        """Schema creation indicator."""
        self.create_schema_called = True

    def execute_domain_script(
        self, name: str
    ) -> list[tuple[str, datetime.date]]:
        """Returns configured results."""
        self.domain_script = name
        return list(self.results)
