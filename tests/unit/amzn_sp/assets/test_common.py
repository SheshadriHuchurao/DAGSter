"""This module contains unit tests for the module `_common`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

# In order for a fixture to be used, a parameter name must be the same as the
# name of the fixture.
# pylint: disable=redefined-outer-name

import gzip
import logging
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.amzn_sp import _account_info, _constants, _reports_api, _sp_api
from sharkninja.amzn_sp.assets import _common
from sharkninja.common import division, timestamp_utils, utils


class FakeClient:
    """Lightweight stand-in for the Selling Partner Reports API client."""

    date: str
    document_key: str

    def __init__(self, _logger: Any, account: _account_info.Account) -> None:
        """Stores the account used when created."""
        self.account = account

    def create_daily_report(
        self,
        _date_range: dagster.PartitionKeyRange,
        _report_type: _reports_api.ReportType,
        _distributor_view: _sp_api.DistributorView,
    ) -> str:
        """Returns a dummy report id."""
        return "a report id"

    def create_daily_traffic_report(
        self, _date_range: dagster.PartitionKeyRange
    ) -> str:
        """Returns a dummy traffic report id."""
        return "traffic report id"

    def get_report_document_id(self, _report_id: str) -> str:
        """Returns a dummy document id."""
        return "a document id"

    def get_document_contents(self, _doc_id: str) -> dict[str, Any]:
        """Returns static record data."""

        if self.document_key == "trafficByAsin":
            return {
                "trafficByAsin": [
                    {
                        "startDate": self.date,
                        "endDate": self.date,
                        "asin": "ASIN1",
                        "glanceViews": 5,
                    }
                ]
            }
        return {
            self.document_key: [
                {
                    "startDate": self.date,
                    "endDate": self.date,
                    "asin": "ASIN1",
                    "customerReturns": 1,
                    "orderedUnits": 2,
                    "shippedUnits": 3,
                    "orderedRevenue": {"amount": 100, "currencyCode": "USD"},
                    "shippedCogs": {"amount": 50, "currencyCode": "USD"},
                    "shippedRevenue": {"amount": 120, "currencyCode": "USD"},
                }
            ]
        }


@pytest.fixture
def single_account(monkeypatch: pytest.MonkeyPatch) -> _account_info.Account:
    """Limit accounts to a single entry for testing."""
    account = _account_info.ACCOUNTS[0]
    monkeypatch.setattr(_common._account_info, "ACCOUNTS", (account,))
    return account


def test_fetch_daily_records(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    single_account: _account_info.Account,
) -> None:
    """Tests the function `fetch_daily_records`."""
    monkeypatch.setattr(_common._reports_api, "Client", FakeClient)
    FakeClient.date = "2024-04-10"
    FakeClient.document_key = "salesByAsin"
    caplog.set_level(logging.INFO)
    partition_key = dagster.MultiPartitionKey(
        {
            _constants.DATE: FakeClient.date,
            _constants.ACCOUNT: utils.to_snake_case(single_account.name),
        }
    )
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = partition_key
    context.partition_keys = [partition_key]
    context.partition_key_range = dagster.PartitionKeyRange(
        partition_key, partition_key
    )
    context.run_tags = {
        "dagster/asset_partition_range_start": f"mexico_pca|{FakeClient.date}",
        "dagster/asset_partition_range_end": f"mexico_pca|{FakeClient.date}",
    }
    records = _common.fetch_daily_records(
        context, _reports_api.ReportType.SALES, FakeClient.document_key
    )
    assert len(records[FakeClient.date]) == len(list(_sp_api.DistributorView))
    for record in records[FakeClient.date]:
        assert (
            record[_common.REGION] == single_account.marketplace.region.value
        )
        assert record[_common.COUNTRY] == single_account.marketplace.code
        assert (
            record[_common.MARKETPLACE_ID]
            == single_account.marketplace.marketplace_id
        )
        assert record[_constants.ACCOUNT] == single_account.name
        assert record[_common.DISTRIBUTOR_VIEW] in _sp_api.DistributorView
        assert record["startDate"] == FakeClient.date
        assert record["endDate"] == FakeClient.date
        assert record["asin"] == "ASIN1"
    log_output = caplog.text
    assert f"Account: {single_account.name}" in log_output
    for view in _sp_api.DistributorView:
        assert f"Distributor view: {view}" in log_output


def test_fetch_traffic_records(
    monkeypatch: pytest.MonkeyPatch,
    single_account: _account_info.Account,
) -> None:
    """Tests the function `fetch_traffic_records`."""
    monkeypatch.setattr(_common._reports_api, "Client", FakeClient)
    FakeClient.date = "2024-04-10"
    FakeClient.document_key = "trafficByAsin"
    partition_key = dagster.MultiPartitionKey(
        {
            _constants.DATE: FakeClient.date,
            _constants.ACCOUNT: utils.to_snake_case(single_account.name),
        }
    )
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = partition_key
    context.partition_keys = [partition_key]
    context.partition_key_range = dagster.PartitionKeyRange(
        partition_key, partition_key
    )
    context.run_tags = {
        "dagster/asset_partition_range_start": f"mexico_pca|{FakeClient.date}",
        "dagster/asset_partition_range_end": f"mexico_pca|{FakeClient.date}",
    }
    records = _common.fetch_traffic_records(context)
    assert len(records[FakeClient.date]) == 1
    record = records[FakeClient.date][0]
    assert record[_constants.ACCOUNT] == single_account.name


def test_json_to_csv(single_account: _account_info.Account) -> None:
    """Tests the function `json_to_csv`."""
    date = "2024-04-10"
    context = dagster.build_asset_context(partition_key=date)
    raw_record = {
        "startDate": date,
        "endDate": date,
        "region": single_account.marketplace.region.value,
        "country": single_account.marketplace.code,
        "marketplace_id": single_account.marketplace.marketplace_id,
        "account": single_account.name,
        "distributor_view": _sp_api.DistributorView.MANUFACTURING,
        "asin": "ASIN1",
        "customerReturns": 1,
        "orderedUnits": 2,
        "orderedRevenue": {"amount": 100, "currencyCode": "USD"},
        "shippedCogs": {"amount": 50, "currencyCode": "USD"},
        "shippedRevenue": {"amount": 120, "currencyCode": "USD"},
    }

    output = _common.json_to_csv(
        context.log,
        [raw_record],
        (
            "customerReturns",
            "orderedUnits",
        ),
        (
            "orderedRevenue",
            "shippedCogs",
            "shippedRevenue",
        ),
    )
    decompressed = gzip.decompress(output.getvalue()).decode()
    expected_lines = [
        "date,region,country,marketplace_id,account,distributor_view,asin,"
        "customer_returns,"
        "ordered_units,ordered_revenue,shipped_cogs,"
        "shipped_revenue,currency_code",
        "2024-04-10,NA,US,ATVPDKIKX0DER,US,MANUFACTURING,"
        "ASIN1,1,2,100,50,120,USD",
    ]
    assert decompressed.strip().splitlines() == expected_lines


class FakeHourlyClient:
    """Lightweight stand-in for hourly report client."""

    timestamp: str

    def __init__(self, _logger: Any, account: _account_info.Account) -> None:
        """Stores the account used when the client is instantiated."""
        self.account = account

    def create_hourly_report(
        self,
        _time_range: dagster.PartitionKeyRange,
        _report_type: _reports_api.ReportType,
    ) -> str:
        """Returns a dummy report id."""
        return "a report id"

    def get_report_document_id(self, _report_id: str) -> str:
        """Returns a dummy document id."""
        return "a document id"

    def get_document_contents(self, _doc_id: str) -> dict[str, Any]:
        """Returns static hourly record data."""
        return {
            "reportData": [
                {
                    "startTime": timestamp_utils.hourly_partition_key_to_zulu_timestamp(
                        self.timestamp
                    ),
                    "endTime": timestamp_utils.hourly_partition_key_to_zulu_timestamp(
                        self.timestamp
                    ),
                    "asin": "ASIN1",
                    "orderedUnits": 2,
                    "orderedRevenue": 20,
                }
            ],
            "reportSpecification": {
                _reports_api.REPORT_OPTIONS: {
                    _common.CURRENCY_CODE_CAMEL_CASE: "USD"
                }
            },
        }


def test_fetch_hourly_records(
    monkeypatch: pytest.MonkeyPatch,
    single_account: _account_info.Account,
) -> None:
    """Tests the function `fetch_hourly_records`."""
    monkeypatch.setattr(_common._reports_api, "Client", FakeHourlyClient)
    FakeHourlyClient.timestamp = "2025-06-20-16:00"
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = FakeHourlyClient.timestamp
    context.partition_keys = [FakeHourlyClient.timestamp]
    context.partition_key_range = dagster.PartitionKeyRange(
        FakeHourlyClient.timestamp, FakeHourlyClient.timestamp
    )
    records = _common.fetch_hourly_records(
        context,
        _reports_api.ReportType.SALES_HOURLY,
    )
    assert len(records[FakeHourlyClient.timestamp]) == 1
    record = records[FakeHourlyClient.timestamp][0]
    assert record[_constants.ACCOUNT] == single_account.name


def test_json_to_csv_hourly(single_account: _account_info.Account) -> None:
    """Tests the function `json_to_csv_hourly`."""
    context = dagster.build_asset_context(partition_key="2025-06-20-16:00")
    raw_record = {
        _common.REGION: single_account.marketplace.region.value,
        _common.COUNTRY: single_account.marketplace.code,
        _common.MARKETPLACE_ID: single_account.marketplace.marketplace_id,
        _constants.ACCOUNT: single_account.name,
        _common.CURRENCY_CODE_SNAKE_CASE: "USD",
        "asin": "ASIN1",
        "startTime": "2025-06-20T16:00:00Z",
        "endTime": "2025-06-20T17:00:00Z",
        "orderedUnits": 2,
        "orderedRevenue": 20,
    }
    output = _common.json_to_csv_hourly(
        context.log,
        [raw_record],
        (
            "orderedUnits",
            "orderedRevenue",
        ),
    )
    decompressed = gzip.decompress(output.getvalue()).decode()
    expected_lines = [
        (
            "region,country,marketplace_id,account,asin,currency_code,"
            "start_time,end_time,ordered_units,ordered_revenue"
        ),
        (
            "NA,US,ATVPDKIKX0DER,US,ASIN1,USD,"
            "2025-06-20T16:00:00Z,2025-06-20T17:00:00Z,2,20"
        ),
    ]
    assert decompressed.strip().splitlines() == expected_lines


def test_define_data_set() -> None:
    """Tests the function ``define_data_set``."""
    data_set = _common.define_data_set("sample")
    assert isinstance(data_set, division.PartitionedDataSetDef)
    assert str(data_set.domain_name) == str(_constants.AMZN_SP)
    assert str(data_set.data_set_name) == "sample"


def test_json_to_csv_warnings(
    single_account: _account_info.Account, caplog: pytest.LogCaptureFixture
) -> None:
    """Tests warning messages emitted by ``json_to_csv``."""
    date = "2024-04-10"
    raw_record = {
        "startDate": date,
        "endDate": date,
        _common.REGION: single_account.marketplace.region.value,
        _common.COUNTRY: single_account.marketplace.code,
        _common.MARKETPLACE_ID: single_account.marketplace.marketplace_id,
        _constants.ACCOUNT: single_account.name,
        _common.DISTRIBUTOR_VIEW: _sp_api.DistributorView.MANUFACTURING,
        _common.ASIN: "ASIN1",
        "customerReturns": 1,
        "orderedRevenue": {
            "amount": 100,
            _common.CURRENCY_CODE_CAMEL_CASE: "USD",
            "unexpected": 3,
        },
        "extra": "value",
    }
    with caplog.at_level(logging.WARNING):
        _common.json_to_csv(
            logging.getLogger(__name__),
            [raw_record],
            ("customerReturns",),
            ("orderedRevenue",),
        )
    assert "Unexpected keys in field orderedRevenue" in caplog.text
    assert "Unexpected key in record: extra" in caplog.text


def test_json_to_csv_currency_mismatch(
    single_account: _account_info.Account,
) -> None:
    """Tests currency mismatch handling in ``json_to_csv``."""
    date = "2024-04-10"
    raw_record = {
        "startDate": date,
        "endDate": date,
        _common.REGION: single_account.marketplace.region.value,
        _common.COUNTRY: single_account.marketplace.code,
        _common.MARKETPLACE_ID: single_account.marketplace.marketplace_id,
        _constants.ACCOUNT: single_account.name,
        _common.DISTRIBUTOR_VIEW: _sp_api.DistributorView.MANUFACTURING,
        _common.ASIN: "ASIN1",
        "orderedRevenue": {
            "amount": 100,
            _common.CURRENCY_CODE_CAMEL_CASE: "USD",
        },
        "shippedRevenue": {
            "amount": 50,
            _common.CURRENCY_CODE_CAMEL_CASE: "EUR",
        },
    }
    with pytest.raises(AssertionError):
        _common.json_to_csv(
            logging.getLogger(__name__),
            [raw_record],
            (),
            ("orderedRevenue", "shippedRevenue"),
        )


class RetryHourlyClient(FakeHourlyClient):
    """Client that succeeds after a single failure."""

    calls = 0

    def get_document_contents(self, _doc_id: str) -> dict[str, Any]:
        """Raises on the first call to exercise retry logic."""
        self.__class__.calls += 1
        if self.calls == 1:
            raise _sp_api.DocumentRetrievalError("oops")
        return super().get_document_contents(_doc_id)


def test_fetch_hourly_records_retry(
    monkeypatch: pytest.MonkeyPatch, single_account: _account_info.Account
) -> None:
    """Tests retry logic in ``fetch_hourly_records``."""
    _ = single_account
    monkeypatch.setattr(_common._reports_api, "Client", RetryHourlyClient)
    RetryHourlyClient.timestamp = "2025-06-20-16:00"
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = RetryHourlyClient.timestamp
    context.partition_keys = [RetryHourlyClient.timestamp]
    context.partition_key_range = dagster.PartitionKeyRange(
        RetryHourlyClient.timestamp, RetryHourlyClient.timestamp
    )
    records = _common.fetch_hourly_records(
        context,
        _reports_api.ReportType.SALES_HOURLY,
    )
    assert len(records[RetryHourlyClient.timestamp]) == 1
    assert RetryHourlyClient.calls == 2


class FailingHourlyClient(FakeHourlyClient):
    """Client that always fails to fetch document."""

    def get_document_contents(self, _doc_id: str) -> dict[str, Any]:
        """Always raises to exceed retry limit."""
        raise _sp_api.DocumentRetrievalError("boom")


def test_fetch_hourly_records_retry_limit(
    monkeypatch: pytest.MonkeyPatch, single_account: _account_info.Account
) -> None:
    """Ensures ``fetch_hourly_records`` raises after too many retries."""
    _ = single_account
    monkeypatch.setattr(_common._reports_api, "Client", FailingHourlyClient)
    FailingHourlyClient.timestamp = "2025-06-20-16:00"
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = FailingHourlyClient.timestamp
    context.partition_keys = [FailingHourlyClient.timestamp]
    context.partition_key_range = dagster.PartitionKeyRange(
        FailingHourlyClient.timestamp, FailingHourlyClient.timestamp
    )
    with pytest.raises(RuntimeError):
        _common.fetch_hourly_records(
            context,
            _reports_api.ReportType.SALES_HOURLY,
        )


def _build_context(account: _account_info.Account) -> Any:
    """Builds a lightweight Dagster-like context for unit tests."""
    partition_key = SimpleNamespace(
        keys_by_dimension={
            _constants.ACCOUNT: utils.to_snake_case(account.name),
        }
    )
    return SimpleNamespace(
        log=logging.getLogger(__name__), partition_keys=[partition_key]
    )


def test_repeatedly_try_report_generation_succeeds_first_try(
    monkeypatch: pytest.MonkeyPatch, single_account: _account_info.Account
) -> None:
    """Ensures report generation succeeds immediately when documents are ready."""

    class ImmediateClient:
        """Client that provides documents without delay."""

        def __init__(
            self, _logger: logging.Logger, account: _account_info.Account
        ) -> None:
            """Stores the provided account for verification."""
            self.account = account

        def create_test_report(self, *_: Any) -> str:
            """Creates a report identifier that is immediately ready."""
            return "ready-report"

        def get_report_document_id(self, report_id: str) -> str:
            """Returns a fixed document id when given the expected report id."""
            assert report_id == "ready-report"
            return "doc-id"

        def get_document_contents(self, document_id: str) -> dict[str, str]:
            """Returns ready document contents for the supplied id."""
            assert document_id == "doc-id"
            return {"status": "ready"}

    monkeypatch.setattr(_common._reports_api, "Client", ImmediateClient)
    context = _build_context(single_account)

    result = _common._repeatedly_try_report_generation(
        context, "create_test_report", ("arg-one",)
    )

    assert result == {"status": "ready"}


def test_repeatedly_try_report_generation_retries_then_succeeds(
    monkeypatch: pytest.MonkeyPatch, single_account: _account_info.Account
) -> None:
    """Ensures the helper retries when documents are initially unavailable."""

    class EventuallyReadyClient:
        """Client that requires one retry before succeeding."""

        attempts = 0

        def __init__(
            self, _logger: logging.Logger, account: _account_info.Account
        ) -> None:
            """Stores the account for assertions during testing."""
            self.account = account

        def create_test_report(self, *_: Any) -> str:
            """Returns a static report id used in assertions."""
            return "retry-report"

        def get_report_document_id(self, report_id: str) -> str:
            """Returns a static document id after asserting the report id."""
            assert report_id == "retry-report"
            return "doc-id"

        def get_document_contents(self, document_id: str) -> dict[str, str]:
            """Raises once before returning ready contents."""
            assert document_id == "doc-id"
            EventuallyReadyClient.attempts += 1
            if EventuallyReadyClient.attempts == 1:
                raise _sp_api.NotYetAvailableError("not yet ready")
            return {"status": "ready after retry"}

    monkeypatch.setattr(_common._reports_api, "Client", EventuallyReadyClient)
    monkeypatch.setattr(_common.time, "sleep", lambda _seconds: None)
    context = _build_context(single_account)

    result = _common._repeatedly_try_report_generation(
        context, "create_test_report", ("arg-one",)
    )

    assert result == {"status": "ready after retry"}
    assert EventuallyReadyClient.attempts == 2


def test_repeatedly_try_report_generation_raises_after_time_limit(
    monkeypatch: pytest.MonkeyPatch, single_account: _account_info.Account
) -> None:
    """Ensures the helper fails when retries exceed the time limit."""

    class NeverReadyClient:
        """Client that never produces an available document."""

        def __init__(
            self, _logger: logging.Logger, account: _account_info.Account
        ) -> None:
            """Stores the account reference for completeness."""
            self.account = account

        def create_test_report(self, *_: Any) -> str:
            """Returns a static report id that never becomes ready."""
            return "never-report"

        def get_report_document_id(self, report_id: str) -> str:
            """Returns a static document id after validating the report id."""
            assert report_id == "never-report"
            return "doc-id"

        def get_document_contents(self, document_id: str) -> dict[str, str]:
            """Raises to simulate perpetual unavailability."""
            assert document_id == "doc-id"
            raise _sp_api.NotYetAvailableError("still not ready")

    sleep_mock = mock.Mock()
    monkeypatch.setattr(_common._reports_api, "Client", NeverReadyClient)
    monkeypatch.setattr(_common, "_48_HOURS_IN_SECONDS", 4)
    monkeypatch.setattr(_common, "_2_HOURS_IN_SECONDS", 1)
    monkeypatch.setattr(_common.time, "sleep", sleep_mock)
    context = _build_context(single_account)

    with pytest.raises(RuntimeError, match="Report document not available"):
        _common._repeatedly_try_report_generation(
            context, "create_test_report", ("arg-one",)
        )

    assert sleep_mock.call_count == 5
