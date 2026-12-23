"""This module contains unit tests for the module `sales_by_zip`."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

# In order for a fixture to be used, a parameter name must be the same as the
# name of the fixture.
# pylint: disable=redefined-outer-name

import csv
import gzip
import json
import logging
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.amzn_sp import _account_info, _constants, _sp_api
from sharkninja.amzn_sp.assets import _common, sales_by_zip
from sharkninja.common import timestamp_utils, utils


def _build_context(
    account: _account_info.Account, date: str
) -> dagster.AssetExecutionContext:
    partition_key = dagster.MultiPartitionKey(
        {
            _constants.DATE: date,
            _constants.ACCOUNT: utils.to_snake_case(account.name),
        }
    )
    context = mock.Mock()
    context.log = logging.getLogger(__name__)
    context.partition_key = partition_key
    context.partition_keys = [partition_key]
    context.partition_key_range = dagster.PartitionKeyRange(
        partition_key, partition_key
    )
    snake_case_account = utils.to_snake_case(account.name)
    context.run_tags = {
        "dagster/asset_partition_range_start": f"{snake_case_account}|{date}",
        "dagster/asset_partition_range_end": f"{snake_case_account}|{date}",
    }
    return context


def _build_document_line(
    account: _account_info.Account, date: str, zip_code: Any
) -> str:
    record = {
        _common.START_DATE: date,
        _common.END_DATE: date,
        "marketplaceId": account.marketplace.marketplace_id,
        "metrics": [
            {
                "groupByKey": {
                    "asin": "ASIN1",
                    "shipToZipCode": zip_code,
                },
                "metrics": {
                    "shippedOrders": {
                        "shippedUnitsWithRevenue": {
                            "units": 3,
                            "value": {
                                _common.AMOUNT: 12,
                                _common.CURRENCY_CODE_CAMEL_CASE: (
                                    account.marketplace.currency_code
                                ),
                            },
                        }
                    },
                    "costs": {
                        "shippedCogs": {
                            _common.AMOUNT: 5,
                            _common.CURRENCY_CODE_CAMEL_CASE: (
                                account.marketplace.currency_code
                            ),
                        }
                    },
                },
            }
        ],
    }
    return json.dumps(record)


@pytest.fixture
def account() -> _account_info.Account:
    """Returns a sample account."""
    return _account_info.ACCOUNTS[0]


def test_fetch_records(
    monkeypatch: pytest.MonkeyPatch, account: _account_info.Account
) -> None:
    """Tests fetching records for multiple distributor views."""
    date = "2024-02-03"
    context = _build_context(account, date)
    lines = [
        _build_document_line(account, date, None),
        _build_document_line(account, date, "12345"),
    ]
    monkeypatch.setattr(
        sales_by_zip,
        "_get_document_contents",
        mock.Mock(return_value="\n".join(lines)),
    )

    records = sales_by_zip._fetch_records(context)

    assert date in records
    assert len(records[date]) == len(list(_sp_api.DistributorView)) * 2
    for record in records[date]:
        assert record[_common.CURRENCY_CODE_SNAKE_CASE] == (
            account.marketplace.currency_code
        )
        assert record[_common.ASIN] == "ASIN1"
        assert record[_common.DISTRIBUTOR_VIEW] in _sp_api.DistributorView
    zip_codes = {
        record[sales_by_zip._SHIP_TO_ZIP_CODE_SNAKE_CASE]
        for record in records[date]
    }
    assert "12345" in zip_codes
    assert sales_by_zip._MISSING in zip_codes


def test_fetch_records_returns_empty_on_not_yet_available(
    monkeypatch: pytest.MonkeyPatch, account: _account_info.Account
) -> None:
    """Ensures the fetch returns empty records when the report isn't ready."""
    date = "2024-02-03"
    context = _build_context(account, date)
    monkeypatch.setattr(
        sales_by_zip,
        "_get_document_contents",
        mock.Mock(
            side_effect=_sp_api.NotYetAvailableError("not yet available")
        ),
    )

    records = sales_by_zip._fetch_records(context)

    assert records == {date: []}


def test_fetch_records_logs_missing_asin(
    monkeypatch: pytest.MonkeyPatch,
    account: _account_info.Account,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Ensures missing ASINs are logged and skipped."""
    date = "2024-02-03"
    context = _build_context(account, date)
    record = {
        _common.START_DATE: date,
        _common.END_DATE: date,
        "marketplaceId": account.marketplace.marketplace_id,
        "metrics": [
            {
                "groupByKey": {
                    "asin": None,
                    "shipToZipCode": None,
                },
                "metrics": {
                    "shippedOrders": None,
                    "costs": None,
                },
            }
        ],
    }
    monkeypatch.setattr(
        sales_by_zip,
        "_get_document_contents",
        mock.Mock(return_value=json.dumps(record)),
    )

    caplog.set_level(logging.WARNING)
    records = sales_by_zip._fetch_records(context)

    assert records == {date: []}
    assert "ASIN is missing from a record." in caplog.text


def test_fetch_records_date_mismatch(
    monkeypatch: pytest.MonkeyPatch, account: _account_info.Account
) -> None:
    """Ensures mismatched date ranges raise an error."""
    date = "2024-02-03"
    context = _build_context(account, date)
    record = {
        _common.START_DATE: date,
        _common.END_DATE: "2024-02-04",
        "marketplaceId": account.marketplace.marketplace_id,
        "metrics": [],
    }
    monkeypatch.setattr(
        sales_by_zip,
        "_get_document_contents",
        mock.Mock(return_value=json.dumps(record)),
    )

    with pytest.raises(ValueError):
        sales_by_zip._fetch_records(context)


def test_get_document_contents(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the helper that fetches document contents."""
    instances: list[Any] = []

    class FakeClient:
        """Stand-in for the Data Kiosk client."""

        def __init__(
            self, _logger: logging.Logger, _account: _account_info.Account
        ) -> None:
            instances.append(self)

        def create_query(
            self,
            _date_range: timestamp_utils.DateRange,
            _distributor_view: _sp_api.DistributorView,
        ) -> str:
            """Returns a fake query ID."""
            return "query-id"

        def get_document_id(self, _query_id: str) -> str:
            """Returns a fake document ID."""
            return "document-id"

        def get_document_contents(self, _document_id: str) -> str:
            """Returns fake document contents."""
            return "contents"

    monkeypatch.setattr(sales_by_zip._data_kiosk, "Client", FakeClient)
    account = _account_info.ACCOUNTS[0]
    date_range = timestamp_utils.DateRange("2024-02-01", "2024-02-01")

    contents = sales_by_zip._get_document_contents(
        logging.getLogger(__name__),
        account,
        date_range,
        _sp_api.DistributorView.MANUFACTURING,
    )

    assert contents == "contents"
    assert len(instances) == 1


def test_extract_from_raw_record_missing_zip(
    account: _account_info.Account,
) -> None:
    """Tests missing ZIP code handling."""
    raw_record = {
        "groupByKey": {
            "asin": "ASIN1",
            "shipToZipCode": None,
        },
        "metrics": {
            "shippedOrders": {
                "shippedUnitsWithRevenue": {
                    "units": 4,
                    "value": {
                        _common.AMOUNT: 20,
                        _common.CURRENCY_CODE_CAMEL_CASE: (
                            account.marketplace.currency_code
                        ),
                    },
                }
            },
            "costs": {
                "shippedCogs": {
                    _common.AMOUNT: 7,
                    _common.CURRENCY_CODE_CAMEL_CASE: (
                        account.marketplace.currency_code
                    ),
                }
            },
        },
    }
    row = {_common.CURRENCY_CODE_SNAKE_CASE: account.marketplace.currency_code}

    sales_by_zip._extract_from_raw_record(raw_record, row)

    assert row["asin"] == "ASIN1"
    assert row[sales_by_zip._SHIP_TO_ZIP_CODE_SNAKE_CASE] == (
        sales_by_zip._MISSING
    )
    assert row["shipped_units"] == 4
    assert row["shipped_revenue"] == 20
    assert row["shipped_cogs"] == 7


def test_extract_from_raw_record_rejects_missing_literal() -> None:
    """Ensures the literal string "missing" is rejected."""
    raw_record = {
        "groupByKey": {
            "asin": "ASIN1",
            "shipToZipCode": sales_by_zip._MISSING,
        },
        "metrics": {
            "shippedOrders": {
                "shippedUnitsWithRevenue": {
                    "units": 1,
                    "value": {
                        _common.AMOUNT: 1,
                        _common.CURRENCY_CODE_CAMEL_CASE: "USD",
                    },
                }
            },
            "costs": {
                "shippedCogs": {
                    _common.AMOUNT: 1,
                    _common.CURRENCY_CODE_CAMEL_CASE: "USD",
                }
            },
        },
    }
    row = {_common.CURRENCY_CODE_SNAKE_CASE: "USD"}

    with pytest.raises(ValueError):
        sales_by_zip._extract_from_raw_record(raw_record, row)


def test_extract_from_raw_record_currency_mismatch() -> None:
    """Ensures currency mismatches raise an error."""
    raw_record = {
        "groupByKey": {
            "asin": "ASIN1",
            "shipToZipCode": "12345",
        },
        "metrics": {
            "shippedOrders": {
                "shippedUnitsWithRevenue": {
                    "units": 1,
                    "value": {
                        _common.AMOUNT: 1,
                        _common.CURRENCY_CODE_CAMEL_CASE: "CAD",
                    },
                }
            },
            "costs": {
                "shippedCogs": {
                    _common.AMOUNT: 1,
                    _common.CURRENCY_CODE_CAMEL_CASE: "USD",
                }
            },
        },
    }
    row = {_common.CURRENCY_CODE_SNAKE_CASE: "USD"}

    with pytest.raises(ValueError):
        sales_by_zip._extract_from_raw_record(raw_record, row)


def test_extract_from_raw_record_cogs_currency_mismatch() -> None:
    """Ensures shipped COGS currency mismatches raise an error."""
    raw_record = {
        "groupByKey": {
            "asin": "ASIN1",
            "shipToZipCode": "12345",
        },
        "metrics": {
            "shippedOrders": {
                "shippedUnitsWithRevenue": {
                    "units": 1,
                    "value": {
                        _common.AMOUNT: 1,
                        _common.CURRENCY_CODE_CAMEL_CASE: "USD",
                    },
                }
            },
            "costs": {
                "shippedCogs": {
                    _common.AMOUNT: 1,
                    _common.CURRENCY_CODE_CAMEL_CASE: "CAD",
                }
            },
        },
    }
    row = {_common.CURRENCY_CODE_SNAKE_CASE: "USD"}

    with pytest.raises(ValueError):
        sales_by_zip._extract_from_raw_record(raw_record, row)


def test_to_csv(account: _account_info.Account) -> None:
    """Tests CSV export."""
    row = {
        "date": "2024-02-03",
        _common.REGION: account.marketplace.region.value,
        _common.COUNTRY: account.marketplace.code,
        _common.MARKETPLACE_ID: account.marketplace.marketplace_id,
        _constants.ACCOUNT: account.name,
        _common.DISTRIBUTOR_VIEW: _sp_api.DistributorView.MANUFACTURING,
        _common.ASIN: "ASIN1",
        sales_by_zip._SHIP_TO_ZIP_CODE_SNAKE_CASE: "12345",
        "shipped_units": 1,
        "shipped_cogs": 5,
        "shipped_revenue": 10,
        _common.CURRENCY_CODE_SNAKE_CASE: account.marketplace.currency_code,
    }

    stream = sales_by_zip._to_csv([row])

    decompressed = gzip.decompress(stream.getvalue())
    content = decompressed.decode("utf-8")
    reader = csv.DictReader(content.splitlines())
    assert reader.fieldnames == list(sales_by_zip._FIELD_NAMES)
    rows = list(reader)
    assert len(rows) == 1
    assert rows[0][sales_by_zip._SHIP_TO_ZIP_CODE_SNAKE_CASE] == "12345"
