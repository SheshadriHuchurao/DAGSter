"""Unit tests for the Northbeam orders export asset."""

from __future__ import annotations

import datetime
import email.utils
import json
import os
import tempfile
from typing import Any
from unittest import mock

import pytest
import requests

import dagster
from sharkninja.common import snowflake
from sharkninja.northbeam import _constants, _snowflake
from sharkninja.northbeam.assets import orders
from tests.unit import conftest

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_ENVIRONMENT = {
    _constants.BASE_URL_ENV_VAR: "https://api-uat.northbeam.example/v2",
    _constants.API_KEY_ENV_VAR: "unit-test-key",
    _constants.DATA_CLIENT_ID_ENV_VAR: "unit-test-client",
}
_MODIFIED_AT = "2026-10-12T17:30:52.725000000Z"
_LATER_MODIFIED_AT = "2026-10-12T20:30:00.000000000Z"
_MODIFIED_AFTER = datetime.datetime(2026, 10, 12, 16, 30, tzinfo=datetime.UTC)
_DESTINATION = orders._destination(
    _ENVIRONMENT[_constants.BASE_URL_ENV_VAR],
    {"Data-Client-ID": _ENVIRONMENT[_constants.DATA_CLIENT_ID_ENV_VAR]},
)
_PRODUCTION_URL = "https://api.northbeam.io/v2"


def _order_payload(**overrides: Any) -> str:
    """A serialized order payload shaped like the query's output."""
    payload: dict[str, Any] = {
        "order_id": "abc-123",
        "customer_id": "def-456",
        "hashed_customer_email": "a" * 64,
        "time_of_purchase": "2024-01-15T01:23:45Z",
        "currency": "USD",
        "purchase_total": 100.0,
        "tax": 5.0,
        "shipping_cost": 1.0,
        "products": [
            {"id": "p-1", "name": "Blender", "quantity": 1, "price": 94.0}
        ],
        "customer_shipping_address": {
            "zip": "11111",
            "country_code": "USA",
        },
    }
    payload.update(overrides)
    return json.dumps(payload)


def _row(modified_at: str = _MODIFIED_AT, **overrides: Any) -> tuple[str, str]:
    """A query row: a serialized order payload and its modified_at."""
    return (_order_payload(**overrides), modified_at)


def _iso(text: str) -> str:
    """The timestamp text in the form the asset stores."""
    return datetime.datetime.fromisoformat(text).isoformat()


def _event(
    high_watermark: str | None, destination: str | None = _DESTINATION
) -> mock.MagicMock:
    """An earlier run's materialization event with the given watermark."""
    metadata: dict[str, dagster.MetadataValue] = {}
    if high_watermark is not None:
        metadata[_constants.HIGH_WATERMARK_KEY] = dagster.MetadataValue.text(
            high_watermark
        )
    if destination is not None:
        metadata[_constants.DESTINATION_KEY] = dagster.MetadataValue.text(
            destination
        )
    event = mock.MagicMock()
    event.asset_materialization.metadata = metadata
    return event


def _build_context(
    cursor_batches: list[list[tuple[str, str]]],
    latest_event: mock.MagicMock | None = None,
) -> dagster.AssetExecutionContext:
    """An asset context whose cursor yields the batches, after the given
    latest event."""
    resource, _, cursor = conftest.build_mock_snowflake_resource()
    cursor.fetchmany.side_effect = [*cursor_batches, []]
    instance = mock.MagicMock(spec=dagster.DagsterInstance)
    instance.get_latest_materialization_event.return_value = latest_event
    return dagster.build_asset_context(
        resources={"snowflake": resource}, instance=instance
    )


def _build_response(
    status_code: int = 200, headers: dict[str, str] | None = None
) -> mock.MagicMock:
    """A response double with the attributes that the export reads.

    A bare ``MagicMock`` returns a mock, not ``None``, for a missing header.
    """
    response = mock.MagicMock(spec=requests.Response)
    response.status_code = status_code
    response.text = "body"
    response.headers = headers or {}
    return response


def _build_session(**post_behaviour: Any) -> mock.MagicMock:
    """A session double whose ``post`` has the given behaviour.

    The asset's ``with`` block and the assertions use the same ``post`` mock.
    """
    session = mock.MagicMock()
    session.__enter__.return_value = session
    for name, value in post_behaviour.items():
        setattr(session.post, name, value)
    return session


def _materialize(
    context: dagster.AssetExecutionContext,
    config: orders.OrdersConfig | None = None,
) -> dict[str, Any]:
    """The asset's materialization metadata, narrowed from the untyped direct
    invocation."""
    result = orders.orders(context, config or orders.OrdersConfig())
    assert isinstance(result, dagster.MaterializeResult)
    assert result.metadata is not None
    return dict(result.metadata)


def _download(row_count: int, batch_count: int) -> snowflake.SpooledRows:
    """A downloaded result of the given size, for the progress counter."""
    return snowflake.SpooledRows(
        row_count=row_count, batch_count=batch_count, batches=iter([])
    )


def test_orders_sends_every_order_on_a_first_run() -> None:
    """A first run sends all orders and stores the newest modified_at."""
    context = _build_context([[_row(), _row(order_id="x")]])
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    post = session.post
    assert post.call_count == 1
    sent = post.call_args.kwargs["json"]
    assert [order["order_id"] for order in sent] == ["abc-123", "x"]
    assert metadata["orders_sent"] == 2
    assert metadata["batches_sent"] == 1
    assert metadata["modified_after"] == orders._EPOCH.isoformat()
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_MODIFIED_AT)
    assert metadata[_constants.DESTINATION_KEY] == _DESTINATION
    assert "unit-test-client" not in _DESTINATION


@pytest.mark.parametrize(
    "stored_destination",
    [
        orders._destination(
            "https://api-uat.northbeam.io/v2",
            {"Data-Client-ID": "unit-test-client"},
        ),
        orders._destination(
            _PRODUCTION_URL, {"Data-Client-ID": "another-client"}
        ),
        None,
    ],
    ids=["uat-host", "other-client", "no-destination"],
)
def test_orders_sends_everything_after_a_watermark_for_another_destination(
    stored_destination: str | None,
) -> None:
    """A watermark for another host or client does not apply, so the run sends
    all orders."""
    context = _build_context(
        [[_row()]], _event(_iso(_LATER_MODIFIED_AT), stored_destination)
    )
    environment = {
        **_ENVIRONMENT,
        _constants.BASE_URL_ENV_VAR: _PRODUCTION_URL,
    }
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, environment), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert metadata["modified_after"] == orders._EPOCH.isoformat()
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_MODIFIED_AT)
    assert metadata[_constants.DESTINATION_KEY] == orders._destination(
        _PRODUCTION_URL, {"Data-Client-ID": "unit-test-client"}
    )


def test_orders_resumes_from_the_watermark_less_the_overlap() -> None:
    """A later run reads back from the stored watermark by the overlap."""
    context = _build_context(
        [[_row(_LATER_MODIFIED_AT)]], _event(_iso(_MODIFIED_AT))
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    expected = (
        datetime.datetime.fromisoformat(_MODIFIED_AT)
        - _constants.MODIFIED_AT_OVERLAP
    )
    assert metadata["modified_after"] == expected.isoformat()
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_LATER_MODIFIED_AT)


def test_orders_keeps_the_watermark_when_nothing_changed() -> None:
    """A run with no changed orders sends nothing and keeps the watermark."""
    context = _build_context([], _event(_iso(_MODIFIED_AT)))
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    session.post.assert_not_called()
    assert metadata["orders_sent"] == 0
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_MODIFIED_AT)


def test_orders_never_moves_the_watermark_back() -> None:
    """Orders from the overlap do not lower the stored watermark."""
    context = _build_context(
        [[_row(_MODIFIED_AT)]], _event(_iso(_LATER_MODIFIED_AT))
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert session.post.call_count == 1
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_LATER_MODIFIED_AT)


def test_orders_sample_run_keeps_the_watermark() -> None:
    """A sample sends the newest orders but leaves the watermark as it was."""
    context = _build_context(
        [[_row(_LATER_MODIFIED_AT)]], _event(_iso(_MODIFIED_AT))
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ), mock.patch.object(
        _snowflake.Client,
        "stream_orders",
        autospec=True,
        side_effect=_snowflake.Client.stream_orders,
    ) as stream_orders:
        metadata = _materialize(context, orders.OrdersConfig(max_orders=20))

    stream_orders.assert_called_once_with(mock.ANY, mock.ANY, mock.ANY, 20)
    assert session.post.call_count == 1
    assert metadata["sample_run"] is True
    assert metadata[_constants.HIGH_WATERMARK_KEY] == _iso(_MODIFIED_AT)


def test_orders_first_sample_run_stores_no_watermark() -> None:
    """After a first sample, the next normal run still sends every order."""
    context = _build_context([[_row()]])
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context, orders.OrdersConfig(max_orders=1))

    assert metadata["orders_sent"] == 1
    assert _constants.HIGH_WATERMARK_KEY not in metadata


@pytest.mark.parametrize("max_orders", [0, -5])
def test_orders_rejects_a_max_orders_below_one(max_orders: int) -> None:
    """A sample of no orders or of a negative count fails before any query."""
    context = _build_context([[_row()]])
    with mock.patch.dict(os.environ, _ENVIRONMENT):
        with pytest.raises(dagster.Failure, match="max_orders"):
            orders.orders(context, orders.OrdersConfig(max_orders=max_orders))


def test_orders_runs_in_its_pool() -> None:
    """The pool lets a deployment limit stop manual runs from overlapping."""
    assert orders.orders.op.pool == _constants.POOL


def test_orders_sends_everything_after_an_event_without_a_watermark() -> None:
    """An earlier event without a watermark gives a full send."""
    context = _build_context([], _event(None))
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert metadata["modified_after"] == orders._EPOCH.isoformat()
    assert _constants.HIGH_WATERMARK_KEY not in metadata


def test_orders_rejects_a_watermark_that_is_not_a_timestamp() -> None:
    """The watermark goes into the SQL text, so other text fails the run."""
    context = _build_context([], _event("x' OR '1'='1"))
    with mock.patch.dict(os.environ, _ENVIRONMENT):
        with pytest.raises(ValueError):
            orders.orders(context, orders.OrdersConfig())


def test_orders_reuses_one_session_for_the_run() -> None:
    """A first run sends thousands of batches over one connection."""
    context = _build_context(
        [
            [_row()],
            [_row(order_id="second")],
        ]
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ) as session_factory:
        metadata = _materialize(context)

    assert session_factory.call_count == 1
    assert session.post.call_count == 2
    assert metadata["batches_sent"] == 2


def test_orders_closes_the_snowflake_connection_before_the_first_post() -> (
    None
):
    """The asset reads the whole result and closes the connection before the
    first POST, because a first run posts for hours."""
    resource, _, cursor = conftest.build_mock_snowflake_resource()
    cursor.fetchmany.side_effect = [[_row()], [_row(order_id="second")], []]
    connection_exit = resource.get_connection.return_value.__exit__
    instance = mock.MagicMock(spec=dagster.DagsterInstance)
    instance.get_latest_materialization_event.return_value = None
    context = dagster.build_asset_context(
        resources={"snowflake": resource}, instance=instance
    )
    state_at_each_post: list[tuple[bool, int]] = []

    def _post(*_: Any, **__: Any) -> mock.MagicMock:
        state_at_each_post.append(
            (connection_exit.called, cursor.fetchmany.call_count)
        )
        return _build_response()

    session = _build_session(side_effect=_post)
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert state_at_each_post == [(True, 3), (True, 3)]
    assert metadata["orders_sent"] == 2


def test_orders_closes_the_downloaded_result_when_a_batch_fails() -> None:
    """The temporary file that holds the result closes when the export
    fails, not when the failed run is garbage collected."""
    context = _build_context([[_row()], [_row(order_id="second")]])
    session = _build_session(return_value=_build_response(400))
    spool = tempfile.TemporaryFile()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ), mock.patch.object(orders.tempfile, "TemporaryFile", return_value=spool):
        with pytest.raises(dagster.Failure, match="rejected"):
            orders.orders(context, orders.OrdersConfig())

    assert session.post.call_count == 1
    assert spool.closed


def test_orders_closes_the_downloaded_result_when_the_connection_fails() -> (
    None
):
    """A connection that fails to commit or close after the download still
    leaves no temporary file open, and no order goes out."""
    resource, _, cursor = conftest.build_mock_snowflake_resource()
    cursor.fetchmany.side_effect = [[_row()], []]
    resource.get_connection.return_value.__exit__.side_effect = RuntimeError(
        "390114: Authentication token has expired."
    )
    instance = mock.MagicMock(spec=dagster.DagsterInstance)
    instance.get_latest_materialization_event.return_value = None
    context = dagster.build_asset_context(
        resources={"snowflake": resource}, instance=instance
    )
    session = _build_session(return_value=_build_response())
    spool = tempfile.TemporaryFile()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ), mock.patch.object(orders.tempfile, "TemporaryFile", return_value=spool):
        with pytest.raises(RuntimeError, match="390114"):
            orders.orders(context, orders.OrdersConfig())

    session.post.assert_not_called()
    assert spool.closed


def test_orders_logs_its_progress_against_the_downloaded_total() -> None:
    """The run log shows the orders to send, then the orders sent and
    remaining after each interval, then the totals."""
    context = _build_context(
        [[_row()], [_row(order_id="second")], [_row(order_id="third")]]
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ), mock.patch.object(
        _constants, "PROGRESS_LOG_INTERVAL_SECONDS", 0
    ), mock.patch.object(
        type(context), "log", new_callable=mock.PropertyMock
    ) as log:
        _materialize(context)

    info = [call.args for call in log.return_value.info.call_args_list]
    assert ("Found %d orders to send in %d batches", 3, 3) in info
    sent = [
        (args[1], args[2], args[4])
        for args in info
        if args[0].startswith("Sent %d of %d orders")
    ]
    assert sent == [(1, 3, 2), (2, 3, 1)]
    totals = [args[1:3] for args in info if args[0].startswith("Upserted")]
    assert totals == [(3, 3)]


def test_orders_logs_the_orders_not_sent_when_a_batch_fails() -> None:
    """A rejected batch fails the run. The run log shows how many orders went
    out before it."""
    context = _build_context([[_row()], [_row(order_id="second")]])
    session = _build_session(
        side_effect=[_build_response(), _build_response(400)]
    )
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ), mock.patch.object(
        type(context), "log", new_callable=mock.PropertyMock
    ) as log:
        with pytest.raises(dagster.Failure, match="rejected"):
            orders.orders(context, orders.OrdersConfig())

    log.return_value.warning.assert_called_once_with(
        "Stopped after %d of %d orders. %d orders were not sent", 1, 2, 1
    )


def test_progress_logs_sent_and_remaining_at_most_once_an_interval() -> None:
    """Progress shows at most once an interval, with the time left. The last
    batch shows no progress line, because the totals follow it."""
    logger = mock.Mock()
    with mock.patch.object(orders, "time") as clock:
        # The start, each of the 4 batches, and the end, in seconds.
        clock.monotonic.side_effect = [0.0, 30.0, 80.0, 100.0, 160.0, 161.0]
        with orders._Progress(logger, _download(2000, 4)) as progress:
            for _ in range(4):
                progress.add(500)

    assert logger.info.call_args_list == [
        mock.call("Found %d orders to send in %d batches", 2000, 4),
        mock.call(
            "Sent %d of %d orders (%.1f%%). %d remaining, about %s left",
            1000,
            2000,
            50.0,
            1000,
            datetime.timedelta(seconds=80),
        ),
        mock.call(
            "Upserted %d orders in %d batches in %s",
            2000,
            4,
            datetime.timedelta(seconds=161),
        ),
    ]
    logger.warning.assert_not_called()


def test_progress_logs_the_orders_not_sent_when_the_run_fails() -> None:
    """A failed run shows how many orders it did not send. The failure still
    reaches the caller."""
    logger = mock.Mock()
    with pytest.raises(dagster.Failure, match="rejected"):
        with orders._Progress(logger, _download(2000, 4)) as progress:
            progress.add(500)
            raise dagster.Failure(description="Northbeam rejected a batch")

    logger.info.assert_called_once_with(
        "Found %d orders to send in %d batches", 2000, 4
    )
    logger.warning.assert_called_once_with(
        "Stopped after %d of %d orders. %d orders were not sent",
        500,
        2000,
        1500,
    )


def test_orders_sends_credentials_in_headers() -> None:
    """The documented authentication headers accompany every request."""
    context = _build_context([[_row()]])
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        orders.orders(context, orders.OrdersConfig())

    post = session.post
    headers = post.call_args.kwargs["headers"]
    assert set(headers) == {
        "Authorization",
        "Data-Client-ID",
        "Content-Type",
    }
    assert headers["Content-Type"] == "application/json"
    assert post.call_args.args[0].endswith("/orders")


@pytest.mark.parametrize("country_code", ["MX", "ZZZ"])
def test_orders_fails_on_unmapped_country_code(country_code: str) -> None:
    """A code that the query does not map fails before posting."""
    context = _build_context(
        [
            [
                _row(
                    customer_shipping_address={
                        "zip": "11111",
                        "country_code": country_code,
                    }
                )
            ]
        ]
    )
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        with pytest.raises(dagster.Failure, match="alpha-3"):
            orders.orders(context, orders.OrdersConfig())

    session.post.assert_not_called()


def test_orders_tolerates_an_order_without_a_shipping_address() -> None:
    """The address guard skips orders the share has no address for."""
    context = _build_context([[_row(customer_shipping_address=None)]])
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert session.post.call_count == 1
    assert metadata["orders_sent"] == 1


def test_orders_raises_when_the_base_url_is_unset() -> None:
    """Without a host there is nowhere to export to."""
    context = _build_context([[_row()]])
    environment = dict(_ENVIRONMENT)
    environment.pop(_constants.BASE_URL_ENV_VAR)
    with mock.patch.dict(os.environ, environment, clear=True):
        with pytest.raises(dagster.Failure, match="NORTHBEAM_BASE_URL"):
            orders.orders(context, orders.OrdersConfig())


def test_orders_raises_when_credentials_are_unset() -> None:
    """A missing credential is named without its value being read back."""
    context = _build_context([[_row()]])
    environment = {
        _constants.BASE_URL_ENV_VAR: _ENVIRONMENT[_constants.BASE_URL_ENV_VAR]
    }
    with mock.patch.dict(os.environ, environment, clear=True):
        with pytest.raises(dagster.Failure) as failure:
            orders.orders(context, orders.OrdersConfig())

    assert _constants.API_KEY_ENV_VAR in str(failure.value)
    assert _constants.DATA_CLIENT_ID_ENV_VAR in str(failure.value)


def test_post_orders_retries_a_throttled_batch() -> None:
    """A 429 waits for the number of seconds in ``Retry-After``."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[
            _build_response(429, headers={"Retry-After": "7"}),
            _build_response(),
        ]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    assert session.post.call_count == 2
    sleep.assert_called_once_with(7.0)


def test_post_orders_retries_a_transport_failure() -> None:
    """A lost response is safe to repeat, since ``/orders`` upserts on
    ``order_id``."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[requests.exceptions.Timeout(), _build_response()]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    assert session.post.call_count == 2
    sleep.assert_called_once_with(_constants.INITIAL_BACKOFF_SECONDS)


def test_post_orders_does_not_retry_a_rejected_batch() -> None:
    """A 400 means the payload is wrong, so repeating it cannot help."""
    context = dagster.build_asset_context()
    session = _build_session(return_value=_build_response(400))
    with mock.patch.object(orders.time, "sleep") as sleep:
        with pytest.raises(dagster.Failure, match="rejected"):
            orders._post_orders(
                context, session, "https://host/orders", {}, [{}]
            )

    assert session.post.call_count == 1
    sleep.assert_not_called()


def test_post_orders_gives_up_after_the_attempt_budget() -> None:
    """Persistent server errors use all attempts and fail the run."""
    context = dagster.build_asset_context()
    session = _build_session(return_value=_build_response(503))
    with mock.patch.object(orders.time, "sleep"):
        with pytest.raises(dagster.Failure, match="No 200 response"):
            orders._post_orders(
                context, session, "https://host/orders", {}, [{}]
            )

    assert session.post.call_count == _constants.MAX_ATTEMPTS_PER_BATCH


def test_post_orders_backs_off_when_retry_after_is_unusable() -> None:
    """A non-numeric ``Retry-After`` falls back to the exponential delay."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[
            _build_response(503, headers={"Retry-After": "soon"}),
            _build_response(),
        ]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    sleep.assert_called_once_with(_constants.INITIAL_BACKOFF_SECONDS)


def test_post_orders_waits_until_an_http_date_retry_after() -> None:
    """An HTTP-date ``Retry-After`` one minute ahead waits one minute."""
    context = dagster.build_asset_context()
    now = datetime.datetime(2026, 10, 22, 15, 0, 0, tzinfo=datetime.UTC)
    retry_at = now + datetime.timedelta(seconds=60)
    session = _build_session(
        side_effect=[
            _build_response(
                503,
                headers={
                    "Retry-After": email.utils.format_datetime(
                        retry_at, usegmt=True
                    )
                },
            ),
            _build_response(),
        ]
    )
    with mock.patch.object(orders, "datetime") as clock:
        clock.datetime.now.return_value = now
        clock.UTC = datetime.UTC
        with mock.patch.object(orders.time, "sleep") as sleep:
            orders._post_orders(
                context, session, "https://host/orders", {}, [{}]
            )

    sleep.assert_called_once_with(60.0)


@pytest.mark.parametrize(
    "retry_after",
    ["Wed, 21 Oct 2015 07:28:00 GMT", "Wed, 21 Oct 2015 07:28:00 -0000"],
    ids=["gmt", "no-zone"],
)
def test_post_orders_retries_at_once_after_a_past_http_date(
    retry_after: str,
) -> None:
    """An HTTP-date in the past means that the next attempt can start now."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[
            _build_response(429, headers={"Retry-After": retry_after}),
            _build_response(),
        ]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    sleep.assert_called_once_with(0.0)


def test_post_orders_retries_at_once_on_a_zero_retry_after() -> None:
    """A ``Retry-After`` of 0 is a valid delay, not a missing header."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[
            _build_response(429, headers={"Retry-After": "0"}),
            _build_response(),
        ]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    sleep.assert_called_once_with(0.0)


@pytest.mark.parametrize(
    "retry_after",
    [
        "NaN",
        "Infinity",
        "1e20",
        "-5",
        "7.5",
        "301",
        "9" * 5000,
        "Fri, 31 Dec 9999 23:59:59 GMT",
    ],
    ids=[
        "nan",
        "infinity",
        "exponent",
        "negative",
        "fraction",
        "over",
        "huge",
        "far-date",
    ],
)
def test_post_orders_ignores_an_unusable_retry_after(
    retry_after: str,
) -> None:
    """A ``Retry-After`` that is not a delay of up to 300 seconds is unusable,
    so a 429 waits the rate window."""
    context = dagster.build_asset_context()
    session = _build_session(
        side_effect=[
            _build_response(429, headers={"Retry-After": retry_after}),
            _build_response(),
        ]
    )
    with mock.patch.object(orders.time, "sleep") as sleep:
        orders._post_orders(context, session, "https://host/orders", {}, [{}])

    sleep.assert_called_once_with(_constants.RATE_LIMIT_WINDOW_SECONDS)


def test_post_orders_waits_a_rate_window_for_a_bare_429() -> None:
    """A 429 without ``Retry-After`` waits the full 60-second rate window."""
    context = dagster.build_asset_context()
    session = _build_session(return_value=_build_response(429))
    with mock.patch.object(orders.time, "sleep") as sleep:
        with pytest.raises(dagster.Failure, match="No 200 response"):
            orders._post_orders(
                context, session, "https://host/orders", {}, [{}]
            )

    waits = [call.args[0] for call in sleep.call_args_list]
    assert waits == [_constants.RATE_LIMIT_WINDOW_SECONDS] * (
        _constants.MAX_ATTEMPTS_PER_BATCH - 1
    )


@pytest.mark.parametrize("status_code", [204, 302])
def test_post_orders_fails_on_a_status_other_than_200(
    status_code: int,
) -> None:
    """Only a 200 is an upsert. The export does not follow redirects."""
    context = dagster.build_asset_context()
    session = _build_session(return_value=_build_response(status_code))
    with mock.patch.object(orders.time, "sleep") as sleep:
        with pytest.raises(dagster.Failure, match=f"HTTP {status_code}"):
            orders._post_orders(
                context, session, "https://host/orders", {}, [{}]
            )

    assert session.post.call_count == 1
    assert session.post.call_args.kwargs["allow_redirects"] is False
    sleep.assert_not_called()


def test_orders_fails_on_repeated_product_id() -> None:
    """Northbeam rejects a whole batch for one repeated id, so this fails
    first."""
    context = _build_context(
        [
            [
                _row(
                    products=[
                        {
                            "id": "p-1",
                            "name": "Blender",
                            "quantity": 1,
                            "price": 10.0,
                        },
                        {
                            "id": "p-1",
                            "name": "Blender",
                            "quantity": 2,
                            "price": 10.0,
                        },
                    ]
                )
            ]
        ]
    )
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        with pytest.raises(dagster.Failure, match="repeats a product id"):
            orders.orders(context, orders.OrdersConfig())

    session.post.assert_not_called()


def test_orders_fails_on_repeated_refund_product_id() -> None:
    """The same guard covers the refunds array, keyed on ``product_id``."""
    refund = {
        "product_id": "p-1",
        "quantity": 1,
        "refund_amount": 5.0,
        "refund_cost": 5.0,
        "refund_made_at": "2024-02-01T00:00:00Z",
    }
    context = _build_context([[_row(refunds=[refund, dict(refund)])]])
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        with pytest.raises(dagster.Failure, match="repeats a product id"):
            orders.orders(context, orders.OrdersConfig())

    session.post.assert_not_called()


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"products": None}, "products"),
        ({"products": []}, "products"),
        ({"time_of_purchase": None}, "time_of_purchase"),
        (
            {"products": [{"id": "p-1", "name": "Blender", "quantity": 1}]},
            "products.price",
        ),
        (
            {
                "refunds": [
                    {
                        "product_id": "p-1",
                        "quantity": 1,
                        "refund_amount": 5.0,
                        "refund_made_at": "2024-02-01T00:00:00Z",
                    }
                ]
            },
            "refunds.refund_cost",
        ),
        (
            {"customer_shipping_address": {"country_code": "USA"}},
            "customer_shipping_address.zip",
        ),
        ({"customer_shipping_address": {}}, "customer_shipping_address.zip"),
    ],
    ids=[
        "null-products",
        "empty-products",
        "no-time",
        "price",
        "refund-cost",
        "address-zip",
        "empty-address",
    ],
)
def test_orders_fails_on_an_order_without_a_required_field(
    overrides: dict[str, Any], expected: str
) -> None:
    """An order without a required field fails the run by name before posting."""
    context = _build_context([[_row(order_id="empty", **overrides)]])
    session = _build_session()
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        with pytest.raises(dagster.Failure, match=f"empty.*{expected}"):
            orders.orders(context, orders.OrdersConfig())

    session.post.assert_not_called()


def test_orders_sends_an_order_with_zero_amounts() -> None:
    """A cancelled order has zero amounts. Zero is a value, not a gap."""
    context = _build_context(
        [[_row(purchase_total=0, tax=0, shipping_cost=0)]]
    )
    session = _build_session(return_value=_build_response())
    with mock.patch.dict(os.environ, _ENVIRONMENT), mock.patch.object(
        orders.requests, "Session", return_value=session
    ):
        metadata = _materialize(context)

    assert metadata["orders_sent"] == 1
