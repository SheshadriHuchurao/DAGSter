"""Unit tests for TikTok Shop utilities."""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import cast
from unittest.mock import MagicMock, mock_open, patch

import pytest
import requests

from sharkninja.common import env_id
from sharkninja.tiktok_shop import _snowflake, constants
from sharkninja.tiktok_shop.assets import (
    _rate_limit,
    _snowflake_ops,
    _transactional_download,
    utils,
)


@patch("sharkninja.tiktok_shop.assets.utils.requests.get")
def test_refresh_access_token_success(mock_get):
    context = MagicMock()
    mock_get.return_value.json.return_value = {
        "code": 0,
        "data": {"access_token": "tok"},
    }
    mock_get.return_value.status_code = 200
    token = utils.refresh_access_token(context, constants.ENV)
    assert token == "tok"


@patch(
    "sharkninja.tiktok_shop.assets.utils.requests.get",
    side_effect=requests.RequestException("boom"),
)
def test_refresh_access_token_failure(mock_get):
    context = MagicMock()
    with pytest.raises(RuntimeError):
        utils.refresh_access_token(context, constants.ENV)


def test_generate_sign_without_body() -> None:
    """Signs a GET request without including an empty body."""

    queries = {
        "app_key": "k",
        "timestamp": "1",
        "shop_cipher": "c",
        "start_date_ge": "2024-01-01",
        "end_date_lt": "2024-01-02",
        "with_comparison": "true",
        "granularity": "1D",
        "currency": "USD",
    }
    sign = utils.generate_sign(
        "/analytics/202405/shop/performance", queries, "s"
    )
    assert (
        sign
        == "4b1fe970d439cdd345e4aa40dd5b9c326b1a144e54154d17c09a367dd480aa38"
    )


@patch("sharkninja.tiktok_shop.assets.utils.s3")
@patch("pathlib.Path.glob")
def test_upload_directory_to_s3(mock_glob, mock_s3, monkeypatch):
    context = MagicMock()
    mock_client = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": [{"Key": "old.json"}]}]
    mock_client.get_paginator.return_value = paginator
    mock_s3.S3Resource.return_value.get_client.return_value = mock_client
    file1 = pathlib.Path("orders_page_1.json")
    file2 = pathlib.Path("orders_page_2.json")
    mock_glob.return_value = [file1, file2]
    tiktok_s3_resource = mock_s3.S3Resource.return_value
    monkeypatch.setenv("AWS_S3_BUCKET_NAME", "bucket")
    utils.upload_directory_to_s3(
        context,
        tiktok_s3_resource,
        pathlib.Path("/tmp"),
        constants.ENV,
        "prefix",
    )
    assert mock_client.delete_object.call_count == 1
    assert mock_client.upload_file.call_count == 2
    mock_client.delete_object.assert_called_once_with(
        Bucket="bucket", Key="old.json"
    )
    env_prefix = env_id.path.as_posix().strip("/")
    expected_prefix = "/".join(p for p in (env_prefix, "prefix") if p)
    mock_client.upload_file.assert_any_call(
        str(file1), "bucket", f"{expected_prefix}/{file1.name}"
    )
    mock_client.upload_file.assert_any_call(
        str(file2), "bucket", f"{expected_prefix}/{file2.name}"
    )


@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.glob")
@patch("sharkninja.tiktok_shop.assets.utils.s3")
def test_upload_keys_never_carry_os_separators(
    mock_s3: MagicMock,
    mock_glob: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S3 keys are always forward-slash separated, whatever the OS.

    ``env_id.path`` is a ``Path``, so on Windows ``str()`` renders the dev
    prefix as ``dev\\user``. That corrupts every key and, downstream, the
    Snowflake stage URL. Patching in a ``PureWindowsPath`` reproduces it on
    any platform.
    """

    context = MagicMock()
    mock_client = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": []}]
    mock_client.get_paginator.return_value = paginator
    mock_s3.S3Resource.return_value.get_client.return_value = mock_client
    mock_glob.return_value = [pathlib.Path("orders_page_1.json")]
    monkeypatch.setenv("AWS_S3_BUCKET_NAME", "bucket")
    monkeypatch.setattr(env_id, "path", pathlib.PureWindowsPath("dev/user"))

    scoped = utils.upload_directory_to_s3(
        context,
        mock_s3.S3Resource.return_value,
        pathlib.Path("/tmp"),
        constants.ENV,
        "tiktok_shop/us/ninja_kitchen/shop_performance_202609",
    )

    assert "\\" not in scoped
    assert scoped == (
        "dev/user/tiktok_shop/us/ninja_kitchen/shop_performance_202609"
    )
    key = mock_client.upload_file.call_args.args[2]
    assert "\\" not in key
    assert key.startswith("dev/user/tiktok_shop/us/")


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders(
    mock_post,
    mock_dump,
    mock_open_file,
    mock_mkdir,
    mock_sleep,
) -> None:
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {"data": {"orders": [1], "next_page_token": "n"}},
        ),
        MagicMock(
            status_code=200,
            json=lambda: {"data": {"orders": [2], "next_page_token": None}},
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context, creds, "id", local_dir=constants.LOCAL_DIR, lookback_days=3
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 2
    assert mock_dump.call_count == 2
    body = json.loads(mock_post.call_args_list[0].kwargs["data"])
    assert "update_time_ge" in body
    assert "update_time_lt" in body
    assert body["update_time_ge"] < body["update_time_lt"]


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_passes_when_total_count_matches(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [1],
                    "next_page_token": "n",
                    "total_count": 2,
                }
            },
        ),
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [2],
                    "next_page_token": None,
                    "total_count": 2,
                }
            },
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context, creds, "id", local_dir=constants.LOCAL_DIR, lookback_days=3
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 2


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_accepts_total_count_mismatch(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """A ``total_count`` mismatch is logged as a warning, never a failure."""
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [1],
                    "next_page_token": None,
                    "total_count": 5,
                }
            },
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context,
        creds,
        "id",
        local_dir=constants.LOCAL_DIR,
        lookback_days=3,
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 1
    mismatch_warning = context.log.warning.call_args_list[-1]
    assert "keeping the result" in mismatch_warning.args[0]
    assert mismatch_warning.args[2:] == (1, 5)


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_ignores_glitch_zero_total_count(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [1, 2],
                    "next_page_token": "n",
                    "total_count": 3,
                }
            },
        ),
        # Glitch page: real records but a self-contradictory zero total.
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [3],
                    "next_page_token": None,
                    "total_count": 0,
                }
            },
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context,
        creds,
        "id",
        local_dir=constants.LOCAL_DIR,
        lookback_days=3,
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 2


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_refetches_empty_glitch_page(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """A mid-walk glitch page (no items, total_count=0, no next_page_token
    while the trusted total proves records remain) is refetched with the
    same page token instead of truncating the walk."""
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [1, 2],
                    "next_page_token": "t2",
                    "total_count": 4,
                }
            },
        ),
        # Glitch page: pretends the data set is empty and over.
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [],
                    "next_page_token": None,
                    "total_count": 0,
                }
            },
        ),
        MagicMock(
            status_code=200,
            json=lambda: {
                "data": {
                    "orders": [3, 4],
                    "next_page_token": None,
                    "total_count": 4,
                }
            },
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context,
        creds,
        "id",
        local_dir=constants.LOCAL_DIR,
        lookback_days=3,
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 3
    # The refetch reuses the same page token as the glitched request.
    second_token = mock_post.call_args_list[1].kwargs["params"]["page_token"]
    third_token = mock_post.call_args_list[2].kwargs["params"]["page_token"]
    assert second_token == third_token == "t2"
    # The glitch page is never persisted: only two real pages are written.
    assert mock_dump.call_count == 2


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_persistent_glitch_page_accepted_with_warning(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """A glitch page that survives every same-token refetch ends the walk;
    the shortfall is logged as a warning and the partial result is kept."""
    context = MagicMock()
    good_page = {
        "data": {"orders": [1, 2], "next_page_token": "t2", "total_count": 4}
    }
    glitch_page: dict = {
        "data": {"orders": [], "next_page_token": None, "total_count": 0}
    }
    # One walk: 1 good page, then the refetched glitches + 1 accepted glitch.
    walk_calls = constants.GLITCH_PAGE_MAX_REFETCHES + 2
    one_walk = [good_page] + [glitch_page] * (walk_calls - 1)
    responses = [
        MagicMock(status_code=200, json=lambda page=page: page)
        for page in one_walk
    ]
    mock_post.side_effect = responses

    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context,
        creds,
        "id",
        local_dir=constants.LOCAL_DIR,
        lookback_days=3,
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == walk_calls
    mismatch_warning = context.log.warning.call_args_list[-1]
    assert "keeping the result" in mismatch_warning.args[0]
    assert mismatch_warning.args[2:] == (2, 4)


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_empty_first_page_not_refetched(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """A legitimately empty data set (zero items on the first page) ends
    the walk immediately without any glitch refetch."""
    context = MagicMock()
    mock_post.return_value = MagicMock(
        status_code=200,
        json=lambda: {
            "data": {"orders": [], "next_page_token": None, "total_count": 0}
        },
    )
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_orders(
        context,
        creds,
        "id",
        local_dir=constants.LOCAL_DIR,
        lookback_days=3,
    )
    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 1


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_reduces_page_size_after_timeout(
    mock_post,
    mock_dump,
    mock_open_file,
    mock_mkdir,
    mock_sleep,
) -> None:
    context = MagicMock()
    timeout_response = MagicMock(status_code=504, text='{"code":36009007}')
    success_response = MagicMock(
        status_code=200,
        json=lambda: {
            "code": 0,
            "data": {"orders": [], "next_page_token": None},
        },
    )
    mock_post.side_effect = [timeout_response, success_response]

    creds = utils.ApiCredentials("tok", "k", "s", "c")
    _transactional_download.download_orders(
        context, creds, "id", local_dir=constants.LOCAL_DIR
    )

    assert mock_post.call_count == 2
    first_params = mock_post.call_args_list[0].kwargs["params"]
    second_params = mock_post.call_args_list[1].kwargs["params"]
    assert first_params["page_size"] == "100"
    assert second_params["page_size"] == "50"
    # Two seconds of exponential backoff, a quarter of it jittered, so the
    # exact value varies by design.
    waits = [call.args[0] for call in mock_sleep.call_args_list if call.args]
    assert any(1.5 <= w <= 2.0 for w in waits), waits
    assert mock_dump.call_count == 1


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_recovers_after_connect_timeouts(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """Six consecutive connect timeouts (a multi-minute network outage)
    stay within the transport retry budget and the walk resumes."""
    context = MagicMock()
    success_response = MagicMock(
        status_code=200,
        json=lambda: {
            "code": 0,
            "data": {"orders": [], "next_page_token": None},
        },
    )
    mock_post.side_effect = [
        requests.exceptions.ConnectTimeout("connect timeout=30")
    ] * 6 + [success_response]

    creds = utils.ApiCredentials("tok", "k", "s", "c")
    # Fresh limiter mock per test run so backoff state cannot leak into
    # other tests sharing the module-level rate limiter.
    with patch(
        "sharkninja.tiktok_shop.assets.utils._RATE_LIMITER",
        new_callable=MagicMock,
    ):
        output = _transactional_download.download_orders(
            context, creds, "id", local_dir=constants.LOCAL_DIR
        )

    assert output.name == constants.LOCAL_DIR
    assert mock_post.call_count == 7


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_orders_fails_after_persistent_connect_timeouts(
    mock_post, mock_dump, mock_open_file, mock_mkdir, mock_sleep
) -> None:
    """A network outage outlasting the transport retry budget still fails."""
    context = MagicMock()
    mock_post.side_effect = requests.exceptions.ConnectTimeout(
        "connect timeout=30"
    )

    creds = utils.ApiCredentials("tok", "k", "s", "c")
    # Fresh limiter mock per test run so backoff state cannot leak into
    # other tests sharing the module-level rate limiter.
    with patch(
        "sharkninja.tiktok_shop.assets.utils._RATE_LIMITER",
        new_callable=MagicMock,
    ), pytest.raises(utils.TikTokAPIError, match="Request failed"):
        _transactional_download.download_orders(
            context, creds, "id", local_dir=constants.LOCAL_DIR
        )

    assert mock_post.call_count == 11


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_returns_supports_alternate_keys(
    mock_post,
    mock_dump,
    mock_open_file,
    mock_mkdir,
    mock_sleep,
) -> None:
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {"data": {"returns": [1], "next_page_token": None}},
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_returns(
        context, creds, "id", local_dir=constants.LOCAL_DIR, lookback_days=3
    )
    assert output.name == constants.LOCAL_DIR
    mock_dump.assert_called_once()
    body = json.loads(mock_post.call_args_list[0].kwargs["data"])
    assert "update_time_ge" in body
    assert "update_time_lt" in body
    assert body["update_time_ge"] < body["update_time_lt"]


def test_execute_sql_file():
    cursor = MagicMock()
    path = pathlib.Path("/tmp/test.sql")
    path.write_text("SELECT 1; SELECT 2;")
    _snowflake_ops.execute_sql_file(cursor, path)
    assert cursor.execute.call_count == 2
    path.unlink()


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_create_snowflake_stage(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    tiktok_s3_resource = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.create_stage(tiktok_s3_resource, "stage", "prefix")
    mock_client_cls.assert_called_once_with(context.log, conn)
    client.create_stage_custom.assert_called_once_with(
        tiktok_s3_resource, pathlib.Path("prefix"), "stage"
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_copy_into_table(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.copy_into_table("table", "stage")
    mock_client_cls.assert_called_once_with(context.log, conn)
    client.copy_into_table.assert_called_once_with(
        "table", "stage", "order_data"
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_atomic_copy_into_table(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.atomic_copy_into_table("table", "stage", unique_key="id")
    mock_client_cls.assert_called_once_with(context.log, conn)
    client.atomic_copy_into_table.assert_called_once_with(
        "table", "stage", "order_data", "id"
    )


@patch("sharkninja.tiktok_shop.assets.utils.time.sleep")
@patch("sharkninja.tiktok_shop.assets.utils.pathlib.Path.mkdir")
@patch("sharkninja.tiktok_shop.assets.utils.open", new_callable=mock_open)
@patch("sharkninja.tiktok_shop.assets.utils.json.dump")
@patch("sharkninja.tiktok_shop.assets.utils._HTTP_SESSION.post")
def test_download_products(
    mock_post,
    mock_dump,
    mock_open_file,
    mock_mkdir,
    mock_sleep,
) -> None:
    context = MagicMock()
    mock_post.side_effect = [
        MagicMock(
            status_code=200,
            json=lambda: {"data": {"products": [1], "next_page_token": "n"}},
        ),
        MagicMock(
            status_code=200,
            json=lambda: {"data": {"products": [2], "next_page_token": None}},
        ),
    ]
    creds = utils.ApiCredentials("tok", "k", "s", "c")
    output = _transactional_download.download_products(
        context, creds, local_dir=constants.PRODUCT_LOCAL_DIR
    )
    assert output.name == constants.PRODUCT_LOCAL_DIR
    assert mock_post.call_count == 2
    assert mock_dump.call_count == 2


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_copy_into_table_custom_column(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.copy_into_table("table", "stage", column_name="product_data")
    client.copy_into_table.assert_called_once_with(
        "table", "stage", "product_data"
    )


def test_copy_into_table_sql_contains_loaded_at() -> None:
    sql_path = pathlib.Path("sharkninja/tiktok_shop/sql/copy_into_table.sql")
    content = sql_path.read_text().lower()
    assert "alter table" in content
    assert "_loaded_at" in content
    assert "update" in content


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_client_copy_into_table_uses_credentials(mock_exec, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    client = _snowflake.Client(MagicMock(), MagicMock())
    client.copy_into_table("table", "stage", "col")
    mock_exec.assert_called_once_with(
        "copy_into_table",
        {
            "table_name": "table",
            "stage_name": "stage",
            "column_name": "col",
            "key_id": "id",
            "secret_key": "secret",
        },
    )


def test_copy_into_table_sql_contains_credentials() -> None:
    sql_path = pathlib.Path("sharkninja/tiktok_shop/sql/copy_into_table.sql")
    content = sql_path.read_text().lower()
    assert "credentials" in content
    assert "aws_key_id" in content


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_create_table_uses_table_schema(mock_exec):
    client = _snowflake.Client(MagicMock(), MagicMock())
    client.create_table("SHARK_HOME_TIKTOK_SHOP.ORDER_LIST", "order_data")
    mock_exec.assert_called_once_with(
        "create_table",
        {
            "schema_name": "SHARK_HOME_TIKTOK_SHOP",
            "table_name": "SHARK_HOME_TIKTOK_SHOP.ORDER_LIST",
            "column_name": "order_data",
        },
    )


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_create_stage_custom_uses_credentials(mock_exec, monkeypatch):
    monkeypatch.setenv("AWS_S3_BUCKET_NAME", "bucket")
    s3_resource = MagicMock()
    s3_resource.aws_access_key_id = "id"
    s3_resource.aws_secret_access_key = "secret"
    client = _snowflake.Client(MagicMock(), MagicMock())
    client.create_stage_custom(s3_resource, pathlib.Path("prefix"), "stage")
    mock_exec.assert_called_once_with(
        "create_stage",
        {
            "bucket": "bucket",
            "key_id": "id",
            "secret_key": "secret",
            "dir_": "prefix",
            "stage_name": "stage",
        },
    )


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_create_stage_custom_keeps_forward_slashes(
    mock_exec: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The stage URL must never carry OS-native separators.

    ``dir_`` is interpolated into a quoted ``s3://`` URL, so a backslash is
    read by Snowflake as an escape: a ``us``/``uk`` region yields ``\\u``,
    which is rejected as an invalid unicode escape, while ``tiktok_shop``
    and ``ninja_kitchen`` would silently inject a tab and a newline.

    ``PureWindowsPath`` reproduces that on any platform, so this fails on
    Linux CI too if the conversion ever regresses to ``str()``.
    """

    monkeypatch.setenv("AWS_S3_BUCKET_NAME", "bucket")
    s3_resource = MagicMock()
    s3_resource.aws_access_key_id = "id"
    s3_resource.aws_secret_access_key = "secret"
    windows_prefix = cast(
        pathlib.Path,
        pathlib.PureWindowsPath(
            "dev/user/tiktok_shop/us/ninja_kitchen/shop_performance_202609"
        ),
    )

    client = _snowflake.Client(MagicMock(), MagicMock())
    client.create_stage_custom(s3_resource, windows_prefix, "stage")

    dir_ = mock_exec.call_args.args[1]["dir_"]
    assert "\\" not in dir_
    assert dir_ == (
        "dev/user/tiktok_shop/us/ninja_kitchen/shop_performance_202609"
    )


def test_create_stage_sql_drops_then_creates() -> None:
    sql_path = pathlib.Path("sharkninja/tiktok_shop/sql/create_stage.sql")
    content = sql_path.read_text().lower()
    assert "drop stage if exists" in content
    assert "create stage" in content


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_create_table(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.create_table("SCHEMA.TABLE", "col")
    client.create_table.assert_called_once_with("SCHEMA.TABLE", "col")


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_truncate_table(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.truncate_table("MY_TABLE")
    conn.cursor().execute.assert_called_once_with(
        "TRUNCATE TABLE IF EXISTS MY_TABLE"
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_merge_into_table(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.merge_into_table(
        "TABLE", "STAGE", column_name="order_data", unique_key="ORDER_ID"
    )
    client.merge_into_table.assert_called_once_with(
        "TABLE", "STAGE", "order_data", "ORDER_ID"
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_delete_recent_rows(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    sf.delete_recent_rows(
        "TABLE", column_name="data", date_key="date", lookback_days=7
    )
    conn.cursor().execute.assert_called_once_with(
        "DELETE FROM TABLE "
        "WHERE data:date::DATE "
        ">= DATEADD('day', -7, CURRENT_DATE())"
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_count_duplicates(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    cursor = conn.cursor.return_value.execute.return_value
    cursor.fetchone.return_value = (3,)
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    result = sf.count_duplicates(
        "TABLE", column_name="order_data", unique_key="id"
    )
    conn.cursor().execute.assert_called_with(
        "SELECT COUNT(*) - COUNT(DISTINCT order_data:id::STRING) "
        "FROM TABLE "
        "WHERE order_data:id IS NOT NULL"
    )
    assert result == 3


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_count_duplicates_handles_null(mock_client_cls):
    context = MagicMock()
    conn = MagicMock()
    cursor = conn.cursor.return_value.execute.return_value
    cursor.fetchone.return_value = (None,)
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    assert (
        sf.count_duplicates("TABLE", column_name="order_data", unique_key="id")
        == 0
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_row_count(mock_client_cls: MagicMock) -> None:
    """Every load logs what landed, which the team standard requires."""

    context = MagicMock()
    conn = MagicMock()
    cursor = conn.cursor.return_value.execute.return_value
    cursor.fetchone.return_value = (365,)
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    result = sf.row_count("TABLE")
    conn.cursor().execute.assert_called_with("SELECT COUNT(*) FROM TABLE")
    assert result == 365


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_row_count_handles_null(
    mock_client_cls: MagicMock,
) -> None:
    """A count can never be NULL, but reporting 0 beats raising in a load."""

    context = MagicMock()
    conn = MagicMock()
    cursor = conn.cursor.return_value.execute.return_value
    cursor.fetchone.return_value = (None,)
    sf = _snowflake_ops.SnowflakeOps(context, conn)
    assert sf.row_count("TABLE") == 0


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_client_merge_into_table_uses_credentials(mock_exec, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    client = _snowflake.Client(MagicMock(), MagicMock())
    client.merge_into_table("table", "stage", "col", "unique_key")
    mock_exec.assert_called_once_with(
        "merge_into_table",
        {
            "table_name": "table",
            "stage_name": "stage",
            "column_name": "col",
            "unique_key": "unique_key",
            "key_id": "id",
            "secret_key": "secret",
        },
    )


@patch("sharkninja.tiktok_shop._snowflake.Client.execute_domain_script")
def test_client_merge_dated_into_table_uses_credentials(
    mock_exec, monkeypatch
):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "id")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    client = _snowflake.Client(MagicMock(), MagicMock())
    client.merge_dated_into_table(
        "table",
        "stage",
        "col",
        _snowflake.DatedMergeKeys(unique_key="id", date_key="date"),
    )
    mock_exec.assert_called_once_with(
        "merge_dated_into_table",
        {
            "table_name": "table",
            "stage_name": "stage",
            "column_name": "col",
            "unique_key": "id",
            "date_key": "date",
            "key_id": "id",
            "secret_key": "secret",
        },
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_latest_dated_row(mock_client_cls):
    """The watermark that sizes the next performance download window."""

    conn = MagicMock()
    conn.cursor.return_value.execute.return_value.fetchone.side_effect = [
        (1,),
        (datetime.date(2026, 8, 30),),
    ]
    sf = _snowflake_ops.SnowflakeOps(MagicMock(), conn)
    result = sf.latest_dated_row(
        "SCHEMA.TABLE", column_name="video_data", date_key="date"
    )
    assert result == datetime.date(2026, 8, 30)


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_latest_dated_row_without_table(mock_client_cls):
    """A first run has no table yet; that must not raise."""

    conn = MagicMock()
    conn.cursor.return_value.execute.return_value.fetchone.return_value = (0,)
    sf = _snowflake_ops.SnowflakeOps(MagicMock(), conn)
    assert (
        sf.latest_dated_row(
            "SCHEMA.TABLE", column_name="video_data", date_key="date"
        )
        is None
    )


@patch("sharkninja.tiktok_shop.assets._snowflake_ops._snowflake.Client")
def test_snowflake_ops_merge_dated_into_table(mock_client_cls):
    client = mock_client_cls.return_value
    sf = _snowflake_ops.SnowflakeOps(MagicMock(), MagicMock())
    keys = _snowflake.DatedMergeKeys(unique_key="id", date_key="date")
    sf.merge_dated_into_table(
        "TABLE",
        "STAGE",
        column_name="video_performance_funnel_data",
        keys=keys,
    )
    client.merge_dated_into_table.assert_called_once_with(
        "TABLE", "STAGE", "video_performance_funnel_data", keys
    )


def test_merge_dated_sql_tracks_loaded_at() -> None:
    """Every table in this project must carry the tracking column."""

    content = pathlib.Path(
        "sharkninja/tiktok_shop/sql/merge_dated_into_table.sql"
    ).read_text()
    lowered = content.lower()
    assert "_loaded_at timestamp_tz" in lowered
    assert "alter column _loaded_at set not null" in lowered


def test_merge_dated_sql_keys_on_entity_and_day() -> None:
    """Keying on the entity alone would collapse its days into one row."""

    content = pathlib.Path(
        "sharkninja/tiktok_shop/sql/merge_dated_into_table.sql"
    ).read_text()
    assert "{column_name}:{unique_key}::STRING" in content
    assert "{column_name}:{date_key}::DATE" in content


def test_clear_json_files(tmp_path) -> None:
    (tmp_path / "data_0001.json").write_text("{}")
    (tmp_path / "data_0002.json").write_text("{}")
    (tmp_path / "keep.txt").write_text("keep")
    utils.clear_json_files(tmp_path)
    assert not list(tmp_path.glob("*.json"))
    assert (tmp_path / "keep.txt").exists()


def test_clear_json_files_nonexistent(tmp_path) -> None:
    missing = tmp_path / "no_such_dir"
    utils.clear_json_files(missing)  # should not raise


def test_parse_retry_after_seconds() -> None:
    result = utils._parse_retry_after("5")
    assert result == 5.0


def test_parse_retry_after_none() -> None:
    assert utils._parse_retry_after(None) is None
    assert utils._parse_retry_after("") is None


def test_parse_retry_after_http_date() -> None:
    from email.utils import format_datetime

    future = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
        seconds=30
    )
    header = format_datetime(future)
    result = utils._parse_retry_after(header)
    assert result is not None
    assert 25 <= result <= 35


def test_parse_retry_after_invalid() -> None:
    result = utils._parse_retry_after("not-a-number-or-date")
    assert result is None


def test_rate_limiter_wait_honors_concurrent_backoff(monkeypatch) -> None:
    """A worker that reserved a slot before a peer hits 429 must wait
    out the backoff window instead of firing during the cooldown."""

    fake_now = [0.0]

    def fake_monotonic() -> float:
        return fake_now[0]

    sleeps: list[float] = []

    def fake_sleep(delay: float) -> None:
        # Advance simulated time and remember we slept this long.
        sleeps.append(delay)
        fake_now[0] += delay

    monkeypatch.setattr(_rate_limit.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(_rate_limit.time, "sleep", fake_sleep)

    limiter = _rate_limit.RateLimiter(base_delay=0.1)

    # Seed the limiter so the next ``wait()`` reserves a slot 0.1s out.
    limiter.wait()
    sleeps.clear()

    # Patch sleep so that the first sleep (the one ``wait()`` does inside
    # its reserved slot) triggers a concurrent backoff before the worker
    # re-checks the limiter.
    real_sleep = fake_sleep
    sleeps.clear()

    def sleep_then_backoff(delay: float) -> None:
        real_sleep(delay)
        if not getattr(sleep_then_backoff, "fired", False):
            sleep_then_backoff.fired = True  # type: ignore[attr-defined]
            limiter.apply_backoff(5.0)

    monkeypatch.setattr(_rate_limit.time, "sleep", sleep_then_backoff)

    limiter.wait()

    # Two sleeps total: the original reserved slot, then a follow-up
    # sleep covering the 5s backoff window.
    assert len(sleeps) >= 2
    assert sleeps[-1] >= 5.0


# -- throttled_wait_seconds -------------------------------------------------


def test_a_server_supplied_wait_is_never_shortened() -> None:
    """``Retry-After`` is an instruction, not a suggestion.

    Jitter is added on top rather than around it, so workers released by one
    cooldown do not resume in lockstep, and none of them returns early.
    """

    cap = constants.RATE_LIMIT_BACKOFF_CAP_SECONDS
    waits = [
        _rate_limit.throttled_wait_seconds(30.0, attempt, cap)
        for attempt in range(20)
    ]

    assert all(w >= 30.0 for w in waits)
    assert max(waits) <= 30.0 * (1 + constants.RATE_LIMIT_JITTER_FRACTION)
    assert len(set(waits)) > 1, "jitter should vary the wait"


def test_without_a_header_the_wait_doubles() -> None:
    """The ladder that a flat fallback used to hide.

    Every rung was below the old 60-second substitute, so taking the larger
    of the two meant the doubling never happened and each retry waited a
    minute. The steps have to grow for the backoff to mean anything.
    """

    cap = constants.RATE_LIMIT_BACKOFF_CAP_SECONDS
    steps = [
        min(
            _rate_limit.throttled_wait_seconds(None, attempt, cap)
            for _ in range(40)
        )
        for attempt in range(1, 6)
    ]

    assert steps == sorted(steps)
    assert steps[-1] > steps[0] * 4


def test_the_wait_is_capped() -> None:
    """A retry budget of five must not turn into a half-hour sleep."""

    cap = constants.RATE_LIMIT_BACKOFF_CAP_SECONDS
    waits = [
        _rate_limit.throttled_wait_seconds(None, attempt, cap)
        for attempt in range(1, 30)
    ]

    assert max(waits) <= cap


def test_the_wait_keeps_a_floor() -> None:
    """Jitter spreads the retries; it must not let one fire immediately.

    TikTok's guidance is explicit that a throttled client must never retry
    immediately at high frequency.
    """

    cap = constants.RATE_LIMIT_BACKOFF_CAP_SECONDS
    waits = [
        _rate_limit.throttled_wait_seconds(None, 3, cap) for _ in range(200)
    ]
    expected = min(cap, 2**3)

    assert min(waits) >= expected * (1 - constants.RATE_LIMIT_JITTER_FRACTION)
    assert max(waits) <= expected
    assert len(set(waits)) > 1, "jitter should vary the wait"


def test_the_throttled_endpoint_keeps_its_own_pace() -> None:
    """Only the per-item detail endpoints are paced at the slow rate.

    ``_signed_get`` is called solely by the detail fetcher, which is the
    endpoint family TikTok throttles with 429 / 36009002.
    """

    creds = utils.ApiCredentials("tok", "key", "secret", "cipher")
    with patch.object(utils, "_RATE_LIMITER") as detail, patch.object(
        utils, "_BULK_RATE_LIMITER"
    ) as bulk, patch.object(utils._HTTP_SESSION, "get") as session_get:
        session_get.return_value = MagicMock(status_code=200)
        utils._signed_get(
            creds,
            "https://open-api.tiktokglobalshop.com"
            "/analytics/202509/shop_videos/1/performance",
            "/analytics/202509/shop_videos/1/performance",
            {},
        )

    detail.wait.assert_called_once_with()
    bulk.wait.assert_not_called()


def test_the_paginated_endpoints_are_not_held_to_it() -> None:
    """Paginated walks use the bulk limiter instead.

    The lists, funnels, orders, products and returns have never returned
    429 / 36009002 -- pacing them at the detail rate spent most of an hour
    per shop per night waiting on a limit that was never reached.
    """

    creds = utils.ApiCredentials("tok", "key", "secret", "cipher")
    params = utils.DownloadParams(
        uri="https://open-api.tiktokglobalshop.com"
        "/analytics/202509/shop_videos/performance",
        item_field="shop_videos",
        file_prefix="video_performance",
        extra_query={},
    )
    with patch.object(utils, "_RATE_LIMITER") as detail, patch.object(
        utils, "_BULK_RATE_LIMITER"
    ) as bulk, patch.object(utils._HTTP_SESSION, "get") as session_get:
        session_get.return_value = MagicMock(status_code=200)
        session_get.return_value.json.return_value = {"code": 0, "data": {}}
        utils._fetch_page(creds, params, None, 100)

    bulk.wait.assert_called_once_with()
    detail.wait.assert_not_called()


def test_a_paginated_retry_does_not_stall_the_detail_fetchers() -> None:
    """A 429 on a paginated walk backs off its own limiter only.

    Penalising the detail limiter for an error the detail fetchers had no
    part in would stall them behind an unrelated endpoint's burst.
    """

    exc = utils.TikTokAPIError(
        "throttled",
        metadata=utils._TikTokErrorMetadata(status_code=429, payload={}),
        retryable=True,
    )
    with patch.object(utils, "_RATE_LIMITER") as detail, patch.object(
        utils, "_BULK_RATE_LIMITER"
    ) as bulk, patch.object(utils.time, "sleep"):
        utils._handle_page_fetch_error(MagicMock(), exc, 0, 0, [100])

    assert bulk.apply_backoff.call_count == 1
    detail.apply_backoff.assert_not_called()


def test_the_bulk_pace_is_the_faster_of_the_two() -> None:
    """The split is pointless if the two delays ever converge.

    Guards a future tuning pass from quietly reverting the change by
    setting them equal.
    """

    assert (
        constants.BULK_REQUEST_DELAY_SECONDS
        < constants.DETAIL_REQUEST_DELAY_SECONDS
    )
