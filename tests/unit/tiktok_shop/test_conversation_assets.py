"""Unit tests for the TikTok Shop customer-service conversation assets."""

from __future__ import annotations

from typing import Any
from unittest import mock

import pytest

from sharkninja.tiktok_shop import _snowflake as tiktok_snowflake
from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop.assets import main as assets

_CSA = "sharkninja.tiktok_shop.assets._customer_service_assets"
_TA = "sharkninja.tiktok_shop.assets._transactional_assets"
_SHOP = "us_ninja_kitchen"
_CFG = tiktok_constants.NINJA_KITCHEN


def _pipeline(dataset: str) -> Any:
    return assets.SHOP_BUILDS[_SHOP].pipelines[dataset]


def _run_files(dataset: str, patches: dict[str, Any]) -> mock.MagicMock:
    """Run a files asset's body with its collaborators patched.

    Returns the patched ``EnvVar`` so a caller can see which credential set
    was read. ``credentials`` lives in ``_transactional_assets``, so that is
    where ``EnvVar`` is looked up.
    """

    with mock.patch(f"{_TA}.EnvVar") as mock_envvar:
        mock_envvar.return_value.get_value.return_value = "val"
        started = [
            mock.patch(target, **kwargs) for target, kwargs in patches.items()
        ]
        for patcher in started:
            patcher.start()
        try:
            compute_fn = _pipeline(dataset).files.op.compute_fn.decorated_fn
            compute_fn(mock.MagicMock(), "tok", mock.MagicMock())
        finally:
            for patcher in started:
                patcher.stop()
    return mock_envvar


# ── conversations ─────────────────────────────────────────────────────────


def test_the_conversation_walk_is_handed_the_stored_watermark() -> None:
    """The gap warning compares the walk against what is already stored.

    Handed nothing, it could never fire, and a busy shop losing
    conversations past the cap would look exactly like a healthy one.
    """

    with mock.patch(
        f"{_CSA}._conversation_download.download_conversations"
    ) as download:
        _run_files(
            "conversations",
            {
                f"{_CSA}._incremental.newest_conversation_activity": {
                    "return_value": 1790000000
                }
            },
        )

    kwargs = download.call_args.kwargs
    assert kwargs["previous_newest_activity"] == 1790000000
    assert kwargs["local_dir"] == _CFG.tables["conversations"].local_dir


def test_the_watermark_is_read_from_the_conversations_table() -> None:
    """The watermark is the conversations table's own newest activity."""

    with mock.patch(
        f"{_CSA}._conversation_download.download_conversations"
    ), mock.patch(
        f"{_CSA}._incremental.newest_conversation_activity"
    ) as newest:
        _run_files("conversations", {})

    kwargs = newest.call_args.kwargs
    assert kwargs["table_name"] == _CFG.tables["conversations"].table
    assert kwargs["column_name"] == "conversations_cx_data"


@pytest.mark.parametrize("dataset", ["conversations", "messages"])
def test_both_downloads_sign_with_the_cx_app(dataset: str) -> None:
    """A token only signs for the app that issued it.

    These endpoints belong to the CX app; signing with the original app's
    secret is rejected by TikTok at run time, and nothing earlier notices.
    """

    with mock.patch(
        f"{_CSA}._conversation_download.download_conversations"
    ), mock.patch(
        f"{_CSA}._conversation_download.download_conversation_messages"
    ):
        mock_envvar = _run_files(
            dataset,
            {
                f"{_CSA}._incremental.newest_conversation_activity": {
                    "return_value": None
                },
                f"{_CSA}._incremental.resolve_conversations_needing_messages": {
                    "return_value": []
                },
            },
        )

    requested = {call.args[0] for call in mock_envvar.call_args_list}
    cx = _CFG.env_cx
    assert requested == {cx.app_key, cx.app_secret, cx.shop_cipher}


# ── messages ──────────────────────────────────────────────────────────────


def test_the_message_walk_takes_exactly_what_the_gate_selected() -> None:
    """The gate is the whole of the incremental logic; the walk adds none."""

    with mock.patch(
        f"{_CSA}._conversation_download.download_conversation_messages"
    ) as download:
        _run_files(
            "messages",
            {
                f"{_CSA}._incremental.resolve_conversations_needing_messages": {
                    "return_value": ["c1", "c2", "c3"]
                }
            },
        )

    assert download.call_args.args[2] == ["c1", "c2", "c3"]
    assert download.call_args.kwargs["local_dir"] == (
        _CFG.tables["messages"].local_dir
    )


def test_the_gate_compares_the_conversations_against_the_messages() -> None:
    """Swapping the two tables would still return rows, and wrong ones."""

    with mock.patch(
        f"{_CSA}._conversation_download.download_conversation_messages"
    ), mock.patch(
        f"{_CSA}._incremental.resolve_conversations_needing_messages",
        return_value=[],
    ) as gate:
        _run_files("messages", {})

    assert gate.call_args.args[2] == tiktok_snowflake.MessageBacklog(
        list_table=_CFG.tables["conversations"].table,
        list_column="conversations_cx_data",
        detail_table=_CFG.tables["messages"].table,
        detail_column="messages_cx_data",
    )


# ── loads ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("dataset", "column", "check_name"),
    [
        (
            "conversations",
            "conversations_cx_data",
            "no_duplicate_conversations",
        ),
        ("messages", "messages_cx_data", "no_duplicate_messages"),
    ],
)
@mock.patch(f"{_TA}._snowflake_ops.SnowflakeOps")
def test_both_loads_merge_on_the_id_and_check_it(
    mock_sf_cls: mock.MagicMock, dataset: str, column: str, check_name: str
) -> None:
    """A rebuild would delete history the endpoint can no longer serve.

    Conversations past the list's row cap are gone from the API for good,
    and a rebuild of messages would delete every conversation not walked in
    that run -- most of them, on any night after the first.
    """

    sf = mock_sf_cls.return_value
    sf.count_duplicates.return_value = 0
    sf.row_count.return_value = 5
    table = _CFG.tables[dataset]

    compute_fn = _pipeline(dataset).load.op.compute_fn.decorated_fn
    result = compute_fn(mock.MagicMock(), mock.MagicMock())

    sf.merge_into_table.assert_called_once_with(
        table.table, table.stage, column_name=column, unique_key="id"
    )
    sf.atomic_copy_into_table.assert_not_called()
    sf.count_duplicates.assert_called_once_with(
        table.table, column_name=column, unique_key="id"
    )
    [check] = result.check_results
    assert check.check_name == check_name
    assert check.passed is True
    assert check.metadata["duplicate_count"].value == 0


def test_the_date_keyed_cx_checks_keep_their_registered_names() -> None:
    """The date-keyed CX checks register under stable names.

    A check's name is its identity in Dagster, and its run history is keyed
    by it, so these two must keep the names that history is recorded
    against.
    """

    names = {
        dataset: next(iter(_pipeline(dataset).load.check_specs)).name
        for dataset in (
            "shop_performance_202609",
            "customer_service_performance_202407",
        )
    }
    assert names == {
        "shop_performance_202609": "no_duplicate_shop_performance_202609_days",
        "customer_service_performance_202407": (
            "no_duplicate_customer_service_performance_202407_days"
        ),
    }
