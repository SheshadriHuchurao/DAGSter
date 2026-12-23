"""Pipeline builders for the customer-service (CX) datasets.

Separate from :mod:`_transactional_assets` so that module stays within the
thousand-line limit, and because the CX endpoints are their own family: they
sign with the shop's second app registration and merge every download into
their table on a single key.

Customer service performance walks a window one day at a time. Conversations
and messages are a list-then-detail pair instead: the conversation list is
walked whole on a schedule, and its load fires the messages job through a
sensor (``definitions._build_detail_sensor``), which walks only the
conversations whose newest message is not yet stored.

The shared asset factories still live in :mod:`_transactional_assets`; this
module only assembles them. The registry that maps a dataset to its builder is
merged in :mod:`main`, which keeps the dependency one-way and avoids the import
cycle that registering here would create.

``FILES_ASSET_NAMES`` and ``credentials`` carry no leading underscore
because this module uses them: they are a contract between the two files,
not internals of one.
"""

from __future__ import annotations

import pathlib

from dagster_snowflake import SnowflakeResource

from dagster import AssetIn, asset

from .. import _snowflake
from .. import constants as tiktok_constants
from . import _conversation_download
from . import _customer_service_performance_download as _cs_download
from . import _incremental, _transactional_assets


def build_customer_service_performance_202407_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> _transactional_assets.Pipeline:
    """The customer service performance ingestion pipeline for one shop.

    The endpoint takes no granularity parameter, so the download walks the
    window a day at a time rather than making one ranged request. The load
    **merges** for the same reason shop performance does: the table outlives
    the endpoint's rolling window, so an ``INSERT OVERWRITE`` would delete
    every row older than ``CUSTOMER_SERVICE_HISTORY_DAYS`` on each run.
    """

    dataset = "customer_service_performance_202407"
    table_config = cfg.tables[dataset]

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(
            f"{asset_prefix}"
            f"{_transactional_assets.FILES_ASSET_NAMES[dataset]}"
        ),
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token_cx")},
    )
    # ``context`` is left unannotated as every asset body in this module
    # is: ``from __future__ import annotations`` makes the annotation a
    # string, which Dagster cannot resolve, and it rejects the asset at
    # import time. Plain helpers are annotated normally.
    def customer_service_performance_files(  # type: ignore[override]
        context, access_token: str
    ) -> pathlib.Path:
        """One local JSON array of the endpoint's whole history window.

        One request per day, because the endpoint aggregates anything wider
        into a single row and the daily grain would be lost.
        """

        auth = _transactional_assets.credentials(
            cfg, access_token, env=cfg.env_cx
        )
        return _cs_download.download_customer_service_performance(
            context,
            auth,
            local_dir=table_config.local_dir,
            lookback_days=(tiktok_constants.CUSTOMER_SERVICE_HISTORY_DAYS),
        )

    return _transactional_assets.build_checked_merge_pipeline(
        asset_prefix,
        cfg,
        customer_service_performance_files,
        _transactional_assets.CheckedMergeSpec(
            dataset=dataset,
            unique_key="support_date",
            description=(
                "Customer service performance merged into the Snowflake "
                "table from the staged S3 export, one row per shop-day."
            ),
            check_description=(
                "Verifies no support date holds more than one row after the "
                "merge. The download requests each day once and stamps the "
                "day it asked for, so this is a backstop rather than the "
                "guarantee."
            ),
        ),
    )


def build_conversations_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> _transactional_assets.Pipeline:
    """The customer-service conversation list pipeline for one shop.

    The list is capped at a fixed number of rows rather than dated, so every
    run walks the whole of it and **merges** on the conversation id: a
    conversation that has fallen past the cap keeps its row, which an
    ``INSERT OVERWRITE`` would delete. Its load is what fires the messages
    job.
    """

    dataset = "conversations"
    table_config = cfg.tables[dataset]

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(
            f"{asset_prefix}"
            f"{_transactional_assets.FILES_ASSET_NAMES[dataset]}"
        ),
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token_cx")},
    )
    def conversations_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """One local JSON array of the shop's conversation list, one row per
        conversation, each carrying its newest message."""

        auth = _transactional_assets.credentials(
            cfg, access_token, env=cfg.env_cx
        )
        return _conversation_download.download_conversations(
            context,
            auth,
            local_dir=table_config.local_dir,
            previous_newest_activity=(
                _incremental.newest_conversation_activity(
                    context,
                    snowflake,
                    table_name=table_config.table,
                    column_name=tiktok_constants.payload_column(dataset),
                )
            ),
        )

    return _transactional_assets.build_checked_merge_pipeline(
        asset_prefix,
        cfg,
        conversations_files,
        _transactional_assets.CheckedMergeSpec(
            dataset=dataset,
            unique_key="id",
            check_name="no_duplicate_conversations",
            description=(
                "Customer-service conversations merged into the Snowflake "
                "table from the staged S3 export, one row per conversation."
            ),
            check_description=(
                "Verifies no conversation id holds more than one row after "
                "the merge. The download keeps one copy of a conversation "
                "served twice, so this is a backstop rather than the "
                "guarantee."
            ),
        ),
    )


def build_messages_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> _transactional_assets.Pipeline:
    """The customer-service messages pipeline for one shop.

    Walks only the conversations whose newest message is not stored yet,
    and keeps a conversation's messages only when its walk completes, so a
    stored newest message means a complete conversation. Merges on the
    message id; a message never changes once sent.

    Deliberately takes **no** ``AssetIn`` on the conversations load, though
    it reads that table. Selecting a job's assets with ``.upstream()`` would
    then pull the whole conversation pipeline into the messages job, which
    would rematerialise the very asset whose load fires it.
    """

    dataset = "messages"
    table_config = cfg.tables[dataset]

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=(
            f"{asset_prefix}"
            f"{_transactional_assets.FILES_ASSET_NAMES[dataset]}"
        ),
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token_cx")},
    )
    def messages_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """One local JSON array of the messages of every conversation that
        moved since it was last walked, each stamped with its conversation
        id."""

        auth = _transactional_assets.credentials(
            cfg, access_token, env=cfg.env_cx
        )
        conversation_ids = _incremental.resolve_conversations_needing_messages(
            context,
            snowflake,
            _snowflake.MessageBacklog(
                list_table=cfg.tables["conversations"].table,
                list_column=tiktok_constants.payload_column("conversations"),
                detail_table=table_config.table,
                detail_column=tiktok_constants.payload_column(dataset),
            ),
        )
        return _conversation_download.download_conversation_messages(
            context,
            auth,
            conversation_ids,
            local_dir=table_config.local_dir,
        )

    return _transactional_assets.build_checked_merge_pipeline(
        asset_prefix,
        cfg,
        messages_files,
        _transactional_assets.CheckedMergeSpec(
            dataset=dataset,
            unique_key="id",
            check_name="no_duplicate_messages",
            description=(
                "Customer-service messages merged into the Snowflake table "
                "from the staged S3 export, one row per message."
            ),
            check_description=(
                "Verifies no message id holds more than one row after the "
                "merge. A conversation is walked once per run, so this is a "
                "backstop rather than the guarantee."
            ),
        ),
    )


# Builder per CX dataset, merged into the main registry by :mod:`main`.
CX_PIPELINE_BUILDERS = {
    "customer_service_performance_202407": (
        build_customer_service_performance_202407_pipeline
    ),
    "conversations": build_conversations_pipeline,
    "messages": build_messages_pipeline,
}
