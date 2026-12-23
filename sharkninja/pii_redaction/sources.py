"""Every table the PII redaction jobs redact, keyed by ``SCHEMA.TABLE``."""

from sharkninja.common.pii_redaction import config, strategies
from sharkninja.tiktok_shop import constants as tiktok_constants


def _tiktok_message_configs() -> dict[str, config.TableRedactionConfig]:
    """One config for each TikTok shop's customer-service messages table.

    ``content`` is a JSON string. Its own ``content`` field holds the typed text.
    """
    payload = tiktok_constants.payload_column("messages").upper()
    configs: dict[str, config.TableRedactionConfig] = {}
    for shop in tiktok_constants.SHOPS:
        table = shop.tables["messages"].table
        schema, name = table.split(".")
        configs[table] = config.TableRedactionConfig(
            table_key=table,
            source_table=f"DATA_LAKE.{table}",
            target_table=config.redacted_table(schema, name),
            primary_key=(f"{payload}:id",),
            watermark_column="_LOADED_AT",
            source_asset_key=(
                f"{shop.region}_{shop.brand}_load_messages_to_snowflake"
            ),
            columns={f"{payload}:content.content": strategies.Strategy.TEXT},
        )
    return configs


# A source without a cron starts when its source_asset_key loads.
_HOURLY_CRON = "0 * * * *"


REDACTION_CONFIGS: dict[str, config.TableRedactionConfig] = {
    "ZOOM.INTERACTION_DETAILS": config.TableRedactionConfig(
        table_key="ZOOM.INTERACTION_DETAILS",
        source_table="DATA_LAKE.ZOOM.INTERACTION_DETAILS",
        target_table=config.redacted_table("ZOOM", "INTERACTION_DETAILS"),
        primary_key=("INTERACTION_ID",),
        delta_column="START_TIME",
        watermark_column="_LOADED_AT",
        # The load can start hours late. A cron can then run before the data
        # arrives and skip that day.
        schedule_cron=None,
        source_asset_key="interaction_details_table",
        # dbt joins on names, emails and phone numbers (AGENT_NAME, FROM_,
        # SPEAKERS, ...), so this config copies them as-is. dbt masks them.
        columns={
            "INTERACTION_SUMMARY": strategies.Strategy.TEXT,
            "ITEMS[].text": strategies.Strategy.TEXT,
            "NEXT_STEPS[].next_step": strategies.Strategy.TEXT_ASSIGNEE,
        },
    ),
    # Only the email body is in scope. The job copies the other columns as-is.
    "SF.EMAIL_MESSAGE": config.TableRedactionConfig(
        table_key="SF.EMAIL_MESSAGE",
        source_table=(
            "DATA_LAKE_REPLICATION.DBT_SALESFORCE_PROD_2."
            "STG_SALESFORCE__EMAIL_MESSAGE"
        ),
        target_table=config.redacted_table(
            "SALESFORCE", "STG_SALESFORCE__EMAIL_MESSAGE"
        ),
        primary_key=("ID__C",),
        delta_column="MESSAGEDATE__C",
        schedule_cron=_HOURLY_CRON,  # Salesforce: hourly
        # A business timestamp, not a load time. A row that arrives later than
        # PII_RECURRING_LOOKBACK_DAYS needs a full-refresh ad-hoc run.
        watermark_column="SYSTEMMODSTAMP__C",
        # Email bodies are near-unique -> ~0 cache hit rate, so caching would
        # only add per-batch round-trips and unbounded storage. Redact directly.
        cache_enabled=False,
        columns={
            "TEXTBODY__C": strategies.Strategy.TEXT,
        },
    ),
    # Salesforce writes only to the SSOT object. It has no load-time column, so
    # the event time is the watermark.
    "SF.AI_AGENT_MESSAGE": config.TableRedactionConfig(
        table_key="SF.AI_AGENT_MESSAGE",
        source_table=(
            "DATA_LAKE_REPLICATION.DBT_SALESFORCE_PROD_2."
            "STG_SALESFORCE__SSOT__AI_AGENT_INTERACTION_MESSAGE"
        ),
        target_table=config.redacted_table(
            "SALESFORCE", "STG_SALESFORCE__SSOT__AI_AGENT_INTERACTION_MESSAGE"
        ),
        primary_key=("SSOT__ID__C",),
        delta_column="SSOT__MESSAGESENTTIMESTAMP__C",
        watermark_column="SSOT__MESSAGESENTTIMESTAMP__C",
        schedule_cron=_HOURLY_CRON,  # Salesforce: hourly
        cache_enabled=True,  # Agent messages repeat the same text.
        columns={
            "SSOT__CONTENTTEXT__C": strategies.Strategy.TEXT,
        },
    ),
    # An empty recurring window does not create the target table. Run an
    # ad-hoc backfill first, so that dbt can read the table.
    "SF.CONVERSATION_ENTRY": config.TableRedactionConfig(
        table_key="SF.CONVERSATION_ENTRY",
        source_table=(
            "DATA_LAKE_REPLICATION.DBT_SALESFORCE_PROD_2."
            "STG_SALESFORCE__CONVERSATION_ENTRY"
        ),
        target_table=config.redacted_table(
            "SALESFORCE", "STG_SALESFORCE__CONVERSATION_ENTRY"
        ),
        primary_key=("ID__C",),
        delta_column="ENTRYTIME__C",
        watermark_column="SYSTEMMODSTAMP__C",
        schedule_cron=_HOURLY_CRON,  # Salesforce: hourly
        cache_enabled=True,  # Chat messages repeat the same text.
        columns={
            "MESSAGE__C": strategies.Strategy.TEXT,
        },
    ),
    # Sprout Social inbox: customer comments, DMs and agent replies.
    # Only the message text is in scope. The job copies names, links and IDs.
    "SPROUT_SOCIAL.MESSAGE": config.TableRedactionConfig(
        table_key="SPROUT_SOCIAL.MESSAGE",
        source_table="DATA_LAKE.SPROUT_SOCIAL.MESSAGE",
        target_table=config.redacted_table("SPROUT_SOCIAL", "MESSAGE"),
        primary_key=("GUID",),
        delta_column="CREATED_TIME",
        # Fivetran sets this time at each sync, so the job also redacts
        # edited and re-synced messages.
        watermark_column="_FIVETRAN_SYNCED",
        schedule_cron=_HOURLY_CRON,  # Fivetran syncs about hourly
        cache_enabled=True,  # About a quarter of the texts repeat.
        columns={
            "TEXT": strategies.Strategy.TEXT,
        },
    ),
    **_tiktok_message_configs(),
}

for _cfg in REDACTION_CONFIGS.values():
    config.assert_config_valid(_cfg)
