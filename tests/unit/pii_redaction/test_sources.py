"""Unit tests for the tables the PII redaction jobs redact."""

from sharkninja.common.pii_redaction import config, strategies
from sharkninja.pii_redaction import sources
from sharkninja.tiktok_shop import constants as tiktok_constants


def test_every_tiktok_shop_redacts_its_messages() -> None:
    """Every TikTok shop redacts its messages."""
    database = sources.REDACTION_CONFIGS[
        "ZOOM.INTERACTION_DETAILS"
    ].target_table.split(".")[0]
    for shop in tiktok_constants.SHOPS:
        schema = f"TIKTOK_SHOP_{shop.region.upper()}_{shop.brand.upper()}"
        cfg = sources.REDACTION_CONFIGS[f"{schema}.MESSAGES_CX"]
        assert cfg.source_table == f"DATA_LAKE.{schema}.MESSAGES_CX"
        assert cfg.target_table == f"{database}.{schema}_REDACTED.MESSAGES_CX"
        assert cfg.primary_key == ("MESSAGES_CX_DATA:id",)
        assert cfg.watermark_column == "_LOADED_AT"
        assert cfg.schedule_cron is None
        assert cfg.source_asset_key == (
            f"{shop.region}_{shop.brand}_load_messages_to_snowflake"
        )
        assert cfg.columns == {
            "MESSAGES_CX_DATA:content.content": strategies.Strategy.TEXT
        }


def test_seed_configs_present_and_valid() -> None:
    """Seed configs present and valid."""
    assert "ZOOM.INTERACTION_DETAILS" in sources.REDACTION_CONFIGS
    zoom = sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"]
    assert zoom.primary_key == ("INTERACTION_ID",)
    assert zoom.columns["INTERACTION_SUMMARY"] is strategies.Strategy.TEXT
    for cfg in sources.REDACTION_CONFIGS.values():
        for path in cfg.columns:
            config.parse_column_path(path)


def test_no_config_redacts_its_source_in_place() -> None:
    """No config redacts its source in place.

    An in-place write loses the raw data. The next run then redacts the
    redacted text again.
    """
    for key, cfg in sources.REDACTION_CONFIGS.items():
        assert cfg.target_table != cfg.source_table, key


def test_email_message_config_precise() -> None:
    """Email message config precise."""
    email = sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"]
    assert email.enabled is True
    assert email.primary_key == ("ID__C",)
    assert email.source_table == (
        "DATA_LAKE_REPLICATION.DBT_SALESFORCE_PROD_2."
        "STG_SALESFORCE__EMAIL_MESSAGE"
    )
    assert email.target_table != email.source_table
    assert (
        ".SALESFORCE_REDACTED.STG_SALESFORCE__EMAIL_MESSAGE"
        in email.target_table
    )
    assert email.columns["TEXTBODY__C"] is strategies.Strategy.TEXT
    assert email.schedule_cron == "0 * * * *"  # Salesforce: hourly


def test_delta_columns_are_business_dates() -> None:
    """Delta columns are business dates."""
    assert (
        sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"].delta_column
        == "START_TIME"
    )
    assert (
        sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"].delta_column
        == "MESSAGEDATE__C"
    )


def test_zoom_hashes_nothing() -> None:
    """Zoom hashes nothing because dbt masks the copied names and emails."""
    zoom = sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"]
    assert strategies.Strategy.HASH not in zoom.columns.values()


def test_configs_carry_watermark_columns() -> None:
    """Configs carry watermark columns."""
    assert (
        sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"].watermark_column
        == "_LOADED_AT"
    )
    assert (
        sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"].watermark_column
        == "SYSTEMMODSTAMP__C"
    )
    assert (
        sources.REDACTION_CONFIGS["SF.AI_AGENT_MESSAGE"].watermark_column
        == "SSOT__MESSAGESENTTIMESTAMP__C"
    )


def test_ai_agent_message_config_precise() -> None:
    """AI agent message config precise."""
    ai = sources.REDACTION_CONFIGS["SF.AI_AGENT_MESSAGE"]
    assert ai.enabled is True
    assert ai.primary_key == ("SSOT__ID__C",)
    assert ai.source_table.endswith(
        "STG_SALESFORCE__SSOT__AI_AGENT_INTERACTION_MESSAGE"
    )
    assert (
        ".SALESFORCE_REDACTED.STG_SALESFORCE__SSOT__AI_AGENT_INTERACTION_MESSAGE"
        in ai.target_table
    )
    # The SSOT object has no load-time column, so the event time is both the
    # watermark and the delta column.
    assert ai.watermark_column == "SSOT__MESSAGESENTTIMESTAMP__C"
    assert ai.delta_column == "SSOT__MESSAGESENTTIMESTAMP__C"
    assert ai.columns == {"SSOT__CONTENTTEXT__C": strategies.Strategy.TEXT}
    assert ai.cache_enabled is True  # agent turns repeat -> cache pays off
    assert ai.schedule_cron == "0 * * * *"  # Salesforce: hourly


def test_conversation_entry_config_precise() -> None:
    """Conversation entry config precise."""
    entry = sources.REDACTION_CONFIGS["SF.CONVERSATION_ENTRY"]
    assert entry.enabled is True
    assert entry.primary_key == ("ID__C",)
    assert entry.source_table == (
        "DATA_LAKE_REPLICATION.DBT_SALESFORCE_PROD_2."
        "STG_SALESFORCE__CONVERSATION_ENTRY"
    )
    assert (
        ".SALESFORCE_REDACTED.STG_SALESFORCE__CONVERSATION_ENTRY"
        in entry.target_table
    )
    # Rows are only appended, so the modstamp follows the arrival time.
    assert entry.watermark_column == "SYSTEMMODSTAMP__C"
    assert entry.delta_column == "ENTRYTIME__C"
    # Only the message text is redacted; the actor name is copied as-is.
    assert entry.columns == {"MESSAGE__C": strategies.Strategy.TEXT}
    # Live-chat turns repeat boilerplate, so the cache pays off once text lands.
    assert entry.cache_enabled is True
    assert entry.schedule_cron == "0 * * * *"  # Salesforce: hourly


def test_recurring_cadences_are_sane() -> None:
    # The Zoom load can start hours late, so its load sensor starts the run.
    """Recurring cadences are sane."""
    assert (
        sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"].schedule_cron
        is None
    )
    for key in (
        "SF.EMAIL_MESSAGE",
        "SF.AI_AGENT_MESSAGE",
        "SF.CONVERSATION_ENTRY",
    ):
        assert sources.REDACTION_CONFIGS[key].schedule_cron == "0 * * * *"
        assert sources.REDACTION_CONFIGS[key].source_asset_key is None
    assert (
        sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"].source_asset_key
        == "interaction_details_table"
    )


def test_every_recurring_source_has_exactly_one_trigger() -> None:
    # With no trigger, the job never redacts the source automatically. With
    # two triggers, the job redacts the same window twice.
    """Every recurring source has exactly one trigger."""
    for key, entry in sources.REDACTION_CONFIGS.items():
        if not (entry.enabled and entry.watermark_column):
            continue
        triggers = [
            name
            for name, value in (
                ("schedule_cron", entry.schedule_cron),
                ("source_asset_key", entry.source_asset_key),
            )
            if value
        ]
        assert len(triggers) == 1, f"{key} has triggers {triggers}"


def test_cache_enabled_per_table() -> None:
    # Zoom transcripts reuse fragments -> cache on; SF email bodies are unique
    # -> cache off (no round-trips / unbounded growth for ~0 reuse).
    """Cache enabled per table."""
    assert sources.REDACTION_CONFIGS["ZOOM.INTERACTION_DETAILS"].cache_enabled
    assert not sources.REDACTION_CONFIGS["SF.EMAIL_MESSAGE"].cache_enabled


def test_sprout_social_message_config_precise() -> None:
    """Sprout Social redacts only the message text, hourly, with a cache."""
    sprout = sources.REDACTION_CONFIGS["SPROUT_SOCIAL.MESSAGE"]
    assert sprout.enabled is True
    assert sprout.source_table == "DATA_LAKE.SPROUT_SOCIAL.MESSAGE"
    assert sprout.target_table.endswith(".SPROUT_SOCIAL_REDACTED.MESSAGE")
    assert sprout.primary_key == ("GUID",)
    assert sprout.delta_column == "CREATED_TIME"
    assert sprout.watermark_column == "_FIVETRAN_SYNCED"
    # Names, links and IDs are not in the redaction scope.
    assert sprout.columns == {"TEXT": strategies.Strategy.TEXT}
    assert sprout.cache_enabled is True  # short comments repeat
    assert sprout.schedule_cron == "0 * * * *"
    assert sprout.source_asset_key is None
