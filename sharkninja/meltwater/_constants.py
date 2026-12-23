"""Constants for the Meltwater project. See meltwater.md for context."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("meltwater")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "MELTWATER"

SEARCHES_TABLE: Final = f"{SCHEMA_NAME}.SEARCHES"
SEARCH_ANALYTICS_TABLE: Final = f"{SCHEMA_NAME}.SEARCH_ANALYTICS"
SEARCH_ENGAGEMENT_TABLE: Final = f"{SCHEMA_NAME}.SEARCH_ENGAGEMENT"
SEARCH_TOP_ANALYTICS_TABLE: Final = f"{SCHEMA_NAME}.SEARCH_TOP_ANALYTICS"

SEARCHES_STAGE: Final = f"{SCHEMA_NAME}.SEARCHES_STAGE"
SEARCH_ANALYTICS_STAGE: Final = f"{SCHEMA_NAME}.SEARCH_ANALYTICS_STAGE"
SEARCH_ENGAGEMENT_STAGE: Final = f"{SCHEMA_NAME}.SEARCH_ENGAGEMENT_STAGE"
SEARCH_TOP_ANALYTICS_STAGE: Final = f"{SCHEMA_NAME}.SEARCH_TOP_ANALYTICS_STAGE"

SEARCH_ANALYTICS_LOAD_BUFFER_TABLE: Final = (
    f"{SCHEMA_NAME}.SEARCH_ANALYTICS_LOAD_BUFFER"
)
SEARCH_ENGAGEMENT_LOAD_BUFFER_TABLE: Final = (
    f"{SCHEMA_NAME}.SEARCH_ENGAGEMENT_LOAD_BUFFER"
)
SEARCH_TOP_ANALYTICS_LOAD_BUFFER_TABLE: Final = (
    f"{SCHEMA_NAME}.SEARCH_TOP_ANALYTICS_LOAD_BUFFER"
)

JSON_FILE_FORMAT: Final = f"{SCHEMA_NAME}.MELTWATER_JSON_FORMAT"

# Record keys, shared by the JSON written to S3 and the COPY column list.
ID_COLUMN: Final = "search_id"
NAME_COLUMN: Final = "search_name"
COUNTRY_SCOPE_COLUMN: Final = "country_scope"
REPORT_DATE_COLUMN: Final = "report_date"
DATA_COLUMN: Final = "json_data"
# API call time, as opposed to _loaded_at (the COPY time, set in SQL).
RETRIEVED_AT_KEY: Final = "_retrieved_at"

S3_PREFIX_SEARCHES: Final = "meltwater/searches"
S3_PREFIX_SEARCH_ANALYTICS: Final = "meltwater/search_analytics"
S3_PREFIX_SEARCH_ENGAGEMENT: Final = "meltwater/search_engagement"
S3_PREFIX_SEARCH_TOP_ANALYTICS: Final = "meltwater/search_top_analytics"
SEARCHES_FILE_NAME: Final = "searches.json"
SEARCH_ANALYTICS_FILE_NAME: Final = "search_analytics.json"
SEARCH_ENGAGEMENT_FILE_NAME: Final = "search_engagement.json"
SEARCH_TOP_ANALYTICS_FILE_NAME: Final = "search_top_analytics.json"

API_BASE_URL: Final = "https://api.meltwater.com"
SEARCHES_ENDPOINT: Final = f"{API_BASE_URL}/v3/searches"
ANALYTICS_ENDPOINT_TEMPLATE: Final = f"{API_BASE_URL}/v3/analytics/{{}}"
ENGAGEMENT_ENDPOINT_TEMPLATE: Final = (
    f"{API_BASE_URL}/v3/analytics/{{}}/custom"
)

# The engagement endpoint accepts at most 3 measures per call, so the 12
# available measures are fetched in 4 calls and merged back into one record.
# Each group is one API call: adding a measure means adding a group.
ENGAGEMENT_ANALYSIS_TYPE: Final = "measure_statistics"
MAX_MEASURES_PER_CALL: Final = 3
ENGAGEMENT_MEASURE_GROUPS: Final[tuple[tuple[str, ...], ...]] = (
    ("engagement", "social_engagement_likes", "social_engagement_shares"),
    ("social_engagement_reactions", "social_engagement_replies", "reach"),
    ("views", "estimated_views", "social_echo"),
    ("social_echo_facebook", "social_echo_reddit", "social_echo_x"),
)
# The pre-defined "top" endpoints. Each returns {document_count, <named
# list>}, so one call per (search, market) each. The second item names the
# list inside the response.
TOP_ANALYTICS_ENDPOINT_TEMPLATE: Final = (
    f"{API_BASE_URL}/v3/analytics/{{}}/{{}}"
)
TOP_ANALYTICS_ENDPOINTS: Final[tuple[tuple[str, str], ...]] = (
    ("top_topics", "topics"),
    ("top_keyphrases", "keyphrases"),
    ("top_entities", "entities"),
    ("top_tags", "tags"),
)
# The parameter is `size`; `limit` is silently ignored, which would leave
# tags and topics on their default of 10. Same call either way, so ask.
TOP_ANALYTICS_SIZE_PARAM: Final = "size"
TOP_ANALYTICS_SIZE: Final = 100

# Sources use the custom endpoint, not GET /top_sources: that one covers
# only X (980 of 5,413 documents, all Twitter authors). "Sources" is three
# questions - which platform, which publication, which author - and
# top_terms groups on one dimension at a time, hence three calls.
TOP_TERMS_ANALYSIS_TYPE: Final = "top_terms"
# The endpoint accepts 1-100 and rejects anything larger.
TOP_TERMS_LIMIT: Final = 50
TOP_TERMS_DIMENSIONS: Final[tuple[tuple[str, str], ...]] = (
    ("top_platforms", "source"),
    ("top_publications", "editorial_source_name"),
    ("top_influencers", "author_handle"),
)

# Both kinds land in one table, told apart by analytic_type.
TOP_ANALYTICS_TYPE_COUNT: Final = len(TOP_ANALYTICS_ENDPOINTS) + len(
    TOP_TERMS_DIMENSIONS
)
ANALYTIC_TYPE_COLUMN: Final = "analytic_type"
TOP_TERMS_DIMENSION_KEY: Final = "dimension"

# Keys inside the engagement response body.
ENGAGEMENT_RESULT_KEY: Final = "result"
ENGAGEMENT_ANALYSIS_KEY: Final = "analysis"
DOCUMENT_COUNT_KEY: Final = "document_count"

API_KEY_HEADER: Final = "apikey"
API_KEY_ENV_VAR: Final = "MELTWATER_API_TOKEN"

# `country` is a filter, not a group-by, so each market costs its own call.
# 'ALL' is unfiltered and is not the sum of the four markets.
ALL_COUNTRIES_SCOPE: Final = "ALL"
COUNTRIES: Final[tuple[str, ...]] = ("US", "GB", "DE", "FR")
COUNTRY_SCOPES: Final[tuple[str, ...]] = (ALL_COUNTRIES_SCOPE, *COUNTRIES)

# SEARCH_TOP_ANALYTICS costs 7 calls per (search, market), so it runs on a
# shorter market list. DE and FR are left out: the tracked searches match
# English-language content only.
# SEARCH_ANALYTICS and SEARCH_ENGAGEMENT still use the full COUNTRY_SCOPES list,
# so their history is unaffected.
# Re-add DE and FR when localized searches make their top-analytics results useful.
DETAIL_COUNTRIES: Final[tuple[str, ...]] = ("US", "GB")
DETAIL_COUNTRY_SCOPES: Final[tuple[str, ...]] = (
    ALL_COUNTRIES_SCOPE,
    *DETAIL_COUNTRIES,
)

API_TIMEZONE: Final = "UTC"
DATE_FORMAT: Final = "%Y-%m-%d"
API_TIMESTAMP_SUFFIX: Final = "T00:00:00"

# Three tiers apply: 500/day, 2000/hour, 100/minute. The 0.7s floor covers the
# minute and second tiers; the daily cap is what keeps the hourly tier
# unreachable.
MAX_DAILY_API_CALLS: Final = 500
MIN_REQUEST_INTERVAL_SECONDS: Final = 0.7
MAX_RETRIES: Final = 5
REQUEST_TIMEOUT_SECONDS: Final = 60
# *-Reset holds seconds remaining, not a Unix timestamp.
MAX_RETRY_WAIT_SECONDS: Final = 300

# Each search costs 5 markets x (1 analytics + 4 engagement) plus 3 detail
# markets x 7 top analytics = 46 calls. Keep the list short - the daily limit
# is 500. Empty fails the run.
ANALYTICS_SEARCH_IDS: Final[tuple[str, ...]] = (
    "28900710",  # Owned: Shark CryoGlow
    "28950526",  # Competitor: OmniLux
    "28950497",  # Competitor: CurrentBody
    "28950601",  # Competitor: Therabody
    "28954920",  # Competitor: iRestore
    "28954894",  # Competitor: Revolution Pro
    "28954932",  # Competitor: INIA
    "28954942",  # Competitor: Newkey
)

PARTITION_START_DATE: Final = "2026-08-01"
PARTITION_TIMEZONE: Final = "UTC"
SCHEDULE_CRON: Final = "0 6 * * *"
