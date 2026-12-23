"""Constants for the Haus project.

Daily experiments and weekly plan scenarios, each appending raw JSON.

See ``haus.md`` for the pipeline details.
"""

from typing import Final

from sharkninja.common import division

# Domain drives the job name prefix and the `domain` tag
# (see sharkninja.common.utils.define_asset_job).
DOMAIN: Final = division.DomainName("haus")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "HAUS"

# Snowflake table / stage. The database is read at runtime from the
# SNOWFLAKE_DATABASE env var via the snowflake resource, never hardcoded here.
EXPERIMENTS_TABLE: Final = f"{SCHEMA_NAME}.EXPERIMENTS"
EXPERIMENTS_STAGE: Final = f"{SCHEMA_NAME}.EXPERIMENTS_STAGE"
JSON_FILE_FORMAT: Final = f"{SCHEMA_NAME}.HAUS_JSON_FORMAT"

# Columns: experiment_id is pulled out of the JSON into its own column for
# efficient filtering/joining; json_data holds the full experiment object.
# RESULTS_KEY is the key under which each record nests its detail payload.
ID_COLUMN: Final = "experiment_id"
DATA_COLUMN: Final = "json_data"
RESULTS_KEY: Final = "experiment_results"
# Stamped on each record at fetch time; pulled into its own _retrieved_at
# column at load and stripped from json_data so json_data stays the pure API
# object. _loaded_at (the COPY time) is set separately in SQL.
RETRIEVED_AT_KEY: Final = "_retrieved_at"

# S3 staging prefix and object name for the uploaded JSON (no local disk).
S3_PREFIX: Final = "haus/experiments"
EXPERIMENTS_FILE_NAME: Final = "experiments.json"

# API configuration. Domain and paths are public; credentials are NOT here -
# they are read at runtime from env vars by NAME only (see assets module).
API_BASE_URL: Final = "https://geolift.apis.haus"
EXPERIMENTS_ENDPOINT: Final = f"{API_BASE_URL}/v1/experiments"

# Env var NAMES holding the Basic-auth token pair. Values never appear in
# source; read via EnvVar(NAME).get_value().
TOKEN_ID_ENV_VAR: Final = "HAUS_TOKEN_ID"
TOKEN_SECRET_ENV_VAR: Final = "HAUS_TOKEN_SECRET"

# The Haus organization id (required ?org_id= query parameter). This is an org
# identifier, not a secret, so it is a plain constant. Find it in the Haus App
# under Organization -> Organization Details.
ORG_ID: Final = "9eaf90c7-729b-4e25-b011-5aeac588e3ed"

# Schedule
TIMEZONE: Final = "America/New_York"

# Per-request timeout shared by both Haus API clients.
REQUEST_TIMEOUT_SECONDS: Final = 60

# ---------------------------------------------------------------------------
# Plan scenarios (Scenario Planner API): a different host and auth scheme
# from the experiments API.
# ---------------------------------------------------------------------------
PLANS_API_BASE_URL: Final = "https://public-api.haus.io"
PLAN_SCENARIOS_ENDPOINT: Final = f"{PLANS_API_BASE_URL}/v1/plans/scenarios"

# Env var NAME holding the Plans-scoped Bearer token (value never in source).
PLANS_TOKEN_ENV_VAR: Final = "HAUS_PLANS_TOKEN"

PLAN_SCENARIOS_TABLE: Final = f"{SCHEMA_NAME}.PLAN_SCENARIOS"
PLAN_SCENARIOS_STAGE: Final = f"{SCHEMA_NAME}.PLAN_SCENARIOS_STAGE"
PLAN_SCENARIOS_S3_PREFIX: Final = "haus/plan_scenarios"
PLAN_SCENARIOS_FILE_NAME: Final = "plan_scenarios.json"

# No model-list endpoint exists, so every country x product line is requested.
# Unserved models answer 404 and are skipped.
PLAN_PRODUCT_LINES: Final[tuple[str, ...]] = (
    "air_fryer",
    "corded",
    "cordless",
    "crispi",
    "dcc",
    "espresso",
    "fan",
    "frozen_treats",
    "has",
    "motorized",
    "outdoor",
    "robot",
    "skincare",
)
PLAN_COUNTRIES: Final[tuple[str, ...]] = ("US", "GB", "DE", "FR")

# KPI name suffix by country, as the API's 404 body lists the names: DE and
# FR models end in ``_no_tt_``; US and GB have no suffix.
PLAN_KPI_SUFFIX_BY_COUNTRY: Final[dict[str, str]] = {
    "DE": "_no_tt_",
    "FR": "_no_tt_",
}
# These DE and FR product lines end in ``_without_tt_`` instead.
PLAN_KPI_WITHOUT_TT_LINES: Final = frozenset(
    {"crispi", "dcc", "frozen_treats"}
)

# Every cMMM KPI reports in whole weeks (Monday to Sunday).
# A plan must start in the future.
# So each run plans the next PLAN_WEEKS whole weeks.
PLAN_WEEKS: Final = 4

# ---------------------------------------------------------------------------
# Past performance: what each channel spent and returned over past weeks.
# Same host as the Scenario Planner API but a separate token and scope.
# ---------------------------------------------------------------------------
PAST_PERFORMANCE_ENDPOINT: Final = f"{PLANS_API_BASE_URL}/v1/past-performance"

# Env var NAME holding the Past Performance-scoped Bearer token. The Plans
# token gets 403 on this endpoint.
PAST_PERFORMANCE_TOKEN_ENV_VAR: Final = "HAUS_PAST_PERFORMANCE_TOKEN"

PAST_PERFORMANCE_TABLE: Final = f"{SCHEMA_NAME}.PAST_PERFORMANCE"
PAST_PERFORMANCE_STAGE: Final = f"{SCHEMA_NAME}.PAST_PERFORMANCE_STAGE"
PAST_PERFORMANCE_S3_PREFIX: Final = "haus/past_performance"
PAST_PERFORMANCE_FILE_NAME: Final = "past_performance.json"

# Haus data lags the run date by about a week. Two weeks of lag keep the
# Monday run inside the data when Haus refreshes late; older data answers 422.
PAST_PERFORMANCE_WEEKS: Final = 4
PAST_PERFORMANCE_LAG_WEEKS: Final = 2
