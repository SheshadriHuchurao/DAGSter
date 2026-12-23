"""Constants for the CreatorIQ ingestion pipeline."""

import dataclasses
from typing import Final

from sharkninja.common import division, env_id

DOMAIN: Final = division.DomainName("creator_iq")
EGC_DOMAIN: Final = division.DomainName("creator_iq_egc")

# API configuration.
API_BASE_URL: Final = "https://apis.creatoriq.com"
API_KEY_HEADER: Final = "x-api-key"

CAMPAIGNS_PATH: Final = "/crm/v1/api/campaigns"
CAMPAIGN_PUBLISHERS_PATH: Final = (
    "/crm/v1/api/campaign/{campaign_id}/publishers"
)
CAMPAIGN_PUBLISHER_PROFILES_PATH: Final = (
    "/crm/v1/api/campaign/{campaign_id}/publishersList"
)
CAMPAIGN_ACTIVITY_PATH: Final = "/crm/v1/api/campaign/{campaign_id}/activity"
PAYABLES_PATH: Final = "/payments/v1/payables"
PAYOUTS_PATH: Final = "/payments/v1/payouts"
TRANSACTIONS_PATH: Final = "/crm/v1/api/ecommerce/transactions"
DIVISIONS_PATH: Final = "/crm/v1/api/divisions"
BRANDS_PATH: Final = "/crm/v1/api/brands"

# Page sizes the API accepts. publishersList falls back to 20 without one.
CAMPAIGNS_PAGE_SIZE: Final = 100
CAMPAIGN_PUBLISHERS_PAGE_SIZE: Final = 1000
CAMPAIGN_ACTIVITY_PAGE_SIZE: Final = 500
PAYMENTS_PAGE_SIZE: Final = 200
TRANSACTIONS_PAGE_SIZE: Final = 1000

# The API allows 5 requests a second per key. Stay below it.
MAX_REQUESTS_PER_SECOND: Final = 4.0
CAMPAIGN_FETCH_WORKERS: Final = 4
MAX_RETRIES: Final = 5
# More failed campaigns than this in one run means a bad request.
MAX_FAILED_CAMPAIGNS: Final = 10
REQUEST_TIMEOUT_SECONDS: Final = 120
RETRY_BACKOFF_CAP_SECONDS: Final = 60

RECORDS_PER_FILE: Final = 5000

# Hourly uses about 70% of the 100,000 API requests a day of the main key.
# Run less often if the "api_requests" metadata shows it getting close.

# A main run takes about 21 minutes. Start it at minute 30 so it ends before
# the dbt run, which reads these tables near minute 10.
MAIN_SCHEDULE_CRON: Final = "30 * * * *"
# An EGC run takes about 1 minute, so it ends before the dbt run at minute 10.
EGC_SCHEDULE_CRON: Final = "0 * * * *"
TIMEZONE: Final = "America/New_York"

# Keys the pipeline adds to each record. The underscore marks them as ours.
RETRIEVED_AT_KEY: Final = "_RetrievedAt"
CAMPAIGN_ID_KEY: Final = "_CampaignId"
CAMPAIGN_CONTEXT_KEY: Final = "_CampaignContext"

# Creator contact details are not landed. Description is a free-text bio that
# often holds an email address.
CONTACT_FIELDS: Final = frozenset(
    {
        "City",
        "Description",
        "Email",
        "Email1",
        "Fax",
        "FinanceContact",
        "LegalGuardian",
        "LegalGuardianContact",
        "PhoneNumber1",
        "PhoneNumber1Description",
        "PhoneNumber2",
        "PhoneNumber2Description",
        "PhoneNumber3",
        "PhoneNumber3Description",
        "PhoneType",
        "PrimaryContact",
        "ShipToAddress",
        "State",
        "StreetAddress",
        "StreetAddress2",
        "ZipCode",
    }
)


@dataclasses.dataclass(frozen=True)
class Instance:
    """One CreatorIQ instance: the key, the schedule and where it lands.

    Each instance has its own key, so its own API rate limit.
    """

    domain: division.DomainName
    schema_name: str
    api_key_env_var: str
    schedule_cron: str


MAIN: Final = Instance(
    DOMAIN, "CREATOR_IQ", "CREATORIQ_API_KEY", MAIN_SCHEDULE_CRON
)
# EGC (employee generated content) is a small instance with its own key.
EGC: Final = Instance(
    EGC_DOMAIN, "CREATOR_IQ_EGC", "CREATORIQ_EGC_API_KEY", EGC_SCHEDULE_CRON
)


@dataclasses.dataclass(frozen=True)
class KeyColumn:
    """One key column of a table and the record field it is read from."""

    column: str
    json_key: str


@dataclasses.dataclass(frozen=True)
class Table:
    """One CreatorIQ data set and the Snowflake objects it lands in."""

    name: str
    path: str
    keys: tuple[KeyColumn, ...]
    per_campaign: bool = False
    instance: Instance = MAIN

    @property
    def table(self) -> str:
        """Schema-qualified target table."""
        return f"{self.instance.schema_name}.{self.name.upper()}"

    @property
    def batch_table(self) -> str:
        """Session table that holds one run's records before the MERGE."""
        return f"{self.instance.schema_name}.{self.name.upper()}_BATCH"

    @property
    def stage(self) -> str:
        """Snowflake stage over the table's S3 prefix."""
        return f"{self.instance.schema_name}.{self.name.upper()}_STAGE"

    @property
    def s3_prefix(self) -> str:
        """S3 prefix scoped by environment, so dev runs never touch prod."""
        # as_posix keeps "/" separators when a dev run is on Windows.
        return f"{env_id.path.as_posix()}/{self.instance.domain}/{self.name}"

    @property
    def asset_names(self) -> tuple[str, str]:
        """The upload asset name and the load asset name."""
        domain = self.instance.domain
        return (
            f"{domain}_{self.name}_in_s3",
            f"{domain}_load_{self.name}_to_snowflake",
        )


_CAMPAIGN_KEY: Final = KeyColumn("campaign_id", CAMPAIGN_ID_KEY)

CAMPAIGNS: Final = Table(
    "campaigns", CAMPAIGNS_PATH, (KeyColumn("campaign_id", "CampaignId"),)
)
CAMPAIGN_PUBLISHERS: Final = Table(
    "campaign_publishers",
    CAMPAIGN_PUBLISHERS_PATH,
    (_CAMPAIGN_KEY, KeyColumn("publisher_id", "PublisherId")),
    per_campaign=True,
)
CAMPAIGN_PUBLISHER_PROFILES: Final = Table(
    "campaign_publisher_profiles",
    CAMPAIGN_PUBLISHER_PROFILES_PATH,
    (_CAMPAIGN_KEY, KeyColumn("publisher_id", "PublisherId")),
    per_campaign=True,
)
CAMPAIGN_ACTIVITY: Final = Table(
    "campaign_activity",
    CAMPAIGN_ACTIVITY_PATH,
    (_CAMPAIGN_KEY, KeyColumn("activity_id", "Id")),
    per_campaign=True,
)
PAYABLES: Final = Table(
    "payables", PAYABLES_PATH, (KeyColumn("payable_id", "PayableID"),)
)
PAYOUTS: Final = Table(
    "payouts", PAYOUTS_PATH, (KeyColumn("payout_id", "PayoutID"),)
)
TRANSACTIONS: Final = Table(
    "transactions",
    TRANSACTIONS_PATH,
    (KeyColumn("transaction_id", "CiqTransactionId"),),
)
DIVISIONS: Final = Table(
    "divisions", DIVISIONS_PATH, (KeyColumn("division_id", "Id"),)
)
BRANDS: Final = Table(
    "brands", BRANDS_PATH, (KeyColumn("brand_id", "BrandId"),)
)

TABLES: Final = (
    CAMPAIGNS,
    CAMPAIGN_PUBLISHERS,
    CAMPAIGN_PUBLISHER_PROFILES,
    CAMPAIGN_ACTIVITY,
    PAYABLES,
    PAYOUTS,
    TRANSACTIONS,
    DIVISIONS,
    BRANDS,
)
# EGC pays commissions through payroll, and its campaigns have no division or
# advertiser, so it skips payments, divisions and brands.
EGC_TABLES: Final = tuple(
    dataclasses.replace(table, instance=EGC)
    for table in TABLES
    if table not in (PAYABLES, PAYOUTS, DIVISIONS, BRANDS)
)
