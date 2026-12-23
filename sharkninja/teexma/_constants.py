"""Constants for the TEEXMA project."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("teexma")
GROUP_NAME: Final = str(DOMAIN)
SCHEMA_NAME: Final = "TEEXMA"

# Schedule. TEEXMA has no change tracking, so every run is a full snapshot.
# Daily, before the US workday.
SCHEDULE_CRON: Final = "0 6 * * *"
TIMEZONE: Final = "America/New_York"

# The constants hold variable names, not secrets, so credentials stay out
# of the repository. The run reads each value from its environment variable.
USERNAME_ENV_VAR: Final = "TEEXMA_USERNAME"
PASSWORD_ENV_VAR: Final = "TEEXMA_PASSWORD"

# API configuration
HOST: Final = "sharkninja-lims.teexma.com"
BASE_URL: Final = f"https://{HOST}"
LOGIN_URL: Final = f"{BASE_URL}/TxAuthentication/api/Manual"
# The login fails with a blank 400 error without an authorized return URL.
LOGIN_RETURN_URL: Final = f"{BASE_URL}/TEEXMA/auth-callback?r=/"
API_URL: Final = f"{BASE_URL}/TxBusinessRest/api"
OBJECT_TYPES_ENDPOINT: Final = f"{API_URL}/Structure/objecttype"
ATTRIBUTES_ENDPOINT: Final = f"{API_URL}/Structure/attribute"
TABLE_TYPES_ENDPOINT: Final = f"{API_URL}/Structure/tabletype"
UNITS_ENDPOINT: Final = f"{API_URL}/Structure/unit"
LINK_TYPES_ENDPOINT: Final = f"{API_URL}/Structure/linkType"
CHILDREN_ENDPOINT: Final = f"{API_URL}/Objects/read/childrens"
VALUES_ENDPOINT: Final = f"{API_URL}/Objects/ids/attributes/ids"
# The server returns an empty 403 above about 2048 query characters. Limiting
# the full URL to this size also keeps the query below that limit.
MAX_URL_LENGTH: Final = 2000
MAX_OBJECTS_PER_REQUEST: Final = 30
REQUEST_TIMEOUT_SECONDS: Final = 120
MAX_RETRIES: Final = 5
# Logins are limited to 10 a minute, so a token that keeps failing stops the run.
MAX_RELOGINS: Final = 2
# Attempts per login on a transient error (9 logins per run at most).
MAX_LOGIN_ATTEMPTS: Final = 3
# The vendor gives no data-endpoint limit, so parallel load stays small. 1 turns it off.
MAX_PARALLEL_REQUESTS: Final = 3

OBJECT_TYPE_IDS: Final = {
    5227: "DQTP Projects",
    20: "Test Requests",
    21: "Lab Requests",
    70: "Tests",
    5236: "Protocol Requests",
    51: "Test Library",
    29: "Group of Samples",
    5244: "Individual Samples",
    5217: "Model Number",
    5261: "Component",
    5215: "Product Categories",
    24: "Laboratories",
    5242: "KPI",
    # Reference records that the types above only link to. Without them a
    # link such as Factory or Market Country is a bare id in Snowflake.
    34: "Factories",
    116: "Countries",
    5216: "Business Unit",
    5224: "Test Types Categories",
    5231: "Product Categories Codes",
    5232: "Test Types Categories x Product Categories Codes",
    2161: "Storage Areas",
    # People records (Contacts 1, Distribution Lists 28) hold personal data, so
    # the module does not read them. Links to people stay as bare ids.
    31: "Companies",
    71: "Equipment",
    2159: "Authorizations",
    5238: "Log Events",
    5254: "RPN",
    5257: "GRR Request",
    # Records that only Equipment links to. No type links further from these.
    102: "Equipment Interventions",
    1147: "Equipment Families",
}
# An empty response usually means lost read rights, so the run stops. These
# types can really have no records, so for them empty is a valid snapshot.
ALLOW_EMPTY_TYPE_IDS: Final[frozenset[int]] = frozenset()
ENUMERATION_TYPE: Final = "ottEnumeration"
# Layout-only attributes (section headers) carry no data.
SKIPPED_DATA_TYPES: Final = frozenset({13, -2})
# Link and pick-list data types. The filter reads only their linked ids.
LINK_DATA_TYPES: Final = frozenset({4, 121, 122, 123})
# E-mail (data type 110) and phone fields hold personal data, so the module
# does not read them.
SKIPPED_DATA_TYPES_PERSONAL: Final[frozenset[int]] = frozenset({110})
SKIPPED_NAME_FRAGMENTS: Final[tuple[str, ...]] = ("phone",)
# History fields are audit trails that name the person behind each step, so the
# module does not read them. "History - Type" holds no names and stays.
SKIPPED_FIELD_NAMES: Final = frozenset({"History", "Hystory"})
# The "Planning - Users And Load" grid (table type 20) holds person names and their
# workload, so the module does not read the fields that use it.
SKIPPED_TABLE_TYPE_IDS: Final = frozenset({20})
# Companies contact details can name an outside person or hold their e-mail
# and phone: (object type, field name) pairs that the module does not read.
SKIPPED_TYPE_FIELDS: Final = frozenset(
    {(31, "Comment"), (31, "Website"), (31, "Address"), (31, "Contacts")}
)

# A moved tag stops the run, because records of the owner type
# would otherwise skip the filter.
CONFIDENTIALITY_TAGS: Final = {
    "attDqtpConfidentiality": 5227,
    "TRConfidentiality": 20,
    "LRTRConfidentiality": 21,
    "TestsConfidentiality": 70,
}
# The values are found by name at run time. These known ids must be among them.
CONFIDENTIAL_LABEL: Final = "Confidential"
CONFIDENTIALITY_ENUM_SUFFIX: Final = "Confidentiality"
CONFIDENTIAL_VALUE_IDS: Final = frozenset({3859, 120412})
# (child object type, link attribute tag, parent object type). A child is
# excluded when its parent is excluded.
PARENT_LINKS: Final = (
    (20, "attTstrDQTPProject", 5227),
    (5236, "attPrtrDQTPProject", 5227),
    (5242, "attKpiDQTPProject", 5227),
    (21, "LRTestRequest", 20),
    (70, "TestsTestRequest", 20),
    (70, "TestsLabRequest", 21),
    (29, "ProductsTestRequest", 20),
    (5244, "attIndsLabRequest", 21),
    (5254, "attRPNDQTPProjects", 5227),
    (5238, "attLgevProtocolRequest", 5236),
)
# (parent type, tag on the parent, child type) for untagged child links.
# The filter excludes every child that an excluded parent lists.
CHILD_LIST_LINKS: Final = ((5236, "attPrtrGRRRequests", 5257),)
# (child type, attribute id, parent type) for parent links without a tag.
# A GRR Request's field for its Protocol Request has no tag, so its id names it.
UNTAGGED_PARENT_LINKS: Final = ((5257, 33610, 5236),)

# Data sets. Each one lands in its own table with one VARIANT record per row.
OBJECT_TYPES: Final = "object_types"
ATTRIBUTES: Final = "attributes"
TABLE_TYPES: Final = "table_types"
UNITS: Final = "units"
LINK_TYPES: Final = "link_types"
ENUM_VALUES: Final = "enum_values"
OBJECTS: Final = "objects"
ATTRIBUTE_VALUES: Final = "attribute_values"
DATA_SETS: Final = (
    OBJECT_TYPES,
    ATTRIBUTES,
    TABLE_TYPES,
    UNITS,
    LINK_TYPES,
    ENUM_VALUES,
    OBJECTS,
    ATTRIBUTE_VALUES,
)
RECORD_COLUMN: Final = "record"
RECORDS_PER_FILE: Final = 50000
MANIFEST_FILE: Final = "manifest.json"

# Local and S3 locations
LOCAL_DIR_PREFIX: Final = "teexma_"
S3_PREFIX: Final = "teexma"
S3_DELETE_BATCH_SIZE: Final = 1000
# Other runs' files newer than this stay, as an overlapping run may still use them.
S3_KEEP_RECENT_HOURS: Final = 6


def table_name(data_set: str) -> str:
    """The fully qualified Snowflake table name of a data set."""
    return f"{SCHEMA_NAME}.{data_set.upper()}"


def stage_name(data_set: str) -> str:
    """The fully qualified Snowflake stage name of a data set."""
    return f"{SCHEMA_NAME}.{data_set.upper()}_STAGE"
