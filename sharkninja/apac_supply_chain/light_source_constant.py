"""Shared LightSource constants for APAC supply chain integrations."""

from pathlib import Path

from dagster import Array, Field, IntSource, String
from sharkninja.apac_supply_chain._lightsource_cbom_queries import (
    CBOM_ACTIVE_MATERIALS_QUERY as _CBOM_ACTIVE_MATERIALS_QUERY,
)
from sharkninja.apac_supply_chain._lightsource_cbom_queries import (
    CBOM_WEIGHTED_TREE_QUERY as _CBOM_WEIGHTED_TREE_QUERY,
)
from sharkninja.apac_supply_chain.constants import (
    APAC_SNOWFLAKE_DATABASE,
    APAC_SNOWFLAKE_SCHEMA,
)

COMMON_DEFAULT_BATCH_SIZE = 100
COMMON_COMMIT_MAX_ATTEMPTS = 6
COMMON_COMMIT_RETRY_SECONDS = 2.0
COMMON_SUCCESS_COMMIT_STATES = {"DONE", "COMMITTED"}
COMMON_UNCATEGORIZED_ITEM_CATEGORY = "UNCATEGORIZED"

COMMON_LIGHTSOURCE_ORIGIN = "https://lightsource.ai"
COMMON_LIGHTSOURCE_CONTENT_TYPE = "application/json"
COMMON_LIGHTSOURCE_AUTH_HEADER = "Authorization"
COMMON_LIGHTSOURCE_GRAPHQL_PATH = "/graphql"
COMMON_LIGHTSOURCE_GRAPHQL_API_PREFIX = "api."
COMMON_LIGHTSOURCE_GRAPHQL_DOMAIN_ENV = "LS_GRAPHQL_DOMAIN"
COMMON_LIGHTSOURCE_API_KEY_ENV = "LS_API_KEY"
COMMON_LIGHTSOURCE_API_KEY_HEADER_ENV = "LS_API_KEY_HEADER"
COMMON_HEADERS = {"Content-Type": COMMON_LIGHTSOURCE_CONTENT_TYPE}
COMMON_AUTH_CONFIG = {
    "domain_env": COMMON_LIGHTSOURCE_GRAPHQL_DOMAIN_ENV,
    "api_key_env": COMMON_LIGHTSOURCE_API_KEY_ENV,
    "api_key_header_env": COMMON_LIGHTSOURCE_API_KEY_HEADER_ENV,
}
COMMON_TIMEOUT_SECONDS = 30
COMMON_MAX_RETRIES = 3
COMMON_BACKOFF_SECONDS = 1.0

APAC_DIR = Path(__file__).resolve().parent
SQL_DIR = APAC_DIR / "sql"
ITEM_SQL_PATH = SQL_DIR / "item.sql"  # Shared item sync source query.
SUPPLIER_SQL_PATH = SQL_DIR / "supplier.sql"
CBOM_ITEM_SQL_PATH = SQL_DIR / "cbom_item_lookup.sql"

COMMON_FALLBACK_CUSTOM_PROPERTY_COLUMNS = [
    "Description",
    "German Description",
    "Long Description",
    "Item Status",
    "Inactive Date",
    "Last Life Cycle Phase",
    "Lifecycle Phase",
    "Life Cycle Phase Update Date",
    "Organization",
    "Procurement BU",
    "Default Buyer",
    "Use Approved Supplier",
    "MASTER ITEM (PRODUCT FAMILY)",
    "User Item Type",
    "Item Class",
    "BRAND",
    "ITEM CATEGORY",
    "ITEM SUB CATEGORY",
    "ITEM SUB-SUB CATEGORY",
    "Category Name",
    "Sales Account",
    "Unit Length",
    "Unit Width",
    "Unit Height",
    "Unit Volume",
    "Unit Weight",
    "UN Number",
    "Color name",
    "Internally Transferable",
    "Transfer Orders Enabled",
    "Returnable",
    "Order Management Transaction Enabled",
    "Shippable",
    "Planning Method",
    "Back to Back",
    "MOQ",
    "Retail Box Weight",
    "# of Units / Master",
    "Club SKU",
    "Collateral Weight",
    "Master Box Cbd Weight",
    "Retail Box Cbd Weight",
    "Unit + Accessories Weight",
    "Inner Cardboard Weight",
    "UN Hazmat Class",
    "Subject to Offensive Weapons Act (i.e. Knives)",
    "Sharps (e.g. contains blades)",
    "PLM #",
    "Upsell",
]

ITEM_SYNC_START_MUTATION = """
mutation StartItemSync($input: BeginItemSyncTransactionInput!) {
  itemSyncBeginTransaction(input: $input) {
    itemSyncTransaction {
      id
    }
  }
}
"""

ITEM_SYNC_UPLOAD_MUTATION = """
mutation ItemSyncUploadBatch($input: UploadItemSyncBatchInput!) {
  itemSyncUploadBatch(input: $input) {
    itemSyncTransaction {
      id
      partCount
    }
  }
}
"""

ITEM_SYNC_COMMIT_MUTATION = """
mutation ItemSyncCommit($input: CommitItemSyncTransactionInput!) {
  itemSyncCommitTransaction(input: $input) {
    transactionId
    result {
      __typename
      ... on FinishedItemSyncTransaction {
        commit {
          state
        }
      }
      ... on InProgressItemSyncTransaction {
        transactionId
      }
      ... on ItemSyncValidationReport {
        details {
          __typename
          ... on ItemSyncMissingFileAttachmentDetails {
            missingFileExternalId: externalId
          }
          ... on ItemSyncInvalidCustomPropertyDetails {
            expectedDataType
            invalidPropertyExternalId: externalId
            name
            value
          }
          ... on ItemSyncConflictingCustomPropertyTypeDetails {
            existingType
            name
            newType
            targetName
          }
          ... on ItemSyncProgramNotFoundDetails {
            programs
          }
          ... on SourcingProjectItemsReachedLimitDetails {
            itemCount
            maxItemsAllowed
          }
          ... on SourcingProjectLinkedBomsReachedLimitDetails {
            bomCount
            maxBomsAllowed
          }
        }
      }
    }
  }
}
"""

ITEM_SYNC_TRANSACTION_STATUS_QUERY = """
query ItemSyncTransactionStatus($id: ID!) {
  itemSyncTransaction(id: $id) {
    latestCommit {
      state
    }
  }
}
"""

ITEM_PART_SEARCH_BY_EXTERNAL_ID_QUERY = """
query FetchPartByExternalId($query: String!) {
    partSearch(
        first: 10,
        query: $query,
        searchOptions: { exactMatch: true }
    ) {
        edges {
            node {
                id
                externalId
                category {
                    name
                }
                programs(first: 250) {
                    edges {
                        node {
                            name
                        }
                    }
                }
                latestRevision {
                    id
                    generation
                    name
                    num
                    notes
                    quantityType
                    quantityPreferredUnit
                    customProperties(first: 250) {
                        edges {
                            node {
                                propertyMetadata {
                                    id
                                    name
                                    valueType
                                }
                                stringValue
                                numberValue
                            }
                        }
                    }
                    activeSubcomponents(first: 250) {
                        edges {
                            node {
                                quantity
                                childPartRevision {
                                    part {
                                        externalId
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
"""

ITEM_GRAPHQL_QUERY = ITEM_PART_SEARCH_BY_EXTERNAL_ID_QUERY

ITEM_UPDATE_PARTS_MUTATION = """
mutation UpdateParts($input: BatchUpdatePartsInput!) {
  updateParts(input: $input) {
    parts {
      externalId
    }
  }
}
"""

SUPPLIER_EXTERNAL_ID_COLUMNS = tuple(
    "supplier_id supplier_number supplier_key company_code supplier_code".split()
)
SUPPLIER_DISPLAY_NAME_COLUMNS = tuple(
    "supplier_name company_full_name company_name company_name_english "
    "supplier_name_english factory english_name company_local_name".split()
)
SUPPLIER_WEBSITE_COLUMNS = ("website", "website_url", "group_website_url")
SUPPLIER_INDUSTRY_COLUMNS = ("category_description", "category")
SUPPLIER_STATUS_COLUMNS = (
    "status_description",
    "business_status",
    "stage_status",
    "audit_status",
)
SUPPLIER_FOUNDED_YEAR_COLUMNS = ("established_on", "group_established_on")
SUPPLIER_SIZE_COLUMNS = ("company_size", "factory_area_sq_m")
SUPPLIER_SPECIALTIES_COLUMNS = tuple(
    "major_product_description major_product product_name key_parts".split()
)
SUPPLIER_CONTACT_NAME_COLUMNS = tuple(
    "contact_name business_representative_name business_manager_name "
    "finance_manager_name legal_representative_name".split()
)
SUPPLIER_CONTACT_EMAIL_COLUMNS = (
    "contact_email",
    "business_representative_mail",
    "business_manager_email",
    "finance_manager_email",
    "legal_representative_email",
)
SUPPLIER_CONTACT_PHONE_COLUMNS = (
    "contact_mobile_phone",
    "contact_telephone",
    "business_representative_phone",
    "business_manager_phone",
    "finance_manager_phone",
    "legal_representative_phone",
)
SUPPLIER_CONTACT_TITLE_COLUMNS = (
    "contact_position",
    "business_manager_position",
    "finance_manager_position",
    "legal_representative_position",
)
SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_COLUMNS = {
    "_inserted_at",
    "supplier_id",
    "supplier_name",
    "company_full_name",
    "company_name",
    "company_code",
    "supplier_code",
    "contact_name",
    "contact_email",
    "contact_mobile_phone",
    "contact_telephone",
    "contact_position",
    "business_representative_name",
    "business_representative_phone",
    "business_representative_mail",
}
SUPPLIER_EXCLUDED_CUSTOM_PROPERTY_KEYWORDS = (
    "bank",
    "account",
    "finance",
    "financial",
    "payment",
    "capital",
    "turnover",
    "revenue",
    "sales_usd",
    "tax",
    "identity_number",
    "id_number",
    "contact_id_number",
    "legal_rep_identity_number",
)
SUPPLIER_MULTI_VALUE_DELIMITER = " | "

SUPPLIER_BY_EXTERNAL_ID_QUERY = """
query FetchSupplierByExternalId($externalId: String!) {
  clientUserInfo {
    team {
      rolodexCompanyByExternalId(companyExternalId: $externalId) {
        id
        externalId
        displayName
        properties(first: 250, excludeWellKnown: true) {
          edges {
            node {
              id
              label
              value
            }
          }
        }
        knownProperties(variants: [WEBSITE, INDUSTRY, STATUS, FOUNDED_YEAR, SIZE, SPECIALTIES]) {
          id
          knownPropertyVariant
          label
          value
        }
        searchContacts(first: 250) {
          edges {
            node {
              id
              displayName
              email
              phone
              title
            }
          }
        }
      }
    }
  }
}
"""

SUPPLIER_GRAPHQL_QUERY = SUPPLIER_BY_EXTERNAL_ID_QUERY

SUPPLIER_UPDATE_MUTATION = """
mutation UpdateSupplier($input: RolodexCompanyUpdateInput!) {
  rolodexCompanyUpdate(input: $input) {
    company {
      id
      externalId
      displayName
    }
  }
}
"""

SUPPLIER_CREATE_MUTATION = """
mutation CreateSupplier($input: RolodexCreateCompanyInput!) {
  rolodexCreateCompany(input: $input) {
    newCompany {
      node {
        id
        externalId
        displayName
      }
    }
  }
}
"""

SUPPLIER_SET_PROPERTY_MUTATION = """
mutation SetSupplierProperty($input: SetRolodexCompanyPropertyInput!) {
  rolodexCompanySetProperty(input: $input) {
    propertyEdge {
      node {
        id
        label
        value
      }
    }
  }
}
"""

SUPPLIER_CREATE_CONTACT_MUTATION = """
mutation CreateSupplierContact($input: RolodexCreateAdhocContactInput!) {
  createRolodexAdhocContact(input: $input) {
    createdContactEdge {
      node {
        id
        displayName
        email
      }
    }
  }
}
"""

SUPPLIER_UPDATE_CONTACT_MUTATION = """
mutation UpdateSupplierContact($input: RolodexUpdateContactInput!) {
  rolodexUpdateContact(input: $input) {
    contact {
      id
      displayName
      email
    }
  }
}
"""

CBOM_BATCH_SIZE = COMMON_DEFAULT_BATCH_SIZE
CBOM_FETCH_WORKERS = 1
CBOM_PART_SEARCH_PAGE_SIZE = 200
CBOM_MAX_PARENT_PARTS_PER_RUN = 100
CBOM_REVISION_PAGE_SIZE = 200
CBOM_CUSTOM_PROPERTY_PAGE_SIZE = 200
CBOM_SUBCOMPONENT_PAGE_SIZE = 500
CBOM_HIERARCHY_PAGE_SIZE = 2000
# An empty collection discovers every eligible CBOM parent part. Individual
# Dagster runs can supply search_queries to limit a backfill to named roots.
CBOM_SEARCH_QUERIES: tuple[str, ...] = ()
# Align with Lightsource incremental guidance: paginate newest first and stop
# once the search reaches records older than the last successful watermark.
CBOM_PART_SEARCH_ORDER_BY = {
    "sort": "UPDATED_DATE",
    "direction": "DESC",
}
CBOM_SHOW_ARCHIVED = False
CBOM_WITH_SUBCOMPONENTS_ONLY = True

CBOM_SYNC_JOB_CONFIG = {
    "batch_size": CBOM_BATCH_SIZE,
    "fetch_workers": CBOM_FETCH_WORKERS,
    "max_parent_parts_per_run": CBOM_MAX_PARENT_PARTS_PER_RUN,
    "part_search_page_size": CBOM_PART_SEARCH_PAGE_SIZE,
    "full_refresh": False,
    "dry_run": False,
}

CBOM_PIPELINE_CONFIG = {
    "batch_size": Field(int, is_required=False, default_value=CBOM_BATCH_SIZE),
    "fetch_workers": Field(
        IntSource,
        is_required=False,
        default_value=CBOM_FETCH_WORKERS,
    ),
    "dry_run": Field(bool, is_required=False, default_value=False),
    "full_refresh": Field(bool, is_required=False, default_value=False),
    "since_ts": Field(str, is_required=False, default_value=""),
    "incremental_lookback_minutes": Field(
        int,
        is_required=False,
        default_value=0,
    ),
    "search_queries": Field(
        Array(String),
        is_required=False,
        default_value=list(CBOM_SEARCH_QUERIES),
    ),
    "part_search_page_size": Field(
        int, is_required=False, default_value=CBOM_PART_SEARCH_PAGE_SIZE
    ),
    "max_parent_parts_per_run": Field(
        int,
        is_required=False,
        default_value=CBOM_MAX_PARENT_PARTS_PER_RUN,
    ),
    "revision_page_size": Field(
        int, is_required=False, default_value=CBOM_REVISION_PAGE_SIZE
    ),
    "custom_property_page_size": Field(
        int,
        is_required=False,
        default_value=CBOM_CUSTOM_PROPERTY_PAGE_SIZE,
    ),
    "subcomponent_page_size": Field(
        int, is_required=False, default_value=CBOM_SUBCOMPONENT_PAGE_SIZE
    ),
    "hierarchy_page_size": Field(
        int, is_required=False, default_value=CBOM_HIERARCHY_PAGE_SIZE
    ),
    "show_archived": Field(
        bool, is_required=False, default_value=CBOM_SHOW_ARCHIVED
    ),
    "with_subcomponents_only": Field(
        bool,
        is_required=False,
        default_value=CBOM_WITH_SUBCOMPONENTS_ONLY,
    ),
}

CBOM_PARENT_COUNT_QUERY = """
query CbomParentCount(
  $query: String!
  $exactMatch: Boolean!
  $showArchived: Boolean!
  $withSubcomponentsOnly: Boolean!
) {
  partSearch(
    query: $query
    first: 1
    searchOptions: {
      exactMatch: $exactMatch
      filterOpts: {
        showArchived: $showArchived
        withSubcomponentsOnly: $withSubcomponentsOnly
      }
    }
  ) {
    totalCount
  }
}
"""

CBOM_TABLE_PREFIX = (
    f"{APAC_SNOWFLAKE_DATABASE}.{APAC_SNOWFLAKE_SCHEMA}.LS_CBOM"
)
CBOM_PARENT_PROCESS_STATE_TABLE = f"{CBOM_TABLE_PREFIX}_PARENT_PROCESS_STATE"
CBOM_RAW_TABLE = f"{CBOM_TABLE_PREFIX}_PART_RAW"
CBOM_PART_TABLE = f"{CBOM_TABLE_PREFIX}_PART"
CBOM_REVISION_TABLE = f"{CBOM_TABLE_PREFIX}_PART_REVISION"
CBOM_REVISION_DIFF_TABLE = f"{CBOM_TABLE_PREFIX}_PART_REVISION_DIFF"
CBOM_PROPERTY_TABLE = f"{CBOM_TABLE_PREFIX}_PART_CUSTOM_PROPERTY"
CBOM_EDGE_TABLE = f"{CBOM_TABLE_PREFIX}_BOM_EDGE"
CBOM_HIERARCHY_TABLE = f"{CBOM_TABLE_PREFIX}_BOM_HIERARCHY"

CBOM_RAW_COLUMNS = (
    "part_id",
    "external_id",
    "archived_flag",
    "extract_ts_utc",
    "run_id",
    "payload_json",
)
CBOM_PART_COLUMNS = (
    "part_id",
    "external_id",
    "sku",
    "master_item",
    "item_description",
    "archived_flag",
    "latest_revision_id",
    "latest_revision_num",
    "latest_revision_name",
    "latest_revision_last_updated_ts",
    "extract_ts_utc",
    "run_id",
)
CBOM_REVISION_COLUMNS = (
    "part_revision_id",
    "part_id",
    "external_id",
    "generation",
    "ord",
    "num",
    "name",
    "alias",
    "notes",
    "quantity_preferred_unit",
    "quantity_type",
    "created_ts",
    "last_updated_ts",
    "extract_ts_utc",
    "run_id",
)
CBOM_REVISION_DIFF_COLUMNS = (
    "part_id",
    "external_id",
    "base_revision_id",
    "base_revision_generation",
    "base_revision_num",
    "base_revision_name",
    "compare_revision_id",
    "compare_revision_generation",
    "compare_revision_num",
    "compare_revision_name",
    "field_name",
    "base_value",
    "compare_value",
    "extract_ts_utc",
    "run_id",
)
CBOM_PROPERTY_COLUMNS = (
    "part_revision_id",
    "part_id",
    "external_id",
    "property_id",
    "property_metadata_id",
    "property_name",
    "value_type",
    "visibility",
    "string_value",
    "number_value",
    "user_id_value",
    "user_email_value",
    "extract_ts_utc",
    "run_id",
)
CBOM_EDGE_COLUMNS = (
    "parent_part_revision_id",
    "parent_part_id",
    "parent_external_id",
    "subcomponent_id",
    "child_part_revision_id",
    "child_part_id",
    "child_external_id",
    "line_ord",
    "quantity",
    "extract_ts_utc",
    "run_id",
)
CBOM_HIERARCHY_COLUMNS = (
    "root_part_revision_id",
    "root_part_id",
    "root_external_id",
    "hierarchy_index",
    "hierarchy_level",
    "subcomponent_id",
    "parent_part_revision_id",
    "parent_part_id",
    "parent_external_id",
    "child_part_revision_id",
    "child_part_id",
    "child_external_id",
    "quantity",
    "extract_ts_utc",
    "run_id",
)

CBOM_PART_SEARCH_QUERY = """
query CbomPartSearch(
  $query: String!
  $first: Int!
  $after: String
  $orderBy: PartOrdering!
  $exactMatch: Boolean!
  $showArchived: Boolean!
  $withSubcomponentsOnly: Boolean!
) {
  partSearch(
    query: $query
    first: $first
    after: $after
    orderBy: $orderBy
    searchOptions: {
      exactMatch: $exactMatch
      filterOpts: {
        showArchived: $showArchived
        withSubcomponentsOnly: $withSubcomponentsOnly
      }
    }
  ) {
    totalCount
    pageInfo {
      hasNextPage
      endCursor
    }
    edges {
      node {
        id
        externalId
        archived
        latestRevision {
          id
          lastUpdated
          num
          name
          activeSubcomponentsCount
        }
      }
    }
  }
}
"""

CBOM_PART_REVISIONS_QUERY = """
query CbomPartRevisions($id: ID!, $before: String, $last: Int!) {
  part(id: $id) {
    id
    externalId
    archived
    latestRevision {
      id
      lastUpdated
      num
      name
    }
    revisions(before: $before, last: $last) {
      pageInfo {
        hasPreviousPage
        startCursor
      }
      edges {
        node {
          id
          generation
          ord
          created
          lastUpdated
          num
          name
          alias
          notes
          quantityPreferredUnit
          quantityType
        }
      }
    }
  }
}
"""

CBOM_REVISION_BASE_QUERY = """
query CbomRevisionBase($id: ID!) {
  partRevision(id: $id) {
    id
    generation
    ord
    created
    lastUpdated
    num
    name
    alias
    notes
    quantityPreferredUnit
    quantityType
    part {
      id
      externalId
      archived
    }
  }
}
"""

CBOM_REVISION_CUSTOM_PROPERTIES_QUERY = """
query CbomRevisionCustomProperties($id: ID!, $after: String, $first: Int!) {
  partRevision(id: $id) {
    customProperties(after: $after, first: $first) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          id
          visibility
          numberValue
          stringValue
          metadata {
            id
            name
            valueType
          }
          propertyMetadata {
            id
            name
            valueType
          }
          userValue {
            id
            emailAddress
          }
        }
      }
    }
  }
}
"""

CBOM_REVISION_SUBCOMPONENTS_QUERY = """
query CbomRevisionSubcomponents($id: ID!, $after: String, $first: Int!) {
  partRevision(id: $id) {
    activeSubcomponents(after: $after, first: $first) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          id
          ord
          quantity
          parentPartRevision {
            id
            part {
              id
              externalId
            }
          }
          childPartRevision {
            id
            generation
            num
            name
            part {
              id
              externalId
            }
          }
        }
      }
    }
  }
}
"""

CBOM_REVISION_HIERARCHY_QUERY = """
query CbomRevisionHierarchy($id: ID!, $after: String, $first: Int!) {
  partRevision(id: $id) {
    hierarchicalSubcomponentEntries(after: $after, first: $first) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          hierarchyIndex
          level
          subcomponent {
            id
            ord
            quantity
            parentPartRevision {
              id
              part {
                id
                externalId
              }
            }
            childPartRevision {
              id
              generation
              num
              name
              part {
                id
                externalId
              }
            }
          }
        }
      }
    }
  }
}
"""

CBOM_ACTIVE_MATERIALS_QUERY = _CBOM_ACTIVE_MATERIALS_QUERY
CBOM_WEIGHTED_TREE_QUERY = _CBOM_WEIGHTED_TREE_QUERY

# Compatibility aliases for the pre-refactor module names.
COMMON_API_URL_ENV = COMMON_LIGHTSOURCE_GRAPHQL_DOMAIN_ENV
DEFAULT_BATCH_SIZE = COMMON_DEFAULT_BATCH_SIZE
COMMIT_MAX_ATTEMPTS = COMMON_COMMIT_MAX_ATTEMPTS
COMMIT_RETRY_SECONDS = COMMON_COMMIT_RETRY_SECONDS
SUCCESS_COMMIT_STATES = COMMON_SUCCESS_COMMIT_STATES
UNCATEGORIZED_ITEM_CATEGORY = COMMON_UNCATEGORIZED_ITEM_CATEGORY
FALLBACK_CUSTOM_PROPERTY_COLUMNS = COMMON_FALLBACK_CUSTOM_PROPERTY_COLUMNS
PART_SEARCH_BY_EXTERNAL_ID_QUERY = ITEM_PART_SEARCH_BY_EXTERNAL_ID_QUERY
UPDATE_PARTS_MUTATION = ITEM_UPDATE_PARTS_MUTATION

ITEM_BATCH_SIZE = COMMON_DEFAULT_BATCH_SIZE
ITEM_MAX_RETRIES = COMMON_MAX_RETRIES
ITEM_BACKOFF_SECONDS = COMMON_BACKOFF_SECONDS
ITEM_HEADERS = COMMON_HEADERS

SUPPLIER_BATCH_SIZE = COMMON_DEFAULT_BATCH_SIZE
SUPPLIER_MAX_RETRIES = COMMON_MAX_RETRIES
SUPPLIER_BACKOFF_SECONDS = COMMON_BACKOFF_SECONDS
SUPPLIER_HEADERS = COMMON_HEADERS
