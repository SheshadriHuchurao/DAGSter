"""Constants for the Quilt.AI S3 ingestion pipeline."""

from typing import Final

from sharkninja.common import division

DOMAIN: Final = division.DomainName("quilt")
GROUP_NAME: Final = str(DOMAIN)

# Terraform (sharkninjadata/terraform, quilt-stack) owns this bucket and
# Quilt's upload role.
BUCKET: Final = "sn-prod-quilt-data"
# No trailing slash: create_or_replace_stage appends one.
S3_PREFIX: Final = "quilt"
DELIVERY_FILE_SUFFIX: Final = ".json"

SCHEMA_NAME: Final = "QUILT"
RUNS_TABLE: Final = f"{SCHEMA_NAME}.RUNS"
ANSWERS_TABLE: Final = f"{SCHEMA_NAME}.ANSWERS"
COMPONENTS_TABLE: Final = f"{SCHEMA_NAME}.COMPONENTS"
PRODUCT_RESPONSE_POOLS_TABLE: Final = f"{SCHEMA_NAME}.PRODUCT_RESPONSE_POOLS"
DELIVERY_STAGE: Final = f"{SCHEMA_NAME}.DELIVERY_STAGE"
