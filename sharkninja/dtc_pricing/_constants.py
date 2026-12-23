"""In this module are constants shared within this package."""

import pathlib
from typing import Final

from sharkninja.common import division

DTC_PRICING: Final = division.DomainName("dtc_pricing")
TMP_DIR: Final = pathlib.Path("./tmp_dtc_pricing")
SHARE_POINT_SITE_NAME: Final = "NorthAmericaGlobalDigitalStrategy"
ASSORTMENT_AND_PROMO: Final = "Assortment and Promo"
SKU: Final = "SKU"
SITE_SKU: Final = "SITE_SKU"

S3_BUCKET: Final = "sn-snowflake"
SR_AND_EMPLOYEE_RAW_FILE_NAME: Final = "NA_Pricebooks.csv"
SR_AND_EMPLOYEE_S3_KEY: Final = f"Pricebooks/{SR_AND_EMPLOYEE_RAW_FILE_NAME}"
