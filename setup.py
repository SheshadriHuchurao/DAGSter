"""This module sets up the package `sharkninja`."""

from typing import Final

from setuptools import find_packages, setup

_DAGSTER_CORE_VERSION: Final = "1.11.16"
_DAGSTER_LIBRARY_VERSION: Final = "0.27.16"

setup(
    name="sharkninja",
    packages=find_packages(exclude=["tests"]),
    install_requires=[
        "Office365-REST-Python-Client==2.6.2",
        "amzn-sp-api==1.0.3",
        "smart-open==7.0.5",
        "aiohttp==3.11.13",
        "chardet==5.2.0",
        f"dagster=={_DAGSTER_CORE_VERSION}",
        f"dagster-aws=={_DAGSTER_LIBRARY_VERSION}",
        f"dagster-dlt=={_DAGSTER_LIBRARY_VERSION}",
        f"dagster-cloud=={_DAGSTER_CORE_VERSION}",
        f"dagster-snowflake=={_DAGSTER_LIBRARY_VERSION}",
        f"dagster-sling=={_DAGSTER_LIBRARY_VERSION}",
        "dlt[filesystem,snowflake,sftp]~=1.17.1",
        "openpyxl==3.1.5",
        "xlrd==2.0.2",  # SEKO bills the US on BIFF8 .xls
        "pyxlsb==1.0.10",
        "pyyaml==6.0.3",
        "paramiko==3.5.1",
        "pandas~=2.2.2",
        "pyarrow==18.1.0",  # Walmart rewrites shared Parquet files
        "snowflake-connector-python[pandas]~=3.15.0",  # had to bump for certificate error fix
        "requests~=2.32.3",
        "boto3==1.35.92",
        "sqlparse==0.5.3",
        "oracledb==3.3.0",
        "pendulum==3.1.0",
        "selenium==4.38.0",
        "webdriver-manager==4.0.2",
        "selenium-browser==0.0.15",
        "selenium-chrome==0.0.29",
        "selenium-chromedriver==1.3",
        "presidio-analyzer==2.2.355",
        "presidio-anonymizer==2.2.355",
        (
            "en-core-web-sm @ https://github.com/explosion/spacy-models"
            "/releases/download/en_core_web_sm-3.8.0"
            "/en_core_web_sm-3.8.0-py3-none-any.whl"
        ),
        "pytest-mock==3.10.0",
    ],
    extras_require={
        "dev": [
            "black==25.1.0",
            "coverage==7.6.12",
            "isort==6.1.0",
            f"dagster-webserver=={_DAGSTER_CORE_VERSION}",
            f"dagster-dg-cli=={_DAGSTER_CORE_VERSION}",
            "invoke==2.2.0",
            "mypy==1.15.0",
            "pylint==3.3.4",
            "pytest==8.3.4",
            "pytest-cov==5.0.0",
            "pytest-xdist==3.6.1",
            "sqlfluff==3.3.1",
            "sqlglot==30.12.0",
            "types-paramiko==3.5.0.20240928",
            "types-requests>=2",
            "types-setuptools==75.8.0.20250225",
            "xmlschema==4.2.0",
        ]
    },
)
