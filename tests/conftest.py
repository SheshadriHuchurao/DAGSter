"""Pytest fixtures."""

import importlib
import logging
import os
import shutil
import tempfile

import pytest

from dagster._core.definitions import definitions_load_context
from dagster._core.storage.defs_state import base as defs_state_base

os.environ.setdefault(
    "DAGSTER_AWS_BUCKET", "non-prod-dagster-snowflake-staging"
)

os.environ.setdefault(
    "APAC_SNOWFLAKE_SCHEMA",
    "APAC_SUPPLY_CHAIN",
)

# When running under pytest-xdist, give each worker its own dlt data
# directory so that module-level ``dlt.pipeline(...)`` calls (which
# create ``$DLT_DATA_DIR/pipelines/<pipeline_name>/`` with
# ``exists_ok=False``) do not race when two workers import the same
# module concurrently.  ``PYTEST_XDIST_WORKER`` is set by xdist to
# ``gw0``, ``gw1``, etc. on each worker process.
_xdist_worker = os.environ.get("PYTEST_XDIST_WORKER")
if _xdist_worker:
    os.environ.setdefault(
        "DLT_DATA_DIR",
        os.path.join(tempfile.gettempdir(), f"dlt-{_xdist_worker}"),
    )

# Captured pool-reset tracebacks pin a run's open SQLite cursor, failing it
# with "database table is locked".
logging.getLogger("sqlalchemy.pool").setLevel(logging.CRITICAL)

# It is fine for tests to access protected members.
# pylint: disable=protected-access


@pytest.fixture
def remove_gfk_csv_files() -> None:
    """Removes the GfK CSV files."""
    weekly = importlib.import_module("sharkninja.gfk.assets.weekly")
    output_dir = weekly._get_output_dir()
    shutil.rmtree(output_dir, ignore_errors=True)


@pytest.fixture(autouse=True)
def _isolated_dagster_definitions_load_context():
    """Gives every test a fresh dagster definitions-loading context.

    Tests that evaluate a schedule/sensor tick via ``DagsterInstance.local_temp()``
    leave dagster's process-global ``DefinitionsLoadContext`` singleton
    bound via weakref to that (now-disposed) instance, which breaks job
    resolution in later tests sharing the same pytest-xdist worker.
    """
    with defs_state_base.set_defs_state_storage(None):
        definitions_load_context.DefinitionsLoadContext.set(
            definitions_load_context.DefinitionsLoadContext(
                load_type=definitions_load_context.DefinitionsLoadType.INITIALIZATION
            )
        )
        yield
