"""Shared constants for the pii_redaction domain."""

# Dagster asset group for both the ad-hoc and recurring redaction assets.
# Single source of truth so the two assets can never render under diverging
# group names in the UI.
GROUP_NAME = "pii_redaction"

# Max batches run concurrently — single-sourced between the batch-planning
# fan-out (batch_engine.num_batches_for) and the jobs' multiprocess executor
# (definitions.py).
MAX_WORKERS = 6

# Minimum gap between load-sensor ticks, in seconds. Dagster hands the
# evaluation function only the LATEST new materialisation per tick, so this is
# what bounds fan-out: at the ~30s daemon default a partition backfill becomes
# one full multiprocess Presidio run per tick, serialized behind the
# per-partition concurrency tag for hours.
LOAD_SENSOR_INTERVAL_SECONDS = 300

# Retries for a failed redaction run, applied by both triggers. Neither
# re-attempts one on its own: a schedule waits for its next tick and a load
# sensor for the next materialisation, a day away for a daily source. Two
# covers the transient Snowflake failures this is aimed at — statement timeouts
# and MERGE contention — without burning a warehouse on a run failing for a
# real reason, which stays visible as a failure once they are exhausted.
RUN_RETRIES = 2
