"""
Mock constants for Oracle ATP extraction pipeline.
Used in tests and mock executions.
"""

ORACLE_SCHEMA = "MOCK_SCHEMA"

ORACLE_TABLE_NAMES = [
    "MOCK_TABLE_A",
    "MOCK_TABLE_B",
    "MOCK_TABLE_C",
]

ORACLE_ATP = "mock_oracle_atp"

DATA_SET_DEF = {"name": "mock_oracle_atp_dataset"}

PARTITIONS_DEF = {"type": "daily", "start_date": "2025-01-01"}
