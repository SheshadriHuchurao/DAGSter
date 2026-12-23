"""Unit tests for sharkninja.scintilla._schema."""

import pytest

from sharkninja.scintilla import _schema


@pytest.mark.parametrize(
    ("delta_type", "snowflake_type"),
    [
        ("string", "VARCHAR"),
        ("integer", "NUMBER(38,0)"),
        ("long", "NUMBER(38,0)"),
        ("decimal(18,2)", "NUMBER(18,2)"),
        ("decimal(38, 6)", "NUMBER(38,6)"),
        ("date", "DATE"),
        ("timestamp", "TIMESTAMP_NTZ"),
        ("timestamp_ntz", "TIMESTAMP_NTZ"),
        ("boolean", "BOOLEAN"),
        ("double", "FLOAT"),
        ("complex", "VARIANT"),
        ("something_new", "VARIANT"),
    ],
)
def test_type_mapping(delta_type: str, snowflake_type: str) -> None:
    """Every Delta type maps to a Snowflake type that holds its values."""
    assert _schema.Column("c", delta_type).snowflake_type == snowflake_type


def test_names_definition_and_select() -> None:
    """Names use quoted upper case. The select reads the Parquet name."""
    column = _schema.Column("bus_dt", "date")
    assert column.snowflake_name == '"BUS_DT"'
    assert column.definition == '"BUS_DT" DATE'
    assert column.select == '$1:"bus_dt"::DATE AS "BUS_DT"'


def test_keyword_names_stay_names() -> None:
    """Quoting keeps a column named like a keyword usable."""
    assert _schema.Column("order", "string").definition == '"ORDER" VARCHAR'


def test_clashing_names_are_refused() -> None:
    """Pipeline column names cannot also come from Walmart."""
    with pytest.raises(ValueError, match="_loaded_at, raw_data"):
        _schema.check_names(
            "t",
            (
                _schema.Column("raw_data", "string"),
                _schema.Column("_loaded_at", "string"),
                _schema.Column("fine", "string"),
            ),
        )


def test_missing_and_vanished_columns() -> None:
    """Pipeline columns never count as vanished Walmart columns."""
    columns = (_schema.Column("a", "string"), _schema.Column("b", "string"))
    existing = {"A", "OLD", "RAW_DATA", "_TABLE_VERSION"}
    assert _schema.missing_from(columns, existing) == (columns[1],)
    assert _schema.vanished_from(columns, existing) == ["old"]


@pytest.mark.parametrize(
    ("delta_type", "existing", "change"),
    [
        ("decimal(18,2)", ("NUMBER", 18, 2), "same"),
        ("decimal(10,2)", ("NUMBER", 18, 2), "same"),
        ("decimal(20,2)", ("NUMBER", 18, 2), "widen"),
        ("long", ("NUMBER", 19, 0), "widen"),
        ("decimal(12,2)", ("NUMBER", 18, 4), "same"),
        ("decimal(18,4)", ("NUMBER", 18, 2), "conflict"),
        ("double", ("NUMBER", 38, 0), "conflict"),
        ("long", ("FLOAT", None, None), "conflict"),
        ("timestamp", ("DATE", None, None), "conflict"),
        ("string", ("TEXT", None, 16777216), "same"),
        ("date", ("DATE", None, None), "same"),
        ("long", ("VARIANT", None, None), "same"),
    ],
)
def test_type_change(
    delta_type: str, existing: _schema.ColumnType, change: str
) -> None:
    """More digits widen. A change that can alter a value is a conflict."""
    assert _schema.type_change(_schema.Column("c", delta_type), existing) == (
        change
    )
    assert _schema.describe(("NUMBER", 18, 2)) == "NUMBER(18,2)"
