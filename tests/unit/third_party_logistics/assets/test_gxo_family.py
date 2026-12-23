"""In this module are tests for the module `_gxo_family`.

Three groups of tests here are load bearing rather than routine.

The glob tests: both GXO sites deliver into one `/Received` directory, and
three of the four reports' file names begin `GXO_*_Inventory`, so a glob one
character too loose silently loads another report's rows into this report's
table.

The column-name tests: `snowflake.Client._assemble_copy_into` joins the
target column names into the `COPY INTO` unquoted and matches the CSV's
header by a bare `strip().lower()`, so a declared name that is not what
`normalize_column_name` produces either breaks the SQL or loads the column
as all-NULL - and NULL is the silent half.

The DDL tests: `_constants.GXO_SOURCE_COLUMNS` is duplicated from the eight
`create_table_*.sql` scripts so the asset check can run without a Snowflake
round trip, and these are what stop the two copies drifting apart.
"""

import fnmatch
import pathlib
import re
from collections.abc import Iterator
from typing import Final, cast
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.third_party_logistics import _constants
from sharkninja.third_party_logistics.assets import _gxo_family
from tests.unit.third_party_logistics import _replacing

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MODULE: Final = "sharkninja.third_party_logistics.assets._gxo_family"
# The S3 and Snowflake assets live in the shared family module, so their
# collaborators are patched there rather than on `_gxo_family`.
_SHARED: Final = "sharkninja.third_party_logistics.assets._sftp_family"
_SQL_DIR: Final = pathlib.Path(_constants.__file__).parent / "sql"
_PARTITION_KEY: Final = "2026-09-03"
_CONFIG_INVENTORY: Final = _constants.GXO_CONFIGS[0]
_ARCHIVE_DIR: Final = (
    pathlib.Path("/")
    / _constants.GXO_ARCHIVE_DIRECTORIES[_CONFIG_INVENTORY.identifier]
)

# One real delivered name per report per site. The timestamp is the shape the
# live account actually delivers - a date, `T`, then nine digits and a `Z` -
# not the six digits the deprecated pipeline's `date_pattern` assumed.
_GXO_FILE_NAMES: Final = {
    "gxo_inventory_migrated": (
        "GXO_CCC_Inventory_Availability-en_2026-09-03T080014995Z.csv"
    ),
    "gxo_cyclecount_migrated": (
        "GXO_CCC_Cycle_Count-en_2026-09-03T080014995Z.csv"
    ),
    "gxo_adjustment_migrated": (
        "GXO_CCC_Inventory_Adjustment_Report-en_2026-09-03T080014995Z.csv"
    ),
    "gxo_activity_migrated": (
        "GXO_CCC_Inventory_Activity_Prior_Day-en_2026-09-03T080014995Z.csv"
    ),
}
_MEMGXO_FILE_NAMES: Final = {
    identifier.replace("gxo_", "memgxo_", 1): name.replace(
        "GXO_CCC_", "GXO_HLM_", 1
    )
    for identifier, name in _GXO_FILE_NAMES.items()
}
_ALL_FILE_NAMES: Final = {**_GXO_FILE_NAMES, **_MEMGXO_FILE_NAMES}

# Every business column whose name in the deprecated pipeline's tables is not
# simply its declared name upper cased - that is, every one this migration
# renames. Old name on the left, exactly as
# `DATA_LAKE.THIRD_PARTY_LOGISTICS.GXO_*` spells it and so as the 3PL's CSV
# header spells it, because those tables were created from that header.
_RENAMED_COLUMNS: Final = {
    "LOCATION ID": "location_id",
    "ITEM ID": "item_id",
    "COUNT QUANTITY": "count_quantity",
    "SYSTEM QUANTITY": "system_quantity",
    "ACTIVITY DATE TIME": "activity_date_time",
    "REFERENCE TYPE": "reference_type",
    "REASON CODE ID": "reason_code_id",
    "ADJUSTMENT REASON DESCRIPTION": "adjustment_reason_description",
    "BIN LOCATION": "bin_location",
    "NET CHANGE QTY": "net_change_qty",
    "PIX ENTRY REFERENCE TEXT": "pix_entry_reference_text",
    "PIX ENTRY SECONDARY REFERENCE TEXT": (
        "pix_entry_secondary_reference_text"
    ),
    "AS OF DATE": "as_of_date",
    "NET AVAILABLE": "net_available",
    "RETAIL VS CLUB": "retail_vs_club",
    "CASE QUANTITY": "case_quantity",
    "PALLET QUANTITY": "pallet_quantity",
    "CASES ONHAND": "cases_onhand",
    "PALLETS ONHAND": "pallets_onhand",
    "CASES AVAILABLE": "cases_available",
    "PALLETS AVAILABLE": "pallets_available",
    "WAREHOUSE CHANNEL": "warehouse_channel",
    "ASN#": "asn",
    "SEAL#": "seal",
    # GXO's current names for the two columns it renamed. `PO #` is the
    # interesting one: a space *and* a `#`, which must collapse to one
    # underscore and then be trimmed.
    "PO #": "po",
    "Adjustment Description": "adjustment_description",
}

# The business column counts of the deprecated pipeline's own tables, read
# from `information_schema.columns` and with its two audit columns
# (`LOADED_AT_UTC`, `FILE_NAME`) excluded. A migration that dropped or
# invented a column would still satisfy every other test here.
_OLD_TABLE_COLUMN_COUNTS: Final = {
    "inventory": 20,
    "cyclecount": 7,
    "adjustment": 10,
    "activity": 26,
}


def _configs_by_identifier() -> dict:
    return {
        config.identifier: config
        for config in _constants.GXO_CONFIGS + _constants.MEMGXO_CONFIGS
    }


def _ddl_columns(identifier: str) -> list[str]:
    """The column names one `create_table_*.sql` script declares, in order."""
    text = (_SQL_DIR / f"create_table_{identifier}.sql").read_text()
    # From the statement, not the file: the leading comment block carries
    # parentheses of its own.
    statement = text[text.index("CREATE TABLE") :]
    body = statement[statement.index("(") + 1 : statement.rindex(")")]
    columns = []
    for line in body.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("PRIMARY KEY"):
            continue
        columns.append(stripped.split()[0])
    return columns


def test_both_sites_declare_the_four_reports() -> None:
    """Both sites' config lists cover the same four reports."""
    assert [config.identifier for config in _constants.GXO_CONFIGS] == [
        "gxo_inventory_migrated",
        "gxo_cyclecount_migrated",
        "gxo_adjustment_migrated",
        "gxo_activity_migrated",
    ]
    assert [config.identifier for config in _constants.MEMGXO_CONFIGS] == [
        "memgxo_inventory_migrated",
        "memgxo_cyclecount_migrated",
        "memgxo_adjustment_migrated",
        "memgxo_activity_migrated",
    ]


def test_every_config_targets_the_shared_directory() -> None:
    """Both sites are read out of the one directory they deliver to."""
    for config in _constants.GXO_CONFIGS + _constants.MEMGXO_CONFIGS:
        assert config.remote_directory == _constants.GXO_REMOTE_DIRECTORY
        assert config.header_line == 0


@pytest.mark.parametrize("identifier", sorted(_ALL_FILE_NAMES))
def test_each_glob_matches_its_own_report(identifier: str) -> None:
    """Each report's glob matches the file that report delivers."""
    config = _configs_by_identifier()[identifier]
    assert fnmatch.fnmatch(_ALL_FILE_NAMES[identifier], config.pattern)


@pytest.mark.parametrize("identifier", sorted(_ALL_FILE_NAMES))
def test_no_glob_matches_another_reports_file(identifier: str) -> None:
    """A report's glob matches nothing but its own file.

    This covers both hazards at once: the other site's identically shaped
    file name, and the three sibling reports whose stems all start
    `Inventory`.
    """
    config = _configs_by_identifier()[identifier]
    for other_identifier, other_name in _ALL_FILE_NAMES.items():
        if other_identifier == identifier:
            continue
        assert not fnmatch.fnmatch(other_name, config.pattern), (
            f"`{config.pattern}` also matches `{other_name}`, which belongs "
            f"to `{other_identifier}`"
        )


@pytest.mark.parametrize("file_name", sorted(_ALL_FILE_NAMES.values()))
def test_delivery_date_reads_the_delivered_name(file_name: str) -> None:
    """Every real delivered name yields its date as a partition key."""
    assert _gxo_family.delivery_date(file_name) == _PARTITION_KEY


def test_delivery_date_ignores_a_name_without_a_date() -> None:
    """A name that carries no date is not a delivery either side can act on.

    `/Received` has held a `Bad_*` reject since 2023, and neither the sensor
    nor the assets should read one as a partition.
    """
    assert _gxo_family.delivery_date("Bad_GXO_CCC_Cycle_Count.csv") is None
    assert _gxo_family.delivery_date("GXO_CCC_Cycle_Count-en_.csv") is None


def test_delivery_date_requires_the_separator() -> None:
    """A date elsewhere in the name is not read as the delivery's date."""
    assert (
        _gxo_family.delivery_date("GXO_2026-09-03_Cycle_Count-en_x.csv")
        is None
    )


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        # A space, which `_assemble_copy_into` would emit unquoted.
        ("LOCATION ID", "location_id"),
        # `#`, which `utils.to_snake_case` leaves in place as `asn#` - the
        # one thing `normalize_column_name` adds to it, and the character
        # that would break the unquoted `COPY INTO`.
        ("ASN#", "asn"),
        ("SEAL#", "seal"),
        # Already snake cased in the source, so unchanged but lowercased.
        ("MBI_TRANSACTION_TYPE", "mbi_transaction_type"),
        # A trailing digit stays attached, matching the old table's `NOTE1`.
        ("NOTE1", "note1"),
        # Surrounding whitespace in a header row.
        ("  Retail vs Club  ", "retail_vs_club"),
        # A run of punctuation collapses to one underscore rather than many.
        ("PO NO.", "po_no"),
    ],
)
def test_normalize_column_name(source: str, expected: str) -> None:
    """Tests `normalize_column_name`."""
    assert _gxo_family.normalize_column_name(source) == expected


@pytest.mark.parametrize(
    ("old_name", "declared_name"), sorted(_RENAMED_COLUMNS.items())
)
def test_normalize_column_name_produces_the_declared_name(
    old_name: str, declared_name: str
) -> None:
    """Every renamed column's declared name is what the header converts to.

    This is the join between the CSV and the table. If these disagree,
    `Client._build_column_mapper` finds no source column for the declared
    one and the `COPY INTO` loads it as NULL for every row - with a warning
    in the run log and a successful run.
    """
    assert _gxo_family.normalize_column_name(old_name) == declared_name


@pytest.mark.parametrize("identifier", sorted(_constants.GXO_SOURCE_COLUMNS))
def test_declared_columns_match_the_ddl(identifier: str) -> None:
    """`GXO_SOURCE_COLUMNS` is exactly what the SQL script declares.

    The constant is duplicated from the script so the asset check can
    compare a run's CSV against it without a Snowflake round trip. This is
    what stops the copies drifting.
    """
    expected = list(_constants.GXO_SOURCE_COLUMNS[identifier]) + list(
        _constants.GXO_LOADER_COLUMNS
    )
    assert _ddl_columns(identifier) == expected + [
        "_loaded_at",
        "file_name",
    ]


@pytest.mark.parametrize("identifier", sorted(_constants.GXO_SOURCE_COLUMNS))
def test_ddl_stamped_columns_come_last_in_order(identifier: str) -> None:
    """`_loaded_at` and `file_name` are the last two, in that order.

    `snowflake.Client._assemble_copy_into` appends their expressions after
    the mapped source columns, in the order it meets them in the table's
    column list. Declared anywhere but last, or in the other order, and
    every value after them shifts into the wrong column - positionally, with
    no error raised.
    """
    assert _ddl_columns(identifier)[-2:] == ["_loaded_at", "file_name"]


@pytest.mark.parametrize("identifier", sorted(_constants.GXO_SOURCE_COLUMNS))
def test_every_declared_column_is_a_bare_identifier(identifier: str) -> None:
    """No declared name needs quoting to be valid in the `COPY INTO`.

    `_assemble_copy_into` joins these names unquoted, so a space or a `#`
    in one of them emits invalid SQL and fails the load outright.
    """
    for column in _ddl_columns(identifier):
        assert re.fullmatch(r"[a-z_][a-z0-9_]*", column), column


@pytest.mark.parametrize("identifier", sorted(_constants.GXO_SOURCE_COLUMNS))
def test_declared_columns_are_unique(identifier: str) -> None:
    """No two declared columns share a name.

    Two source headers differing only in punctuation would converge here,
    and `Client._build_column_mapper` keys on the name, so one of the pair
    would silently take the other's values.
    """
    columns = _ddl_columns(identifier)
    assert len(columns) == len(set(columns))


@pytest.mark.parametrize(
    ("report", "column_count"), sorted(_OLD_TABLE_COLUMN_COUNTS.items())
)
def test_every_old_business_column_is_declared(
    report: str, column_count: int
) -> None:
    """Each report declares as many columns as the old table has.

    The `_migrated` tables exist to be compared row for row against the
    deprecated pipeline's, which a dropped or invented column would quietly
    spoil. Both sites are checked, because their shapes are identical and
    the factory is what keeps them so.
    """
    for table_prefix in ("gxo", "memgxo"):
        identifier = f"{table_prefix}_{report}_migrated"
        assert (
            len(_constants.GXO_SOURCE_COLUMNS[identifier]) == column_count
        ), identifier


def test_both_sites_declare_identical_columns() -> None:
    """A MEMGXO table declares exactly what its GXO twin declares.

    The two sites delivered identical reports, and these tables mirror the
    deprecated ones column for column, so nothing about a rename reaches the
    schema: GXO's renamed headers are mapped back onto the declared name by
    `GXO_HEADER_RENAMES` before the `COPY` sees them. Any divergence here
    would mean the factory has stopped keeping the two sites in step, which
    is the whole reason it exists.
    """
    for identifier, columns in _constants.GXO_SOURCE_COLUMNS.items():
        if identifier.startswith("memgxo_"):
            continue
        twin = f"memgxo_{identifier.removeprefix('gxo_')}"
        assert _constants.GXO_SOURCE_COLUMNS[twin] == columns, identifier


def test_header_renames_target_a_declared_column() -> None:
    """Each rename maps a name the report sends onto one the table declares.

    Both halves matter. If the target were not declared the value would have
    nowhere to land and would be dropped exactly as the deprecated pipeline
    drops it; if the source were *also* declared the table would carry the
    column twice and `columns_are_declared` would report one of them absent
    on every run - a check that always fails is a check nobody reads.
    """
    for identifier, renames in _constants.GXO_HEADER_RENAMES.items():
        declared = _constants.GXO_SOURCE_COLUMNS[identifier]
        for source_name, target_name in renames.items():
            assert target_name in declared, (identifier, target_name)
            assert source_name not in declared, (identifier, source_name)


def test_only_the_gxo_site_needs_header_renames() -> None:
    """No MEMGXO table maps a header.

    MEMGXO stopped delivering on 2025-02-17, before either rename, so its
    files already carry the names these tables declare. A rename entry for
    one would silently rewrite a column that never changed.
    """
    assert not [
        identifier
        for identifier in _constants.GXO_HEADER_RENAMES
        if identifier.startswith("memgxo_")
    ]


def test_decode_reads_utf_8() -> None:
    """A UTF-8 payload decodes as UTF-8."""
    payload = "sku,qty\nA,1\n".encode()
    assert _gxo_family._decode(payload, pathlib.Path("f.csv")) == (
        "sku,qty\nA,1\n"
    )


def test_decode_falls_back_to_windows_1252() -> None:
    """A payload that is not UTF-8 decodes with the fallback encoding."""
    payload = "sku,description\nA,Café\n".encode("windows-1252")
    with pytest.raises(UnicodeDecodeError):
        payload.decode("utf-8")
    assert _gxo_family._decode(payload, pathlib.Path("f.csv")) == (
        "sku,description\nA,Café\n"
    )


def test_decode_raises_when_no_encoding_works() -> None:
    """An undecodable payload raises, naming the file for a human.

    `0x81` is one of only five byte values windows-1252 leaves undefined
    (`0x81`, `0x8D`, `0x8F`, `0x90`, `0x9D`). Every other byte decodes to
    *something*, so this branch is reached far less often than the UTF-8 one
    - see `_decode`'s own note on what that means in practice.
    """
    payload = b"sku,qty\n\x81,1\n"
    with pytest.raises(UnicodeDecodeError):
        payload.decode("windows-1252")
    with mock.patch.object(
        _gxo_family.chardet, "detect", return_value={"encoding": "utf-16"}
    ):
        with pytest.raises(RuntimeError, match="Unable to decode `bad.csv`"):
            _gxo_family._decode(payload, pathlib.Path("bad.csv"))


def _read(
    tmp_path: pathlib.Path, payload: bytes, name: str = "f.csv"
) -> pd.DataFrame:
    """`read_report`'s frame for a payload written to a temporary file."""
    file_path = tmp_path / name
    file_path.write_bytes(payload)
    return _gxo_family.read_report(mock.Mock(), file_path, 0)


def test_read_report_adds_nothing_to_the_row(tmp_path: pathlib.Path) -> None:
    """The frame carries the report's own columns and nothing else.

    These tables mirror the deprecated ones, which have no row number, so
    the loader adds no column of its own. `_loaded_at` and `file_name`
    are stamped by `snowflake.Client.copy_file_into_table`, not written into
    the CSV.
    """
    frame = _read(tmp_path, b"sku,qty\nA,1\nB,2\n")
    assert list(frame.columns) == ["sku", "qty"]
    assert frame["sku"].tolist() == ["A", "B"]


def test_read_report_normalizes_the_header(tmp_path: pathlib.Path) -> None:
    """The frame's columns are the names the table declares."""
    frame = _read(tmp_path, b"LOCATION ID,ASN#,NOTE1\nA,1,x\n")
    assert list(frame.columns) == ["location_id", "asn", "note1"]


def test_read_report_keeps_every_column_as_text(
    tmp_path: pathlib.Path,
) -> None:
    """A leading-zero code is not silently turned into a number."""
    frame = _read(tmp_path, b"item,qty\n007,10\n")
    assert frame["item"].tolist() == ["007"]
    assert frame["qty"].tolist() == ["10"]


def test_read_report_does_not_melt_the_frame(
    tmp_path: pathlib.Path,
) -> None:
    """Rows keep one column per source column.

    `utils.pivot_dataframe`, which `universal_assets` uses, would collapse
    these into `variable`/`value` pairs. That would make the `_migrated`
    tables impossible to compare against the wide `gxo_*` tables the
    deprecated pipeline still writes, which is the only reason they exist.
    """
    frame = _read(tmp_path, b"facility,sku,qty\nNJ,A,1\n")
    assert list(frame.columns) == ["facility", "sku", "qty"]


def test_read_report_strips_a_value_and_nulls_a_blank_one(
    tmp_path: pathlib.Path,
) -> None:
    """A padded value is trimmed and a whitespace-only one becomes NULL.

    The deprecated pipeline did both, and these tables exist to be compared
    against its output row for row. Measured on 2026-09-04, keeping the
    delivered whitespace made the activity report differ from `GXO_ACTIVITY`
    in all 3,405 of its rows, 1,397 of them only because `CUSTOMER_NAME` was
    a single space here and NULL there.
    """
    frame = _read(tmp_path, b"sku,customer_name\nA , \nB,x \n")

    assert frame["sku"].tolist() == ["A", "B"]
    assert frame["customer_name"].isna().tolist() == [True, False]
    assert frame["customer_name"].iloc[1] == "x"


def test_read_report_maps_a_renamed_header_onto_the_declared_name(
    tmp_path: pathlib.Path,
) -> None:
    """A column the 3PL renamed lands in the column the table declares.

    GXO renamed `Container_id` to `PO #` on 2026-03-27. The table keeps the
    old name so it mirrors `GXO_ACTIVITY`, so the header has to be mapped
    onto it - otherwise the value has no target and loads as NULL, which is
    the loss the deprecated pipeline still suffers.
    """
    file_path = tmp_path / "f.csv"
    file_path.write_bytes(b"sku,PO #\nA,PO-1\n")
    frame = _gxo_family.read_report(
        mock.Mock(), file_path, 0, {"po": "container_id"}
    )

    assert list(frame.columns) == ["sku", "container_id"]
    assert frame["container_id"].tolist() == ["PO-1"]


def test_read_report_leaves_an_unrenamed_header_alone(
    tmp_path: pathlib.Path,
) -> None:
    """A file predating the rename still carries the old name, untouched.

    The archive holds years of deliveries from before 2026-03-27, and a
    backfill reads them through this same path.
    """
    file_path = tmp_path / "f.csv"
    file_path.write_bytes(b"sku,Container_id\nA,C-1\n")
    frame = _gxo_family.read_report(
        mock.Mock(), file_path, 0, {"po": "container_id"}
    )

    assert list(frame.columns) == ["sku", "container_id"]
    assert frame["container_id"].tolist() == ["C-1"]


def test_read_report_reads_a_windows_1252_delivery(
    tmp_path: pathlib.Path,
) -> None:
    """A report in the fallback encoding is parsed, not rejected."""
    payload = "sku,description\nA,Café\n".encode("windows-1252")
    frame = _read(tmp_path, payload)
    assert frame["description"].tolist() == ["Café"]


def test_read_report_tolerates_a_header_only_delivery(
    tmp_path: pathlib.Path,
) -> None:
    """A delivery with no rows yields an empty frame rather than raising.

    A day with no adjustments is a real outcome for these reports, and
    appending nothing is the right answer for it.
    """
    frame = _read(tmp_path, b"sku,qty\n")
    assert frame.empty
    assert list(frame.columns) == ["sku", "qty"]


def test_read_report_warns_when_two_columns_converge(
    tmp_path: pathlib.Path,
) -> None:
    """Two headers converging to one name are warned about, not raised on.

    `Client._build_column_mapper` keys on the name, so the last position
    would silently win. The report has never delivered such a pair.
    """
    logger = mock.Mock()
    file_path = tmp_path / "f.csv"
    file_path.write_bytes(b"ITEM ID,ITEM_ID\nA,B\n")
    _gxo_family.read_report(logger, file_path, 0)
    assert any(
        "convert to the same name" in str(call)
        for call in logger.warning.call_args_list
    )


def _find(
    received: list[str],
    archived: list[str] | None = None,
    partition_key: str = _PARTITION_KEY,
) -> pathlib.Path:
    """`find_delivered_file` against the two directories' listings."""
    context = dagster.build_asset_context(partition_key=partition_key)
    listings = {
        _gxo_family.INITIAL_SFTP_DIRECTORY: received,
        _ARCHIVE_DIR: archived or [],
    }

    def listing(_log, _resource, directory, **_kwargs):
        return [mock.Mock(filename=name) for name in listings[directory]]

    with mock.patch(
        f"{_MODULE}.sftp.list_attr_tolerating_missing_directory",
        side_effect=listing,
    ):
        return _gxo_family.find_delivered_file(
            context, _CONFIG_INVENTORY, mock.Mock()
        )


def test_find_delivered_file_takes_the_partitions_own_file() -> None:
    """The file whose name carries the partition's date is the one taken."""
    wanted = _GXO_FILE_NAMES["gxo_inventory_migrated"]
    other_day = wanted.replace("2026-09-03", "2026-09-02")
    assert _find([other_day, wanted]) == (
        _gxo_family.INITIAL_SFTP_DIRECTORY / wanted
    )


def test_find_delivered_file_falls_back_to_the_archive() -> None:
    """A delivery already moved out of `/Received` is still found.

    This is what the 14:00 and 14:30 backstop schedules depend on. Measured
    2026-09-03: `/Received` was empty at 14:47 UTC, so without this every
    one of those runs fails.
    """
    wanted = _GXO_FILE_NAMES["gxo_inventory_migrated"]
    assert _find([], [wanted]) == _ARCHIVE_DIR / wanted


def test_find_delivered_file_prefers_received_over_the_archive() -> None:
    """`/Received` wins when both hold the partition's delivery.

    The archived copy is the same bytes, so this is about search cost and
    predictability rather than correctness - but a run whose source
    directory depended on ordering would be hard to reason about.
    """
    wanted = _GXO_FILE_NAMES["gxo_inventory_migrated"]
    assert _find([wanted], [wanted]) == (
        _gxo_family.INITIAL_SFTP_DIRECTORY / wanted
    )


def test_find_delivered_file_applies_the_reports_glob_to_both() -> None:
    """Both directories are listed with the glob and the minimum age.

    The age filter matters in the archive too: a move preserves mtime, so an
    archived file's age is still measured from its upload.
    """
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    sftp_resource = mock.Mock()
    with mock.patch(
        f"{_MODULE}.sftp.list_attr_tolerating_missing_directory",
        return_value=[],
    ) as mock_list:
        with pytest.raises(ValueError):
            _gxo_family.find_delivered_file(
                context, _CONFIG_INVENTORY, sftp_resource
            )

    assert [call.args[2] for call in mock_list.call_args_list] == [
        _gxo_family.INITIAL_SFTP_DIRECTORY,
        _ARCHIVE_DIR,
    ]
    for call in mock_list.call_args_list:
        assert call.kwargs == {
            "name_pattern": _CONFIG_INVENTORY.pattern,
            "minimum_age_seconds": _constants.GXO_MINIMUM_AGE,
        }


def test_find_delivered_file_raises_naming_both_directories() -> None:
    """A partition in neither directory fails, and says where it looked.

    Failing makes the partition visible and re-runnable. The message names
    both places so the reader can tell "has not landed yet" from "older
    than the archive keeps".
    """
    other_day = _GXO_FILE_NAMES["gxo_inventory_migrated"].replace(
        "2026-09-03", "2026-09-02"
    )
    with pytest.raises(ValueError, match="No file matching") as error:
        _find([other_day], [other_day])
    message = str(error.value)
    assert str(_gxo_family.INITIAL_SFTP_DIRECTORY) in message
    assert str(_ARCHIVE_DIR) in message


def test_find_delivered_file_takes_the_last_of_a_re_delivery() -> None:
    """Two files for one date load one of them, not both.

    The table's grain is `_file_name` and `_row_number`, so loading both
    would double the partition's rows under two names rather than replace
    them.
    """
    wanted = _GXO_FILE_NAMES["gxo_inventory_migrated"]
    earlier = wanted.replace("T080014995Z", "T070014995Z")
    assert _find([wanted, earlier]) == (
        _gxo_family.INITIAL_SFTP_DIRECTORY / wanted
    )


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("gxo_inventory_migrated", "/Archive/Inventory"),
        ("gxo_cyclecount_migrated", "/Archive/CycleCount"),
        ("gxo_adjustment_migrated", "/Archive/Adjustment"),
        ("gxo_activity_migrated", "/Archive/Activity"),
        ("memgxo_inventory_migrated", "/Archive/MEMGXO/Inventory"),
        ("memgxo_cyclecount_migrated", "/Archive/MEMGXO/CycleCount"),
        ("memgxo_adjustment_migrated", "/Archive/MEMGXO/Adjustment"),
        ("memgxo_activity_migrated", "/Archive/MEMGXO/Activity"),
    ],
)
def test_archive_directory_matches_the_server(
    identifier: str, expected: str
) -> None:
    """Every report's archive folder is the one the account actually has.

    Transcribed from a listing of the live account on 2026-09-03. The folder
    names cannot be derived from the report names - cycle count is
    `Cycle_Count` in a file name but `CycleCount` in a folder - so a wrong
    entry here would only surface as a backstop that still fails.
    """
    assert f"/{_constants.GXO_ARCHIVE_DIRECTORIES[identifier]}" == expected


def test_every_report_declares_an_archive_directory() -> None:
    """All eight reports have an archive folder, and none is shared."""
    directories = _constants.GXO_ARCHIVE_DIRECTORIES
    assert set(directories) == set(_constants.GXO_SOURCE_COLUMNS)
    assert len(set(directories.values())) == len(directories)


def test_columns_are_declared_passes_on_an_exact_match() -> None:
    """A delivery carrying exactly the declared columns passes the check."""
    identifier = "gxo_cyclecount_migrated"
    header = list(_constants.GXO_SOURCE_COLUMNS[identifier]) + list(
        _constants.GXO_LOADER_COLUMNS
    )
    result = _gxo_family._columns_are_declared(mock.Mock(), identifier, header)
    assert result.passed
    assert result.severity == dagster.AssetCheckSeverity.WARN


def test_columns_are_declared_reports_both_kinds_of_drift() -> None:
    """A column added at the source and one removed are both reported."""
    identifier = "gxo_cyclecount_migrated"
    header = list(_constants.GXO_SOURCE_COLUMNS[identifier])[1:] + [
        "a_new_column",
    ]
    result = _gxo_family._columns_are_declared(mock.Mock(), identifier, header)
    assert not result.passed
    # `.value` because Dagster wraps a list in a `JsonMetadataValue`.
    assert result.metadata["undeclared_in_table"].value == ["a_new_column"]
    assert result.metadata["absent_from_report"].value == [
        _constants.GXO_SOURCE_COLUMNS[identifier][0]
    ]


# The four assets `build_report_assets` returns, in dependency order, for one
# report. Built from a real config so the names and the data set def are the
# ones a deployment would use; cycle count is the smallest of the four.
_CONFIG: Final = _constants.GXO_CONFIGS[1]
_PARTITIONS_DEF: Final = _gxo_family.build_partitions_def("gxo")
_LOCAL, _GZIPPED, _IN_S3, _SNOWFLAKE_TABLE = _gxo_family.build_report_assets(
    _CONFIG, _PARTITIONS_DEF
)


def test_build_report_assets_names_every_asset_for_its_table() -> None:
    """The four assets are named from the config's identifier.

    The identifier is the Snowflake table, the S3 key's last part and the
    DDL script's stem, so naming the assets from it too is what lets a
    person reading a failed run find all four.
    """
    assert [
        asset.node_def.name
        for asset in _gxo_family.build_report_assets(_CONFIG, _PARTITIONS_DEF)
    ] == [
        "gxo_cyclecount_migrated_local",
        "gxo_cyclecount_migrated_gzipped",
        "gxo_cyclecount_migrated_in_s3_bucket",
        "gxo_cyclecount_migrated_snowflake_table",
    ]


def test_build_report_assets_partitions_every_asset_daily() -> None:
    """Every asset in the chain carries the daily partitions definition.

    An unpartitioned asset in the chain would break the partition mapping
    the whole design rests on: one delivery, one S3 key, one `COPY INTO`.
    """
    for asset in _gxo_family.build_report_assets(_CONFIG, _PARTITIONS_DEF):
        assert asset.partitions_def == _PARTITIONS_DEF


def test_build_partitions_def_covers_each_sites_own_deliveries() -> None:
    """Each site's partitions span the dates that site actually delivered.

    MEMGXO is the reason this is per site: its last delivery was
    2025-02-17, so a definition starting when GXO's does would hold no
    partition its four reports could ever be backfilled for. Asserted on
    both ends because either one alone would pass a shared definition.
    """
    gxo_keys = _gxo_family.build_partitions_def("gxo").get_partition_keys()
    memgxo = _gxo_family.build_partitions_def("memgxo")
    memgxo_keys = memgxo.get_partition_keys()

    # The earliest delivery the deprecated GXO rows carry, so it replays.
    assert gxo_keys[0] == "2024-10-11"
    # MEMGXO's first complete archive date, which GXO does not reach.
    assert memgxo_keys[0] == "2023-09-16"
    # Both still reach today, so both sensors have a partition to request
    # if the site delivers again.
    assert gxo_keys[-1] == memgxo_keys[-1]


def test_report_local_downloads_the_partitions_delivery() -> None:
    """Tests the `_local` asset."""
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    sftp_resource = mock.Mock()
    file_name = _GXO_FILE_NAMES["gxo_cyclecount_migrated"]
    with mock.patch(
        f"{_MODULE}.find_delivered_file",
        return_value=_gxo_family.INITIAL_SFTP_DIRECTORY / file_name,
    ), mock.patch(
        f"{_MODULE}.utils.download_file_from_sftp",
        side_effect=lambda _c, path, _r, directory: directory / path.name,
    ) as mock_download:
        result = _LOCAL(context, sftp_resource)

    mock_download.assert_called_once_with(
        context,
        _gxo_family.INITIAL_SFTP_DIRECTORY / file_name,
        sftp_resource,
        # Scoped to the report and the run, so two overlapping runs cannot
        # read each other's half-written download.
        _gxo_family._DOWNLOAD_DIR / _CONFIG.identifier / context.run_id,
    )
    assert isinstance(result, pathlib.Path)
    assert result.name == file_name


def test_report_gzipped_writes_a_csv_and_checks_its_columns(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the `_gzipped` asset."""
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    header = ",".join(
        column.upper()
        for column in _constants.GXO_SOURCE_COLUMNS[_CONFIG.identifier]
    )
    downloaded = tmp_path / _GXO_FILE_NAMES["gxo_cyclecount_migrated"]
    downloaded.write_text(
        f"{header}\n"
        + ",".join(
            ["v"] * len(_constants.GXO_SOURCE_COLUMNS[_CONFIG.identifier])
        )
        + "\n"
    )
    with mock.patch(f"{_MODULE}._download_dir", return_value=tmp_path / "run"):
        # Invoking an `AssetsDefinition` directly is typed as returning
        # `object`, and this asset is a generator.
        results = list(cast(Iterator[object], _GZIPPED(context, downloaded)))

    check_result, output = results
    assert isinstance(check_result, dagster.AssetCheckResult)
    assert isinstance(output, dagster.Output)
    assert check_result.passed, check_result.metadata
    # Gzipped, and named for the data set rather than the delivery, because
    # the S3 key comes from the partition and the local name is incidental.
    assert output.value.name == "gxo-cyclecount-migrated.csv.gz"
    assert output.value.exists()


def test_report_in_s3_bucket_uploads_under_the_partitions_key() -> None:
    """Tests the `_in_s3_bucket` asset.

    The key has to be the partition's, because that is what the `COPY INTO`
    names and what makes a re-run of one day idempotent.
    """
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    s3_resource = mock.Mock()
    gzipped = pathlib.Path("gxo-cyclecount-migrated.csv.gz")
    with mock.patch(f"{_SHARED}.utils.upload_file_to_s3") as mock_upload:
        _IN_S3(context, s3_resource, gzipped)

    _, partition_def, uploaded = mock_upload.call_args.args
    assert uploaded == gzipped
    assert str(partition_def.path_relative_to_data_set) == "2026/09/03.csv.gz"
    assert partition_def.path.parts[-4:] == (
        "gxo-cyclecount-migrated",
        "2026",
        "09",
        "03.csv.gz",
    )


def test_report_snowflake_table_removes_the_run_directory(
    tmp_path: pathlib.Path,
) -> None:
    """A successful load leaves no download behind.

    A failed run's copy is deliberately kept, for inspection, which is why
    this happens after the copy rather than in a `finally`.
    """
    context = dagster.build_asset_context(partition_key=_PARTITION_KEY)
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    (run_dir / "downloaded.csv").write_text("sku\n")
    pd.DataFrame(columns=["sku"]).to_csv(
        run_dir / "x.csv.gz", index=False, compression="gzip"
    )
    with mock.patch(
        f"{_MODULE}._download_dir", return_value=run_dir
    ), mock.patch(f"{_SHARED}.sn_snowflake.Client") as mock_client:
        mock_client.return_value.execute_domain_script.side_effect = (
            _replacing.Table(
                [], objects={"s3/2026/09/03.csv.gz": run_dir / "x.csv.gz"}
            ).execute
        )
        _SNOWFLAKE_TABLE(
            context,
            mock.Mock(),
            mock.MagicMock(),
            run_dir / "downloaded.csv",
            run_dir / "x.csv.gz",
        )
    assert not run_dir.exists()


def test_report_local_takes_the_shared_sftp_pool() -> None:
    """The download is pooled, so a configured limit can serialize it.

    Both sites' eight reports share one SFTP account whose concurrency limit
    is undocumented. The jobs' in-process executors serialize the four
    reports within a job run, but an ad-hoc materialization from the Assets
    UI runs under Dagster's implicit `__ASSET_JOB` and does not inherit a
    job's executor. A pool is per-op, so it is the only control that applies
    on every path - once a limit is configured on the deployment.
    """
    pools = {
        op.pool
        for asset in _gxo_family.build_report_assets(_CONFIG, _PARTITIONS_DEF)
        for op in asset.node_def.iterate_op_defs()
    }
    assert _constants.GXO_SFTP_POOL in pools
    assert (
        next(op for op in _LOCAL.node_def.iterate_op_defs()).pool
        == _constants.GXO_SFTP_POOL
    )


def test_read_report_does_not_take_a_wide_rows_first_field_as_an_index(
    tmp_path: pathlib.Path,
) -> None:
    """A data record wider than the header must not shift the columns.

    Without `index_col=False`, a FIRST record carrying a surplus field makes
    pandas use its leading value as the frame's index rather than as data.
    That is silent - no warning, and `on_bad_lines` never sees it because the
    row is not rejected - and `write_data_frame_to_csv` writes no index, so
    the field is dropped and the rest of the row shifts a column left. The
    rows after it shift too. The header is untouched, so
    `columns_are_declared` still passes and the damage reaches the table
    unremarked, which is what makes this worth a test of its own.
    """
    frame = _read(tmp_path, b"sku,qty\nA,1,SURPLUS\nB,2\nC,3\n")

    assert list(frame.columns) == ["sku", "qty"]
    # `B` and `C` are ordinary records and must be untouched by the bad one
    # above them.
    assert frame["sku"].tolist() == ["A", "B", "C"]
    assert frame["qty"].tolist() == ["1", "2", "3"]
