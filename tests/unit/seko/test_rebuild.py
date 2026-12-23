"""Tests for the SEKO table rebuild.

Each test guards a way a rebuild could lose rows or leave the live table missing.
"""

import datetime
import logging
import pathlib
import re
from typing import Any, Final, Optional

import pytest

from sharkninja.seko.assets import _checks, _rebuild

_LOGGER = logging.getLogger(__name__)
_TABLE: Final = "seko_us_shipment_invoice"
_NOW: Final = datetime.datetime(
    2026, 10, 8, 12, 30, 5, tzinfo=datetime.timezone.utc
)
_SCRATCH: Final = f"{_TABLE}_mig_20261008123005"
_BUILD: Final = f"{_TABLE}_build_20261008123005"
_ROWS: Final = 10


class _FakeCursor:
    """This fake cursor answers statements and records them.
    A copy fills the new table. A swap exchanges the counts."""

    def __init__(
        self,
        live: list[str],
        copied: int = _ROWS,
        backups: tuple[tuple[str, int], ...] = (),
    ) -> None:
        self.statements: list[str] = []
        self.rowcount = 0
        self._live = live
        self._counts = {_TABLE: _ROWS}
        self._plan: dict[str, Any] = {
            "copied": copied,
            "before_swap": 0,
            "after_swap": 0,
            "backups": backups,
            "grants": {},
            "tags": {},
            "invoices": {},
            "leftovers": (),
            "properties": (None, None, "NO"),
            "named": True,
        }
        self._answer: list[tuple[Any, ...]] = []
        self._deleted: dict[str, int] = {}

    def with_invoices(self, rows: dict[str, int]) -> "_FakeCursor":
        """Rows per invoice in the live table; unlisted names have none."""
        self._plan["invoices"] = rows
        return self

    def with_properties(
        self,
        comment: Any = None,
        clustering_key: Any = None,
        transient: str = "NO",
    ) -> "_FakeCursor":
        """Sets the live table's comment, clustering key and transient flag."""
        self._plan["properties"] = (comment, clustering_key, transient)
        return self

    def with_leftovers(
        self, leftovers: tuple[tuple[str, int], ...]
    ) -> "_FakeCursor":
        """Partial builds left by an interrupted run, as `(name, rows)`, each with the marker."""
        self._plan["leftovers"] = tuple(
            (name, rows, _rebuild.unfinished_marker(name))
            for name, rows in leftovers
        )
        return self

    def with_stale_marker(
        self, name: str, rows: int, marker_of: str
    ) -> "_FakeCursor":
        """The old table under a build name, with a stale marker naming another table."""
        self._plan["leftovers"] = (
            *self._plan["leftovers"],
            (name, rows, _rebuild.unfinished_marker(marker_of)),
        )
        return self

    def with_pending_rename(self, name: str, rows: int) -> "_FakeCursor":
        """The old table left under a build name after a run died post-swap; no marker."""
        self._plan["leftovers"] = (
            *self._plan["leftovers"],
            (name, rows, None),
        )
        return self

    def with_loads(
        self, before_swap: int = 0, after_swap: int = 0, named: bool = True
    ) -> "_FakeCursor":
        """Sets the rows loaded before the swap into the old table, and after it
        into the live one. If `named` is False, no invoice is short."""
        self._plan["before_swap"] = before_swap
        self._plan["after_swap"] = after_swap
        self._plan["named"] = named
        return self

    def with_grants(
        self, table: str, grants: list[tuple[str, ...]]
    ) -> "_FakeCursor":
        """Sets the `SHOW GRANTS` rows of a table: `(privilege, granted_to, grantee[, option])`."""
        self._plan["grants"][table] = [
            (None, grant[0], "TABLE", table, grant[1], grant[2])
            + (grant[3] if len(grant) > 3 else "false", "x")
            for grant in grants
        ]
        return self

    def with_tags(
        self, table: str, tags: list[tuple[str, str, str, str]]
    ) -> "_FakeCursor":
        """Sets the tags on a table as `(database, schema, name, value)`."""
        self._plan["tags"][table] = tags
        return self

    def execute(
        self, sql: str, params: Optional[tuple[Any, ...]] = None
    ) -> Any:
        """Records the statement and prepares its answer."""
        self.statements.append(sql if params is None else f"{sql} {params}")
        self._answer = self._read(sql, params)
        self._write(sql, params)
        return self

    def _read(
        self, sql: str, params: Optional[tuple[Any, ...]]
    ) -> list[tuple[Any, ...]]:
        """Answer to a query; none for a data change."""
        answer = self._read_catalogue(sql)
        return answer if answer is not None else self._read_rows(sql, params)

    def _read_catalogue(self, sql: str) -> Optional[list[tuple[Any, ...]]]:
        """Answers for the information schema, tags and grants."""
        named = re.search(r"(?:ILIKE |lower\(|tag_references\()'([^']*)'", sql)
        wanted = named.group(1) if named else ""
        if "information_schema.columns" in sql:
            return [(name,) for name in self._live]
        if "information_schema.tables" in sql and "ILIKE" in sql:
            backups = [(n, rows, None) for n, rows in self._plan["backups"]]
            return list(
                self._plan["leftovers"] if "_build_" in wanted else backups
            )
        if "information_schema.tables" in sql and "clustering_key" not in sql:
            existing = [*self._plan["backups"], *self._plan["leftovers"]]
            return [(row[0],) for row in existing if row[0] == wanted.lower()]
        if "tag_references" in sql:
            return list(self._plan["tags"].get(wanted, []))
        if sql.startswith("SHOW GRANTS ON TABLE"):
            return list(self._plan["grants"].get(sql.rsplit(" ", 1)[1], []))
        return None

    def _read_rows(
        self, sql: str, params: Optional[tuple[Any, ...]]
    ) -> list[tuple[Any, ...]]:
        """Answers for row counts and the shortfall query."""
        if "clustering_key" in sql:
            return [self._plan["properties"]]
        if sql.startswith("SELECT count(*) FROM") and params:
            return [(self._plan["invoices"].get(params[0], 0),)]
        if sql.startswith("SELECT count(*) FROM"):
            return [(self._counts[sql.rsplit(" ", 1)[1]],)]
        if "rows_short" in sql:
            short = self._plan["before_swap"]
            named = self._plan["named"]
            late = [("LATE.xls", short)] if short > 0 and named else []
            return [*late, *self._deleted.items()] if short > 0 else []
        return []

    def _write(self, sql: str, params: Optional[tuple[Any, ...]]) -> None:
        """Applies a data change to the row counts."""
        if sql.startswith("INSERT INTO"):
            self._counts[_BUILD] = self._plan["copied"]
        elif "SWAP WITH" in sql:
            self._counts[_TABLE], self._counts[_BUILD] = (
                self._counts[_BUILD] + self._plan["after_swap"],
                self._counts[_TABLE] + self._plan["before_swap"],
            )
        elif sql.startswith("REVOKE"):
            grants = self._plan["grants"][_BUILD]
            who = sql.rsplit('"', 2)[1]
            self._plan["grants"][_BUILD] = [g for g in grants if g[5] != who]
        elif sql.startswith("GRANT"):
            privilege = sql.split(" ")[1]
            quoted = re.search(r'ROLE "((?:[^"]|"")*)"', sql)
            who = quoted.group(1).replace('""', '"') if quoted else ""
            option = "true" if sql.endswith("GRANT OPTION") else "false"
            row = (None, privilege, "TABLE", _BUILD, "ROLE", who, option, "x")
            rows = self._plan["grants"].setdefault(_BUILD, [])
            rows[:] = [g for g in rows if (g[1], g[5]) != (privilege, who)] + [
                row
            ]
        elif "RENAME TO" in sql and _BUILD in self._counts:
            self._counts[_SCRATCH] = self._counts.pop(_BUILD)
        elif sql.startswith("DELETE FROM") and params:
            self.rowcount = self._plan["invoices"].get(params[0], 0)
            if sql.split()[2] == _BUILD:
                self._counts[_BUILD] -= self.rowcount
                self._deleted[params[0]] = self.rowcount

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Rows of the last statement."""
        return self._answer

    def ran(self, text: str) -> bool:
        """Whether any statement contained the text."""
        return any(text in statement for statement in self.statements)

    def index_of(self, text: str) -> int:
        """Index of the first statement containing the text."""
        return next(i for i, sql in enumerate(self.statements) if text in sql)


def _backup_of(cursor: _FakeCursor) -> Optional[str]:
    """Backup name from a rebuild, or None."""
    rebuilt = _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    return rebuilt.backup if rebuilt else None


def _changes(cursor: _FakeCursor) -> list[str]:
    """The statements that change something, as opposed to reading."""
    return [
        s
        for s in cursor.statements
        if s.startswith(
            ("CREATE", "INSERT", "ALTER", "DROP", "DELETE", "GRANT", "REVOKE")
        )
    ]


def _declared() -> list[str]:
    return _checks.declared_column_order(_TABLE)


def _outdated() -> list[str]:
    """The live columns before a nullable charge column was added.

    The column must be nullable so the INSERT can omit it.
    """
    return [column for column in _declared() if column != "fielddestroy"]


def test_a_table_that_matches_its_definition_is_left_alone() -> None:
    """A second run does not rebuild."""
    cursor = _FakeCursor(_declared())
    assert _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER) is None
    assert not cursor.ran("CREATE")
    assert not cursor.ran("SWAP")


def test_a_table_that_does_not_exist_is_not_created_here() -> None:
    """A missing table is left for the first load to create."""
    cursor = _FakeCursor([])
    assert _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER) is None
    assert not cursor.ran("CREATE")


def test_columns_in_a_different_order_count_as_a_change() -> None:
    """The loader needs the audit columns last, so order counts."""
    declared = _declared()
    cursor = _FakeCursor([*declared[1:], declared[0]])
    assert _backup_of(cursor) == _SCRATCH


def test_a_rebuild_builds_beside_the_live_table_then_swaps() -> None:
    """The new table is built under another name, then swapped in."""
    cursor = _FakeCursor(_outdated())
    assert _backup_of(cursor) == _SCRATCH
    order = [
        cursor.index_of(key)
        for key in (f"CREATE TABLE {_BUILD} (", "INSERT INTO", "SWAP WITH")
    ]
    assert order == sorted(order)
    assert not cursor.ran(f"ALTER TABLE {_TABLE} RENAME")
    assert not cursor.ran("IF NOT EXISTS")
    assert not cursor.ran(f"DROP TABLE {_TABLE}")


def test_only_the_columns_both_tables_have_are_copied() -> None:
    """A column the old table lacks is left out of the SELECT and loads as NULL."""
    live = _outdated()
    cursor = _FakeCursor(live)
    _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    copy = next(s for s in cursor.statements if s.startswith("INSERT"))
    missing = (set(_declared()) - set(live)).pop()
    assert f" {missing}," not in copy
    assert "_loaded_at" in copy
    assert "_file_name" in copy


def _grants_made(cursor: _FakeCursor) -> list[str]:
    return [s for s in cursor.statements if s.startswith("GRANT")]


def test_a_grant_made_by_hand_reaches_the_new_table_before_the_swap() -> None:
    """Hand-made grants are put on the new table before the swap."""
    cursor = _FakeCursor(_outdated())
    cursor.with_grants(
        _TABLE,
        [
            ("SELECT", "ROLE", "ANALYTICS"),
            ("REFERENCES", "ROLE", "AUDITOR"),
        ],
    )
    cursor.with_grants(_BUILD, [("SELECT", "ROLE", "ANALYTICS")])
    _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert _grants_made(cursor) == [
        f'GRANT REFERENCES ON TABLE {_BUILD} TO ROLE "AUDITOR"'
    ]
    assert cursor.index_of("GRANT REFERENCES") < cursor.index_of("SWAP")


def test_a_default_grant_without_the_option_does_not_hide_one_with_it() -> (
    None
):
    """A default grant without the option does not hide the old one with it."""
    cursor = _FakeCursor(_outdated())
    cursor.with_grants(_TABLE, [("SELECT", "ROLE", "LEAD", "true")])
    cursor.with_grants(_BUILD, [("SELECT", "ROLE", "LEAD", "false")])
    _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert _grants_made(cursor) == [
        f'GRANT SELECT ON TABLE {_BUILD} TO ROLE "LEAD" WITH GRANT OPTION'
    ]


def test_a_grantee_name_is_quoted_so_it_cannot_alter_the_statement() -> None:
    """A quote in a role name does not end the identifier."""
    cursor = _FakeCursor(_outdated())
    cursor.with_grants(_TABLE, [("SELECT", "ROLE", 'WE"IRD')])
    _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(f'ON TABLE {_BUILD} TO ROLE "WE""IRD"')


@pytest.mark.parametrize("held_by", [_TABLE, _BUILD])
def test_an_unexpected_privilege_is_refused_and_nothing_is_swapped(
    held_by: str,
) -> None:
    """A privilege that is not plain words is refused, on either table, before the swap."""
    cursor = _FakeCursor(_outdated())
    cursor.with_grants(held_by, [("SELECT; DROP TABLE x", "ROLE", "A")])
    with pytest.raises(ValueError, match="Unexpected privilege"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(f"DROP TABLE IF EXISTS {_BUILD}")
    assert not cursor.ran("REVOKE")
    assert not cursor.ran("SWAP")


def test_tags_reach_the_new_table_before_the_swap() -> None:
    """Tags set on the old table are copied to the new one."""
    cursor = _FakeCursor(_outdated())
    cursor.with_tags(
        _TABLE,
        [
            ("DB", "SEKO", "DAGSTER_JOB", "seko_us_shipment_invoice"),
            ("DB", "SEKO", "GIT_HUB_REPO", "sharkninjadata/dagster"),
        ],
    )
    _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    tagged = [s for s in cursor.statements if "SET TAG" in s]
    assert len(tagged) == 2
    assert (
        f'ALTER TABLE {_BUILD} SET TAG "DB"."SEKO"."DAGSTER_JOB"' in tagged[0]
    )
    assert "seko_us_shipment_invoice" in tagged[0]
    assert cursor.index_of("SET TAG") < cursor.index_of("SWAP")


def test_a_column_the_definition_dropped_is_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A column the definition dropped is warned about and not copied."""
    cursor = _FakeCursor([*_outdated(), "legacy_charge"])
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert "legacy_charge" in caplog.text
    copy = next(s for s in cursor.statements if s.startswith("INSERT"))
    assert "legacy_charge" not in copy


def test_a_short_copy_drops_the_scratch_table_and_keeps_the_live_one() -> None:
    """A short copy drops the new table and does not swap."""
    cursor = _FakeCursor(_outdated(), copied=_ROWS - 1)
    with pytest.raises(RuntimeError, match="not been changed"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(f"DROP TABLE IF EXISTS {_BUILD}")
    assert not cursor.ran("SWAP")


def test_a_load_reaching_the_old_table_after_the_copy_is_reported() -> None:
    """Rows that reach the old table before the swap fail the run; nothing is dropped."""
    cursor = _FakeCursor(_outdated()).with_loads(before_swap=2)
    with pytest.raises(
        RuntimeError, match=r"LATE\.xls \(2 row\(s\)\)"
    ) as raised:
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert "Re-execute" in str(raised.value)
    assert "seko_force_reload" in str(raised.value)
    assert "copy the missing rows" not in str(raised.value)
    assert not cursor.ran("DROP TABLE")


def test_rows_removed_from_the_old_table_after_the_copy_are_reported() -> None:
    """Rows removed from the old table after the copy fail the run."""
    cursor = _FakeCursor(_outdated()).with_loads(before_swap=-2)
    with pytest.raises(RuntimeError, match="were removed from the old table"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert not cursor.ran("DROP TABLE")


def test_an_invoice_left_out_on_purpose_is_not_listed_as_short() -> None:
    """A late load after a delete: only the late invoice is named, never the deleted one."""
    cursor = (
        _FakeCursor(_outdated())
        .with_invoices({"a.xls": 3})
        .with_loads(before_swap=2)
    )
    with pytest.raises(RuntimeError, match=r"LATE[.]xls") as raised:
        _rebuild.rebuild(
            cursor, _TABLE, _NOW, _LOGGER, delete_file_names=("a.xls",)
        )
    assert "a.xls" not in str(raised.value)


def test_a_load_that_leaves_no_invoice_short_says_to_compare_the_tables() -> (
    None
):
    """Equal-sized forced reloads on both sides: the totals differ, no invoice does."""
    cursor = _FakeCursor(_outdated()).with_loads(before_swap=2, named=False)
    with pytest.raises(
        RuntimeError, match="No invoice has fewer rows"
    ) as raised:
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert "short of ." not in str(raised.value)
    assert not cursor.ran("DROP TABLE")


def test_a_load_after_the_swap_is_not_an_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Rows loaded after the swap are logged, not treated as a failure."""
    cursor = _FakeCursor(_outdated()).with_loads(after_swap=3)
    with caplog.at_level(logging.INFO, logger=_LOGGER.name):
        assert _backup_of(cursor) == _SCRATCH
    assert "3 row(s) were loaded" in caplog.text
    assert not cursor.ran("DROP TABLE")


def test_a_load_on_each_side_of_the_swap_still_names_the_missing_one() -> None:
    """The check compares the old table with the copy, not with the live table."""
    cursor = _FakeCursor(_outdated()).with_loads(before_swap=2, after_swap=2)
    with pytest.raises(RuntimeError, match="LATE.xls"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)


def test_a_definition_that_does_not_create_the_table_is_refused(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A definition that does not create the table is refused."""
    definition = tmp_path / "definition.sql"
    definition.write_text(
        "CREATE TABLE IF NOT EXISTS another_table (a VARCHAR);",
        encoding="utf-8",
    )
    monkeypatch.setattr(_checks, "definition_path", lambda _: definition)
    with pytest.raises(ValueError, match="exactly once"):
        _rebuild.create_statement(_TABLE, "x")


def test_the_scratch_table_is_made_from_the_real_definition() -> None:
    """The statement is the table's own script with the name changed."""
    statement = _rebuild.create_statement(_TABLE, _BUILD)
    assert f"CREATE TABLE {_BUILD} (" in statement
    assert "_file_name VARCHAR" in statement
    assert "IF NOT EXISTS" not in statement


def test_deleting_an_invoice_binds_its_name() -> None:
    """An invoice name is bound as a value, not spliced into SQL."""
    name = "SEK1'; DROP TABLE x; --.xls"
    cursor = _FakeCursor(_declared()).with_invoices({name: 3})
    deleted = _rebuild.delete_invoices(cursor, _TABLE, (name,), _LOGGER)
    assert deleted == {name: 3}
    statement = cursor.statements[0]
    assert statement.startswith(f"DELETE FROM {_TABLE} WHERE _file_name = %s")
    assert statement.index("%s") < statement.index("DROP")


@pytest.mark.parametrize(
    ("names", "problem"),
    [
        (("a.xls", " "), "blank"),
        (("a.xls", "b.xls", "a.xls"), "more than once"),
    ],
)
def test_a_bad_invoice_name_is_refused_before_anything_runs(
    names: tuple[str, ...], problem: str
) -> None:
    """A blank or repeated name stops the request before any statement, on both entry points."""
    cursor = _FakeCursor(_outdated()).with_invoices({"a.xls": 3})
    extras = _rebuild.Extras(delete_file_names=names)
    with pytest.raises(ValueError, match=problem):
        _rebuild.run(cursor, _TABLE, _NOW, _LOGGER, extras)
    with pytest.raises(ValueError, match=problem):
        _rebuild.delete_invoices(cursor, _TABLE, names, _LOGGER)
    assert not cursor.statements


def test_invoices_are_not_deleted_from_a_table_that_was_not_rebuilt() -> None:
    """Deleting invoices from a table that needs no rebuild is refused."""
    cursor = _FakeCursor(_declared())
    with pytest.raises(ValueError, match="did not need rebuilding"):
        _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(delete_file_names=("a.xls",)),
        )
    assert not [s for s in cursor.statements if s.startswith("DELETE")]


@pytest.mark.parametrize(
    "name",
    [
        _TABLE,
        f"{_TABLE}_mig_2026",
        f"{_TABLE}_mig_20261008123005; DROP TABLE x",
        "some_other_table",
    ],
)
def test_only_this_tables_backups_can_be_dropped(name: str) -> None:
    """Only this table's backup names can be dropped."""
    cursor = _FakeCursor(_declared())
    with pytest.raises(ValueError, match="not a backup"):
        _rebuild.drop_backup(cursor, _TABLE, name, _LOGGER)
    assert not cursor.ran("DROP")


def test_a_mistyped_backup_name_changes_nothing() -> None:
    """A bad backup name is refused before any change."""
    cursor = _FakeCursor(_outdated())
    with pytest.raises(ValueError, match="not a backup"):
        _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(
                delete_file_names=("a.xls",), drop_backup_name="nope"
            ),
        )
    assert not cursor.statements


def test_a_well_formed_backup_name_that_does_not_exist_changes_nothing() -> (
    None
):
    """A well-formed but missing backup is refused before any change, listing the backups."""
    cursor = _FakeCursor(_outdated(), backups=((_SCRATCH, 10),))
    with pytest.raises(ValueError, match="does not exist") as raised:
        _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(
                delete_file_names=("a.xls",),
                drop_backup_name=f"{_TABLE}_mig_20261008123006",
            ),
        )
    assert _SCRATCH in str(raised.value)
    assert not _changes(cursor)


def test_an_existing_backup_is_dropped_by_a_run() -> None:
    """An existing backup is dropped."""
    cursor = _FakeCursor(_declared(), backups=((_SCRATCH, 10),))
    outcome = _rebuild.run(
        cursor,
        _TABLE,
        _NOW,
        _LOGGER,
        _rebuild.Extras(drop_backup_name=_SCRATCH),
    )
    assert outcome.dropped == _SCRATCH
    assert cursor.ran(f"DROP TABLE {_SCRATCH}")


def test_a_named_backup_is_dropped() -> None:
    """The backup name is lower-cased."""
    cursor = _FakeCursor(_declared())
    dropped = _rebuild.drop_backup(cursor, _TABLE, _SCRATCH.upper(), _LOGGER)
    assert dropped == _SCRATCH.upper()
    assert cursor.statements == [f"DROP TABLE {_SCRATCH}"]


def test_no_backup_named_drops_nothing() -> None:
    """An empty name drops nothing."""
    cursor = _FakeCursor(_declared())
    assert _rebuild.drop_backup(cursor, _TABLE, "", _LOGGER) is None
    assert not cursor.statements


def test_backups_are_listed_and_unrelated_tables_are_not() -> None:
    """A table that only shares the prefix is not a backup."""
    cursor = _FakeCursor(
        _declared(),
        backups=((_SCRATCH, 2503), (f"{_TABLE}_mig_notes", 1)),
    )
    assert _rebuild.list_backups(cursor, _TABLE) == [f"{_SCRATCH} (2503 rows)"]


def test_a_run_deletes_from_the_new_table_before_the_swap() -> None:
    """Invoices are left out of the new table, never deleted from the live one."""
    cursor = _FakeCursor(_outdated(), backups=((_SCRATCH, 10),)).with_invoices(
        {"a.xls": 3}
    )
    outcome = _rebuild.run(
        cursor,
        _TABLE,
        _NOW,
        _LOGGER,
        _rebuild.Extras(delete_file_names=("a.xls",)),
    )
    assert outcome.backup == _SCRATCH
    assert outcome.deleted == {"a.xls": 3}
    assert outcome.backups == [f"{_SCRATCH} (10 rows)"]
    assert cursor.index_of(f"DELETE FROM {_BUILD}") < cursor.index_of("SWAP")
    assert not cursor.ran(f"DELETE FROM {_TABLE} ")


def test_a_name_that_matches_no_rows_changes_nothing() -> None:
    """Every name must match rows before anything is built."""
    cursor = _FakeCursor(_outdated()).with_invoices({"a.xls": 3})
    with pytest.raises(ValueError, match=r"no rows for \['typo.xls'\]"):
        _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(delete_file_names=("a.xls", "typo.xls")),
        )
    assert not _changes(cursor)


def test_the_new_table_takes_a_backup_name_only_after_the_swap() -> None:
    """The new table has its own build name; the backup name is given only after the swap."""
    cursor = _FakeCursor(_outdated())
    assert _backup_of(cursor) == _SCRATCH
    order = [
        cursor.index_of(key)
        for key in (
            f"CREATE TABLE {_BUILD} (",
            "SWAP WITH",
            f"RENAME TO {_SCRATCH}",
        )
    ]
    assert order == sorted(order)
    assert not cursor.ran(f"CREATE TABLE {_SCRATCH}")


class _FailingRename(_FakeCursor):
    """Cursor whose RENAME fails."""

    def execute(
        self, sql: str, params: Optional[tuple[Any, ...]] = None
    ) -> Any:
        if "RENAME TO" in sql:
            raise RuntimeError("connection lost")
        return super().execute(sql, params)


def test_a_failed_rename_after_the_swap_drops_nothing() -> None:
    """After the swap the old table keeps its data under the build name; nothing is dropped."""
    cursor = _FailingRename(_outdated())
    with pytest.raises(RuntimeError, match="connection lost"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran("SWAP WITH")
    assert not cursor.ran("DROP")


def test_an_unfinished_build_is_not_listed_as_a_backup() -> None:
    """A partial build is not listed as a backup."""
    cursor = _FakeCursor(_declared(), backups=((_BUILD, 4),))
    assert _rebuild.list_backups(cursor, _TABLE) == []


def test_unfinished_builds_are_reported_and_can_be_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The next run reports a partial build apart from backups, and it can be dropped."""
    cursor = _FakeCursor(_declared()).with_leftovers(((_BUILD, 4),))
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        outcome = _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(drop_backup_name=_BUILD),
        )
    assert f"{_BUILD} (4 rows)" in caplog.text
    assert outcome.dropped == _BUILD
    assert cursor.ran(f"DROP TABLE {_BUILD}")
    assert outcome.backups == []


def test_the_new_table_is_marked_unfinished_from_the_moment_it_exists() -> (
    None
):
    """The marker is part of the CREATE."""
    statement = _rebuild.create_statement(_TABLE, _BUILD)
    assert statement.rstrip().endswith(
        f"COMMENT = '{_rebuild.unfinished_marker(_BUILD)}';"
    )
    assert _BUILD in _rebuild.unfinished_marker(_BUILD)


def test_the_marker_is_cleared_and_the_old_table_renamed_after_the_swap() -> (
    None
):
    """The marker is cleared before the old table is renamed."""
    cursor = _FakeCursor(_outdated())
    assert _backup_of(cursor) == _SCRATCH
    order = [
        cursor.index_of(key)
        for key in (
            "SWAP WITH",
            f"ALTER TABLE {_TABLE} UNSET COMMENT",
            f"RENAME TO {_SCRATCH}",
        )
    ]
    assert order == sorted(order)


def test_a_swap_interrupted_before_the_rename_is_completed_not_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An old table left under a build name is renamed to its backup name."""
    pending = f"{_TABLE}_build_20250101000000"
    cursor = _FakeCursor(_declared()).with_pending_rename(pending, 2503)
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        _rebuild.run(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(
        f"ALTER TABLE {pending} RENAME TO {_TABLE}_mig_20250101000000"
    )
    # Cleared first: a crash between the two leaves the table under its build
    # name, so the next run recovers it again.
    assert cursor.index_of(f"ALTER TABLE {_TABLE} UNSET COMMENT") < (
        cursor.index_of(f"ALTER TABLE {pending} RENAME TO")
    )
    assert "previous table, not a partial build" in caplog.text
    assert "An earlier run was interrupted" not in caplog.text
    assert not cursor.ran("DROP")


def test_a_recovered_table_with_rows_the_live_table_lacks_stops_the_run() -> (
    None
):
    """Rows that reached the old table after the copy are reported, and nothing is dropped."""
    pending = f"{_TABLE}_build_20250101000000"
    cursor = (
        _FakeCursor(_declared())
        .with_pending_rename(pending, 2503)
        .with_loads(before_swap=2)
    )
    with pytest.raises(RuntimeError, match=r"LATE\.xls"):
        _rebuild.run(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(f"RENAME TO {_TABLE}_mig_20250101000000")
    assert not cursor.ran("DROP")


def test_a_retry_does_not_report_invoices_that_were_left_out_on_purpose() -> (
    None
):
    """After a crash, the retry passes the same names, so recovery ignores them."""
    pending = f"{_TABLE}_build_20250101000000"
    cursor = (
        _FakeCursor(_declared())
        .with_pending_rename(pending, 2503)
        .with_loads(before_swap=2)
    )
    renamed = _rebuild.recover_interrupted_swap(
        cursor, _TABLE, _LOGGER, ("LATE.xls",)
    )
    assert renamed == [f"{_TABLE}_mig_20250101000000"]


def test_the_previous_table_cannot_be_dropped_as_an_unfinished_build() -> None:
    """The old table is recovered first, so dropping it by its build name fails."""
    pending = f"{_TABLE}_build_20250101000000"
    cursor = _FakeCursor(_declared()).with_pending_rename(pending, 2503)
    with pytest.raises(ValueError, match="is not an unfinished build"):
        _rebuild.run(
            cursor,
            _TABLE,
            _NOW,
            _LOGGER,
            _rebuild.Extras(drop_backup_name=pending),
        )
    assert not cursor.ran("DROP")


def test_the_listing_script_returns_name_then_rows_then_comment() -> None:
    """The code reads the columns by position, so the script's order matters."""
    script = pathlib.Path(_rebuild.__file__).parent.parent / "sql"
    text = (script / "tables_like.sql").read_text(encoding="utf-8")
    assert re.search(
        r"SELECT\s+table_name,\s+row_count,\s+comment\s+FROM", text
    )


class _UpperCaseNames(_FakeCursor):
    """Cursor that reports table names as Snowflake does, in upper case."""

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [(_SCRATCH.upper(), 3, None)]


def test_backups_are_listed_by_their_lower_case_name() -> None:
    """Snowflake reports upper-case names; the code compares lower-case ones."""
    cursor = _UpperCaseNames(_declared())
    assert _rebuild.list_backups(cursor, _TABLE) == [f"{_SCRATCH} (3 rows)"]


def test_a_marked_build_is_left_alone_by_the_recovery() -> None:
    """A table with the marker is not renamed into a backup."""
    cursor = _FakeCursor(_declared()).with_leftovers(((_BUILD, 4),))
    _rebuild.run(cursor, _TABLE, _NOW, _LOGGER)
    assert not cursor.ran("RENAME")


class _FailingUnset(_FakeCursor):
    """Cursor whose UNSET COMMENT fails."""

    def execute(
        self, sql: str, params: Optional[tuple[Any, ...]] = None
    ) -> Any:
        if "UNSET COMMENT" in sql:
            raise RuntimeError("connection lost")
        return super().execute(sql, params)


def test_a_failed_marker_clean_up_leaves_a_state_the_next_run_recovers() -> (
    None
):
    """A failed UNSET COMMENT leaves the old table under its build name for recovery."""
    cursor = _FailingUnset(_outdated())
    with pytest.raises(RuntimeError, match="connection lost"):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran("SWAP WITH")
    assert not cursor.ran("RENAME TO")
    assert not cursor.ran("DROP")


def test_a_stale_marker_cannot_make_the_previous_table_look_disposable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A stale marker naming another table does not make the old table look like a partial build."""
    stale = f"{_TABLE}_build_20250101000000"
    cursor = _FakeCursor(_declared()).with_stale_marker(
        stale, 2503, marker_of=f"{_TABLE}_build_20240101000000"
    )
    assert _rebuild.list_unfinished_builds(cursor, _TABLE) == []
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        _rebuild.run(cursor, _TABLE, _NOW, _LOGGER)
    assert cursor.ran(
        f"ALTER TABLE {stale} RENAME TO {_TABLE}_mig_20250101000000"
    )
    assert not cursor.ran("DROP")


def test_the_job_says_it_compares_the_column_list_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The log says types and constraints are not compared."""
    cursor = _FakeCursor(_declared())
    with caplog.at_level(logging.INFO, logger=_LOGGER.name):
        assert _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER) is None
    assert "types and constraints are not compared" in caplog.text.lower()


@pytest.mark.parametrize(
    ("properties", "named"),
    [
        ({"comment": "owned by finance"}, "a table comment"),
        (
            {"comment": f"{_rebuild.UNFINISHED_BUILD_COMMENT} - mine"},
            "a table comment",
        ),
        ({"clustering_key": "LINEAR(invoice_date)"}, "a clustering key"),
        ({"transient": "YES"}, "transient storage"),
    ],
)
def test_a_property_the_new_table_would_lose_stops_the_rebuild(
    properties: dict[str, str], named: str
) -> None:
    """A comment, clustering key or transient storage is refused before building."""
    cursor = _FakeCursor(_outdated()).with_properties(**properties)
    with pytest.raises(ValueError, match=named):
        _rebuild.rebuild(cursor, _TABLE, _NOW, _LOGGER)
    assert not _changes(cursor)


def test_our_own_stale_marker_is_not_a_property_to_protect() -> None:
    """A leftover build marker does not block a rebuild."""
    cursor = _FakeCursor(_outdated()).with_properties(
        comment=_rebuild.unfinished_marker(_BUILD)
    )
    assert _backup_of(cursor) == _SCRATCH
