"""Rebuilds a SEKO table whose definition changed.

The job builds a new table, checks it, swaps it in, and keeps the old table as a backup.
"""

import datetime
import logging
import pathlib
import re
from typing import Any, Final, NamedTuple, Optional, Protocol

from sharkninja.common import utils
from sharkninja.seko.assets import _checks

_STAMP_FORMAT = "%Y%m%d%H%M%S"

# New tables carry this comment until they go live. A build-named table with it
# is a partial build. One without it is the old table: keep it.
UNFINISHED_BUILD_COMMENT: Final = "seko_table_rebuild: unfinished build"


def unfinished_marker(build_table: str) -> str:
    """The marker comment for a table being built under `build_table`."""
    return f"{UNFINISHED_BUILD_COMMENT} {build_table}"


class Cursor(Protocol):
    """The parts of a Snowflake cursor used here."""

    @property
    def rowcount(self) -> Optional[int]:
        """Rows changed by the last statement."""

    def execute(
        self, sql: str, params: Optional[tuple[Any, ...]] = None
    ) -> Any:
        """Runs one statement."""

    def fetchall(self) -> list[Any]:
        """Rows returned by the last statement."""


class Outcome(NamedTuple):
    """Result of one run: the backup made, the rows deleted, the table dropped,
    and the backups held."""

    backup: Optional[str]
    deleted: dict[str, int]
    dropped: Optional[str]
    backups: list[str]


class Rebuilt(NamedTuple):
    """Result of a rebuild.

    Attributes:
        backup: Backup name of the old table.
        deleted: Rows left out of the new table per requested invoice.
    """

    backup: str
    deleted: dict[str, int]


class Extras(NamedTuple):
    """Optional extra steps of a run: invoices to leave out, and a backup
    or unfinished build to drop."""

    delete_file_names: tuple[str, ...] = ()
    drop_backup_name: str = ""


def run(
    cursor: Cursor,
    table: str,
    now: datetime.datetime,
    logger: logging.Logger,
    extras: Extras = Extras(),
) -> Outcome:
    """Rebuilds the table if its columns differ from its definition, then runs the extras.

    Args:
        cursor: Cursor with the schema already set.
        table: Table name.
        now: Run start in UTC; names the backup.
        logger: Logger.
        extras: Invoices to delete and backup to drop, if any.

    Raises:
        ValueError: A bad name, or a delete on a table that needs no rebuild.
            Raised before any change, except that an interrupted swap finishes first.
    """
    _check_names(extras.delete_file_names)
    _check_backup_name(table, extras.drop_backup_name)
    recover_interrupted_swap(cursor, table, logger, extras.delete_file_names)
    _check_backup_exists(cursor, table, extras.drop_backup_name)
    unfinished = list_unfinished_builds(cursor, table)
    if unfinished:
        logger.warning(
            "An earlier run was interrupted and left %s. They were never "
            "swapped in and hold only part of the data; drop each with "
            "drop_backup once you have checked there is nothing to recover.",
            unfinished,
        )
    rebuilt = rebuild(cursor, table, now, logger, extras.delete_file_names)
    dropped = drop_backup(cursor, table, extras.drop_backup_name, logger)
    return Outcome(
        rebuilt.backup if rebuilt else None,
        rebuilt.deleted if rebuilt else {},
        dropped,
        list_backups(cursor, table),
    )


def rebuild(
    cursor: Cursor,
    table: str,
    now: datetime.datetime,
    logger: logging.Logger,
    delete_file_names: tuple[str, ...] = (),
) -> Optional[Rebuilt]:
    """Replaces the table with one built from its definition.

    The backup keeps any invoice that was left out on purpose.

    Args:
        cursor: Cursor with the schema already set.
        table: Table name.
        now: Run start in UTC; names the backup.
        logger: Logger.
        delete_file_names: `_file_name` of invoices to leave out.

    Returns:
        The backup name and rows removed per invoice; None if no rebuild.

    Raises:
        ValueError: A delete on a table that needs no rebuild, or a name with no rows.
        RuntimeError: The row counts differ. A failure before the swap drops the new table only.
    """
    declared = _checks.declared_column_order(table)
    live = live_columns(cursor, table)
    if not live or live == declared:
        if delete_file_names:
            raise ValueError(_no_rebuild_message(table))
        if live:
            logger.info(
                "%s already has the columns of its definition, in order. "
                "Column types and constraints are not compared.",
                table,
            )
        else:
            logger.warning(
                "%s does not exist, so there is nothing to rebuild; the "
                "first load creates it from its definition.",
                table,
            )
        return None
    unknown = [
        name
        for name in delete_file_names
        if count_rows(cursor, table, name) == 0
    ]
    if unknown:
        raise ValueError(
            f"{table} holds no rows for {unknown}, so they cannot be "
            f"deleted; check the spelling. Nothing has been changed."
        )
    _check_copyable_properties(cursor, table)
    _warn_about_lost_columns(table, live, declared, logger)
    scratch = build_name(table, now)
    backup = backup_name(table, now)
    copied, deleted = _build_scratch(
        cursor,
        _Build(
            table,
            scratch,
            [column for column in declared if column in live],
            delete_file_names,
        ),
        logger,
    )
    expected = copied - sum(deleted.values())
    logger.info("Copied %d row(s) into %s; swapping.", expected, scratch)
    cursor.execute(f"ALTER TABLE {table} SWAP WITH {scratch}")
    # The old table now sits under the build name with no marker, so the next
    # run treats it as the previous table. Clear the marker, then rename.
    cursor.execute(f"ALTER TABLE {table} UNSET COMMENT")
    cursor.execute(f"ALTER TABLE {scratch} RENAME TO {backup}")
    # More rows in the old table: a load landed after the copy, before the
    # swap. More in the live table: loads since the swap, which are fine.
    kept, live_now = count_rows(cursor, backup), count_rows(cursor, table)
    _check_old_table(cursor, table, backup, (copied, kept), delete_file_names)
    if live_now > expected:
        logger.info(
            "%d row(s) were loaded into %s since the swap.",
            live_now - expected,
            table,
        )
    logger.info(
        "%s rebuilt with %d row(s); the previous table is kept as %s.",
        table,
        live_now,
        backup,
    )
    return Rebuilt(backup, deleted)


def copy_tags(
    cursor: Cursor, source: str, target: str, logger: logging.Logger
) -> int:
    """Copies the manual tags of the source onto the target (a swap moves tags with the object).

    Returns:
        Number of tags copied.
    """
    tags = _query(cursor, "table_tags", table_name=source)
    for database, schema, name, value in tags:
        tag = ".".join(
            utils.quote_snowflake_identifier(part)
            for part in (database, schema, name)
        )
        cursor.execute(f"ALTER TABLE {target} SET TAG {tag} = %s", (value,))
        logger.info("Copied tag %s onto %s.", name, target)
    return len(tags)


def copy_grants(
    cursor: Cursor, source: str, target: str, logger: logging.Logger
) -> int:
    """Mirrors the role grants of the source onto the target.

    It adds the missing grants and revokes any extra grant or grant option.

    Returns:
        Number of grants added.

    Raises:
        ValueError: Either table has a grant to a non-role (share, database
            role), which this job cannot mirror.
    """
    source_grants = _grants(cursor, source)
    target_grants = _grants(cursor, target)
    _refuse_non_role_grants((source, target), (*source_grants, *target_grants))
    held, wanted = _role_grants(target_grants), _role_grants(source_grants)
    added = 0
    for (privilege, grantee), passes_on in wanted.items():
        have = held.get((privilege, grantee))
        if have == passes_on:
            continue
        who = utils.quote_snowflake_identifier(grantee)
        _check_privilege(privilege)
        if have:
            cursor.execute(
                f"REVOKE GRANT OPTION FOR {privilege} ON TABLE {target} "
                f"FROM ROLE {who}"
            )
            logger.info(
                "Revoked the grant option on %s for %s: %s has none.",
                privilege,
                grantee,
                source,
            )
            continue
        option = " WITH GRANT OPTION" if passes_on else ""
        cursor.execute(
            f"GRANT {privilege} ON TABLE {target} TO ROLE {who}{option}"
        )
        added += 1
        logger.info("Granted %s on %s to %s.", privilege, target, grantee)
    _revoke_extras(cursor, target, sorted(set(held) - set(wanted)), logger)
    _check_mirrored(_role_grants(_grants(cursor, target)), wanted, target)
    return added


def delete_invoices(
    cursor: Cursor,
    table: str,
    file_names: tuple[str, ...],
    logger: logging.Logger,
) -> dict[str, int]:
    """Deletes the rows of the named invoices.

    Only a table with an empty load history can load them again, so `rebuild` uses the new table.

    Raises:
        ValueError: A name is blank. Checked before any delete.
    """
    _check_names(file_names)
    deleted: dict[str, int] = {}
    for name in file_names:
        cursor.execute(f"DELETE FROM {table} WHERE _file_name = %s", (name,))
        deleted[name] = cursor.rowcount or 0
        logger.info(
            "Deleted %d row(s) of %r from %s.", deleted[name], name, table
        )
    return deleted


def drop_backup(
    cursor: Cursor, table: str, name: str, logger: logging.Logger
) -> Optional[str]:
    """Drops one backup made by this module.

    Raises:
        ValueError: The name is not one of this table's backups.
    """
    _check_backup_name(table, name)
    if not name:
        return None
    cursor.execute(f"DROP TABLE {name.lower()}")
    logger.info("Dropped backup %s.", name)
    return name


def list_backups(cursor: Cursor, table: str) -> list[str]:
    """Backups of the table, oldest first, as `name (rows)`."""
    pattern = _backup_pattern(table)
    return [
        f"{name} ({rows} rows)"
        for name, rows, _ in _tables_like(cursor, f"{table}_mig_%")
        if pattern.match(name)
    ]


def list_unfinished_builds(cursor: Cursor, table: str) -> list[str]:
    """Partial builds left by an interrupted run, as `name (rows)`.

    A table without the marker is an old table: see `recover_interrupted_swap`.
    """
    return [
        f"{name} ({rows} rows)"
        for name, rows, comment in _builds(cursor, table)
        if comment == unfinished_marker(name)
    ]


def recover_interrupted_swap(
    cursor: Cursor,
    table: str,
    logger: logging.Logger,
    left_out: tuple[str, ...] = (),
) -> list[str]:
    """Renames an old table left under a build name by a run that died mid-swap.

    Returns:
        The backup names given.

    Raises:
        RuntimeError: Rows reached the old table after the copy. The run stops before any drop.
    """
    prefix = f"{table}_build_"
    renamed = []
    for name, rows, comment in _builds(cursor, table):
        if comment == unfinished_marker(name):
            continue
        backup = f"{table}_mig_{name[len(prefix):]}"
        # The live table still carries its marker if the run died before
        # clearing it; clear it first, as a normal run does.
        cursor.execute(f"ALTER TABLE {table} UNSET COMMENT")
        cursor.execute(f"ALTER TABLE {name} RENAME TO {backup}")
        logger.warning(
            "A run was interrupted after swapping the table in: %s (%d "
            "rows) is the previous table, not a partial build. Renamed it "
            "%s.",
            name,
            rows,
            backup,
        )
        renamed.append(backup)
        short = missing_invoices(cursor, backup, table, left_out)
        if short:
            raise RuntimeError(
                f"The old table {backup} holds rows that {table} lacks: "
                f"{', '.join(short)}. Nothing has been dropped. Compare the "
                f"tables. Invoices left out on purpose can be ignored; run again."
            )
    return renamed


def live_columns(cursor: Cursor, table: str) -> list[str]:
    """The table's column names in order."""
    return [row[0] for row in _query(cursor, "column_order", table_name=table)]


def missing_invoices(
    cursor: Cursor, old: str, new: str, ignore: tuple[str, ...] = ()
) -> list[str]:
    """Invoices with more rows in `old` than in `new`, except those in `ignore`.

    A forced reload adds rows to a known invoice.

    Returns:
        Each invoice with the rows it is short.
    """
    rows = _query(
        cursor, "invoices_short_in_new_table", old_table=old, new_table=new
    )
    return [
        f"{name} ({short} row(s))"
        for name, short, *_ in rows
        if name not in ignore
    ]


def count_rows(
    cursor: Cursor, table: str, file_name: Optional[str] = None
) -> int:
    """Row count of the table, or of one invoice."""
    if file_name is None:
        cursor.execute(f"SELECT count(*) FROM {table}")
    else:
        cursor.execute(
            f"SELECT count(*) FROM {table} WHERE _file_name = %s",
            (file_name,),
        )
    return int(cursor.fetchall()[0][0])


def backup_name(table: str, now: datetime.datetime) -> str:
    """Name the old table is kept under."""
    return f"{table}_mig_{now.strftime(_STAMP_FORMAT)}"


def build_name(table: str, now: datetime.datetime) -> str:
    """Name of the new table until the swap; distinct from a backup name."""
    return f"{table}_build_{now.strftime(_STAMP_FORMAT)}"


def create_statement(table: str, scratch: str) -> str:
    """The table's definition SQL, retargeted to `scratch`, with the marker.

    Raises:
        ValueError: The definition does not create `table` exactly once.
    """
    path = _checks.definition_path(table)
    statement, replaced = re.subn(
        rf"CREATE TABLE IF NOT EXISTS\s+{re.escape(table)}\s*\(",
        f"CREATE TABLE {scratch} (",
        path.read_text(encoding="utf-8"),
        flags=re.IGNORECASE,
    )
    if replaced != 1:
        raise ValueError(f"{path.name} does not create {table} exactly once.")
    # Marked in the CREATE itself, so a partial table never lacks the marker.
    return (
        statement.rstrip().removesuffix(";")
        + f" COMMENT = '{unfinished_marker(scratch)}';"
    )


def _check_copyable_properties(cursor: Cursor, table: str) -> None:
    """Refuses a table with a comment, clustering key or transient storage.

    The new table would not carry them. A leftover build marker is ignored.

    Raises:
        ValueError: The table has such a property. Nothing is changed.
    """
    comment, clustering_key, transient = _query(
        cursor, "table_properties", table_name=table
    )[0]
    lost = []
    ours = rf"{re.escape(UNFINISHED_BUILD_COMMENT)} {re.escape(table)}_build_\d{{14}}"
    if comment and not re.fullmatch(ours, comment):
        lost.append("a table comment")
    if clustering_key:
        lost.append(f"a clustering key {clustering_key}")
    if transient == "YES":
        lost.append("transient storage")
    if lost:
        raise ValueError(
            f"{table} has {' and '.join(lost)}, which a rebuild does not "
            f"carry to the new table. Nothing has been changed. Remove "
            f"{'it' if len(lost) == 1 else 'them'} first, or extend the job "
            f"to copy {'it' if len(lost) == 1 else 'them'}, and set "
            f"{'it' if len(lost) == 1 else 'them'} again afterwards."
        )


def _check_old_table(
    cursor: Cursor,
    table: str,
    backup: str,
    counts: tuple[int, int],
    left_out: tuple[str, ...],
) -> None:
    """Fails if the old table (now the backup) no longer has the rows that were copied.

    Args:
        cursor: Cursor with the schema already set.
        table: The live table.
        backup: The old table.
        counts: Rows copied from the old table, and rows it holds now.
        left_out: Invoices left out of the new table on purpose; never listed as short.

    Raises:
        RuntimeError: Rows left it, or reached it, after the copy.
    """
    copied, kept = counts
    if kept < copied:
        raise RuntimeError(
            f"{copied - kept} row(s) were removed from the old table "
            f"after it was copied, so {table} may hold rows that were "
            f"meant to be gone. Nothing has been dropped; compare {table} "
            f"with {backup} before the next load."
        )
    if kept > copied:
        short = missing_invoices(cursor, backup, table, left_out)
        advice = (
            f"{table} is short of {', '.join(short)}. Nothing has been "
            f"dropped. Re-execute the run of each. The load skips an invoice "
            f"already present in {table}, so for one that has some rows "
            f"there (a forced reload) set the seko_force_reload tag as well."
            if short
            else f"No invoice has fewer rows in {table} than in {backup}. "
            f"Nothing has been dropped; compare the two tables before "
            f"deciding whether to reload."
        )
        raise RuntimeError(
            f"{kept - copied} row(s) reached the old table after it was "
            f"copied. {advice}"
        )


def _warn_about_lost_columns(
    table: str, live: list[str], declared: list[str], logger: logging.Logger
) -> None:
    """Warns about columns the old table has that the definition dropped."""
    lost = [column for column in live if column not in declared]
    if lost:
        logger.warning(
            "%s holds columns its definition no longer declares: %s. "
            "Their values stay in the backup only.",
            table,
            lost,
        )


class _Build(NamedTuple):
    """The new table to build beside the live one.

    Attributes:
        table: The live table.
        scratch: Name the new table is built under.
        columns: Columns both tables have, in the new order.
        delete_file_names: Invoices to leave out.
    """

    table: str
    scratch: str
    columns: list[str]
    delete_file_names: tuple[str, ...]


def _build_scratch(
    cursor: Cursor, build: _Build, logger: logging.Logger
) -> tuple[int, dict[str, int]]:
    """Creates and fills the new table. Any failure drops it and leaves the live table.

    Returns:
        Rows copied before the deletes, and rows deleted per invoice.
    """
    table, scratch = build.table, build.scratch
    cursor.execute(create_statement(table, scratch))
    try:
        copy_tags(cursor, table, scratch, logger)
        copy_grants(cursor, table, scratch, logger)
        listed = ", ".join(build.columns)
        cursor.execute(
            f"INSERT INTO {scratch} ({listed}) "
            f"SELECT {listed} FROM {table}"
        )
        original, copied = count_rows(cursor, table), count_rows(
            cursor, scratch
        )
        if original != copied:
            raise RuntimeError(
                f"Copied {copied} row(s) of {original} from {table} into "
                f"{scratch}; the live table has not been changed."
            )
        deleted = delete_invoices(
            cursor, scratch, build.delete_file_names, logger
        )
    except Exception:
        cursor.execute(f"DROP TABLE IF EXISTS {scratch}")
        raise
    return copied, deleted


def _revoke_extras(
    cursor: Cursor,
    target: str,
    extras: list[tuple[str, str]],
    logger: logging.Logger,
) -> None:
    """Revokes from the new table the grants the old table does not have."""
    for privilege, grantee in extras:
        _check_privilege(privilege)
        cursor.execute(
            f"REVOKE {privilege} ON TABLE {target} FROM ROLE "
            f"{utils.quote_snowflake_identifier(grantee)}"
        )
        logger.info("Revoked %s on %s from %s.", privilege, target, grantee)


def _role_grants(rows: list[Any]) -> dict[tuple[str, str], bool]:
    """Role grants as (privilege, grantee) -> grant option. Several grantors
    count once. Ownership is left out."""
    grants: dict[tuple[str, str], bool] = {}
    for row in rows:
        if row[4] == "ROLE" and row[1] != "OWNERSHIP":
            key = (row[1], row[5])
            grants[key] = (
                grants.get(key, False) or str(row[6]).lower() == "true"
            )
    return grants


def _refuse_non_role_grants(
    tables: tuple[str, str], rows: tuple[Any, ...]
) -> None:
    """Raises if either table has a grant to a non-role, which cannot be mirrored."""
    unsupported = [
        f"{row[1]} to {row[4]} {row[5]}"
        for row in rows
        if row[1] != "OWNERSHIP" and row[4] != "ROLE"
    ]
    if unsupported:
        source, target = tables
        raise ValueError(
            f"{source} or {target} holds grant(s) this job cannot copy: "
            f"{', '.join(unsupported)}. Nothing has been changed. Revoke "
            f"them (on {target}, the schema's future grant), run the job, "
            f"then grant them again on the rebuilt table."
        )


def _check_mirrored(
    now: dict[tuple[str, str], bool],
    wanted: dict[tuple[str, str], bool],
    target: str,
) -> None:
    """Raises if the new table's grants still differ from the old table's.

    A REVOKE can succeed while removing nothing, so the grants are re-read.
    """
    if now != wanted:
        raise ValueError(
            f"{target} still differs from the old table's grants after the "
            f"revokes: {sorted(set(now.items()) ^ set(wanted.items()))}. A "
            f"grant made by a role outside the active role's hierarchy needs "
            f"MANAGE GRANTS to revoke. Nothing has been swapped."
        )


def _check_privilege(privilege: str) -> None:
    """Refuses a privilege that is not plain words, before it goes into SQL."""
    if not re.fullmatch(r"[A-Z ]+", privilege):
        raise ValueError(f"Unexpected privilege {privilege!r}.")


def _builds(cursor: Cursor, table: str) -> list[tuple[str, int, Any]]:
    """Tables under this table's build names, as (name, rows, comment)."""
    pattern = _build_pattern(table)
    return [
        row
        for row in _tables_like(cursor, f"{table}_build_%")
        if pattern.match(row[0])
    ]


def _tables_like(cursor: Cursor, like: str) -> list[tuple[str, int, Any]]:
    """Tables whose names match, as (name, rows, comment)."""
    rows = _query(cursor, "tables_like", name_pattern=like)
    return [(row[0].lower(), row[1], row[2]) for row in rows]


def _query(cursor: Cursor, script: str, **values: str) -> list[Any]:
    """Rows of a `sql/` script. The cursor runs it, because `execute_domain_script`
    logs every row and is slow on Dagster+."""
    path = pathlib.Path(__file__).parent.parent / "sql" / f"{script}.sql"
    cursor.execute(path.read_text(encoding="utf-8").format_map(values))
    return cursor.fetchall()


def _no_rebuild_message(table: str) -> str:
    """Error text for a delete on a table that is not rebuilt."""
    return (
        f"{table} did not need rebuilding, so its invoices were not "
        "deleted. Snowflake skips a file it has already loaded into a "
        "table, so rows deleted from this one would not come back when "
        "the invoice is re-run. Invoices can be cleared only in a run "
        "that rebuilds the table, which gives it an empty load history."
    )


def _check_backup_name(table: str, name: str) -> None:
    """Refuses a name that is not a backup or build name of this table."""
    lowered = name.lower()
    if name and not (
        _backup_pattern(table).match(lowered)
        or _build_pattern(table).match(lowered)
    ):
        raise ValueError(
            f"{name!r} is not a backup of {table}; backups are named "
            f"{table}_mig_<14 digits>, and the leftovers of an interrupted "
            f"build {table}_build_<14 digits>."
        )


def _check_backup_exists(cursor: Cursor, table: str, name: str) -> None:
    """Refuses a backup to drop that is missing or is not a partial build."""
    if not name:
        return
    exists = bool(_query(cursor, "table_exists", table_name=name))
    unfinished = list_unfinished_builds(cursor, table)
    is_build = bool(_build_pattern(table).match(name.lower()))
    listed_as_unfinished = any(
        entry.startswith(f"{name.lower()} ") for entry in unfinished
    )
    if not exists:
        reason = "does not exist"
    elif is_build and not listed_as_unfinished:
        reason = "is not an unfinished build"
    else:
        return
    raise ValueError(
        f"{name!r} {reason}, so it cannot be dropped. Backups of {table}: "
        f"{list_backups(cursor, table) or 'none'}; unfinished builds: "
        f"{unfinished or 'none'}."
    )


def _check_names(file_names: tuple[str, ...]) -> None:
    """Refuses a blank or repeated invoice name."""
    if any(not name.strip() for name in file_names):
        raise ValueError("An invoice name to delete must not be blank.")
    repeated = sorted(
        {name for name in file_names if file_names.count(name) > 1}
    )
    if repeated:
        raise ValueError(f"Invoice name(s) listed more than once: {repeated}.")


def _backup_pattern(table: str) -> "re.Pattern[str]":
    """Regex for backup names."""
    return re.compile(rf"^{re.escape(table)}_mig_\d{{14}}$")


def _build_pattern(table: str) -> "re.Pattern[str]":
    """Regex for build names."""
    return re.compile(rf"^{re.escape(table)}_build_\d{{14}}$")


def _grants(cursor: Cursor, table: str) -> list[Any]:
    """Rows of `SHOW GRANTS` for the table."""
    cursor.execute(f"SHOW GRANTS ON TABLE {table}")
    return cursor.fetchall()
