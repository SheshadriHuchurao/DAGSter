"""Tests for the grants the rebuild mirrors from the old table onto the new one."""

import logging
from typing import Any, Optional

import pytest

from sharkninja.seko.assets import _rebuild

_LOGGER = logging.getLogger(__name__)


class _Cursor:
    """Answers `SHOW GRANTS` for each table and records every statement."""

    rowcount = 0

    def __init__(
        self,
        grants: dict[str, list[tuple[str, str, str, str]]],
        revokes_work: bool = True,
    ) -> None:
        self._revokes_work = revokes_work
        self.statements: list[str] = []
        self._grants = grants
        self._answer: list[Any] = []

    def execute(
        self, sql: str, params: Optional[tuple[Any, ...]] = None
    ) -> Any:
        """Records the statement; `SHOW GRANTS` gets the planned rows."""
        self.statements.append(sql if params is None else f"{sql} {params}")
        if sql.startswith("REVOKE") and self._revokes_work:
            self._apply_revoke(sql)
        table = sql.rsplit(" ", 1)[1]
        rows = self._grants.get(table, []) if "SHOW GRANTS" in sql else []
        self._answer = [
            (None, privilege, "TABLE", table, to, grantee, option, "x")
            for privilege, to, grantee, option in rows
        ]
        return self

    def _apply_revoke(self, sql: str) -> None:
        """Removes the grant, or only its grant option, from the planned rows."""
        table = sql.split(" ON TABLE ")[1].split(" ")[0]
        grantee = sql.rsplit('"', 2)[1]
        option_only = sql.startswith("REVOKE GRANT OPTION")
        kept = []
        for privilege, to, who, option in self._grants[table]:
            if who != grantee:
                kept.append((privilege, to, who, option))
            elif option_only:
                kept.append((privilege, to, who, "false"))
        self._grants[table] = kept

    def fetchall(self) -> list[Any]:
        """Rows of the last statement."""
        return self._answer


def _sent(cursor: _Cursor, *kinds: str) -> list[str]:
    """The statements that start with one of the given words."""
    return [s for s in cursor.statements if s.startswith(kinds)]


def test_a_grant_option_only_the_new_table_has_is_revoked() -> None:
    """A default grant with the option, where the old table had none, loses only the option."""
    cursor = _Cursor(
        {
            "live": [("SELECT", "ROLE", "LEAD", "false")],
            "new": [("SELECT", "ROLE", "LEAD", "true")],
        }
    )
    assert _rebuild.copy_grants(cursor, "live", "new", _LOGGER) == 0
    assert _sent(cursor, "REVOKE") == [
        'REVOKE GRANT OPTION FOR SELECT ON TABLE new FROM ROLE "LEAD"'
    ]


def test_a_grant_only_the_new_table_has_is_revoked_and_ownership_is_kept() -> (
    None
):
    """A default grant the old table lacks (revoked by hand) must not give a role access back."""
    cursor = _Cursor(
        {
            "live": [
                ("SELECT", "ROLE", "ANALYST", "false"),
                ("OWNERSHIP", "ROLE", "DAGSTER_ADMIN", "false"),
            ],
            "new": [
                ("SELECT", "ROLE", "ANALYST", "false"),
                ("SELECT", "ROLE", "FORMER", "false"),
                ("OWNERSHIP", "ROLE", "DAGSTER_DEV", "false"),
            ],
        }
    )
    _rebuild.copy_grants(cursor, "live", "new", _LOGGER)
    assert _sent(cursor, "REVOKE") == [
        'REVOKE SELECT ON TABLE new FROM ROLE "FORMER"'
    ]
    assert not _sent(cursor, "GRANT")


def test_a_revoke_that_removes_nothing_stops_the_rebuild() -> None:
    """A REVOKE succeeds without effect on a grant made outside the active role's hierarchy."""
    cursor = _Cursor(
        {"live": [], "new": [("SELECT", "ROLE", "FORMER", "false")]},
        revokes_work=False,
    )
    with pytest.raises(ValueError, match="MANAGE GRANTS"):
        _rebuild.copy_grants(cursor, "live", "new", _LOGGER)


@pytest.mark.parametrize("options", [("true", "false"), ("false", "true")])
def test_the_same_grant_from_two_grantors_counts_once_in_either_row_order(
    options: tuple[str, str],
) -> None:
    """Any grantor's grant option counts, so row order changes nothing."""
    rows = [("SELECT", "ROLE", "LEAD", option) for option in options]
    same = _Cursor({"live": rows, "new": rows})
    assert _rebuild.copy_grants(same, "live", "new", _LOGGER) == 0
    assert not _sent(same, "GRANT", "REVOKE")
    plain = _Cursor(
        {"live": [("SELECT", "ROLE", "LEAD", "false")], "new": rows}
    )
    _rebuild.copy_grants(plain, "live", "new", _LOGGER)
    assert _sent(plain, "REVOKE") == [
        'REVOKE GRANT OPTION FOR SELECT ON TABLE new FROM ROLE "LEAD"'
    ]


@pytest.mark.parametrize("old_table", [True, False])
@pytest.mark.parametrize("granted_to", ["DATABASE_ROLE", "SHARE"])
def test_a_grant_to_a_non_role_stops_the_rebuild_whichever_table_holds_it(
    granted_to: str, old_table: bool
) -> None:
    """A grant to a non-role cannot be mirrored, so nothing is granted or revoked."""
    cursor = _Cursor(
        {
            "live" if old_table else "new": [
                ("SELECT", granted_to, "X", "false")
            ]
        }
    )
    with pytest.raises(ValueError, match=f"SELECT to {granted_to} X"):
        _rebuild.copy_grants(cursor, "live", "new", _LOGGER)
    assert not _sent(cursor, "GRANT", "REVOKE")
