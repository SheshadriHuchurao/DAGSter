"""Tests for the manual SEKO table rebuild job."""

from typing import Any, Literal
from unittest import mock

import pytest

import dagster
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.seko import _constants
from sharkninja.seko import definitions as seko_definitions
from sharkninja.seko.assets import _rebuild, table_rebuild


def _context(
    config: table_rebuild.TableRebuildConfig, snowflake: Any = None
) -> dagster.OpExecutionContext:
    """An op context with the run config and fake resources."""
    return dagster.build_op_context(
        resources={
            "s3_resource": mock.MagicMock(),
            "snowflake": snowflake or mock.MagicMock(),
        },
        op_config=config.model_dump(),
    )


def _run_op(
    monkeypatch: pytest.MonkeyPatch, config: table_rebuild.TableRebuildConfig
) -> dict[str, Any]:
    """Runs the op against a fake connection. Returns what the op received."""
    seen: dict[str, Any] = {}
    connection = mock.MagicMock()
    snowflake = mock.MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = connection

    def fake_run(
        cursor: Any,
        table: str,
        now: Any,
        _logger: Any,
        extras: _rebuild.Extras,
    ) -> _rebuild.Outcome:
        seen.update(cursor=cursor, table=table, now=now, extras=extras)
        return _rebuild.Outcome(None, {}, None, [])

    client = mock.MagicMock()
    monkeypatch.setattr(_rebuild, "run", fake_run)
    monkeypatch.setattr(sn_snowflake, "Client", client)
    table_rebuild.rebuild_snowflake_table(_context(config, snowflake))
    seen["client"] = client
    seen["connection"] = connection
    return seen


@pytest.mark.parametrize("name", ["us", "ca"])
def test_the_op_rebuilds_the_table_of_the_region_asked_for(
    monkeypatch: pytest.MonkeyPatch, name: Literal["us", "ca"]
) -> None:
    """The configured region picks the table."""
    region = next(r for r in _constants.REGIONS if r.name == name)
    seen = _run_op(monkeypatch, table_rebuild.TableRebuildConfig(region=name))
    assert seen["table"] == region.table_name
    assert seen["client"].call_args.args[2] is region.data_set_def


def test_the_op_selects_the_schema_before_it_runs_anything() -> None:
    """The schema is set before the rebuild: the first query names no schema."""
    client = mock.MagicMock()
    run = mock.MagicMock(return_value=_rebuild.Outcome(None, {}, None, []))
    calls = mock.Mock()
    calls.attach_mock(client.return_value.create_and_set_schema, "schema")
    calls.attach_mock(run, "rebuild")
    with mock.patch.object(sn_snowflake, "Client", client):
        with mock.patch.object(_rebuild, "run", run):
            table_rebuild.rebuild_snowflake_table(
                _context(table_rebuild.TableRebuildConfig(region="us"))
            )
    assert [call[0] for call in calls.mock_calls] == ["schema", "rebuild"]


def test_the_op_passes_the_options_it_was_given(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invoices to delete and the backup to drop come only from the config; default none."""
    seen = _run_op(
        monkeypatch,
        table_rebuild.TableRebuildConfig(
            region="us",
            delete_invoices=["a.xls", "b.xls"],
            drop_backup="seko_us_shipment_invoice_mig_20261008123005",
        ),
    )
    assert seen["extras"] == _rebuild.Extras(
        ("a.xls", "b.xls"), "seko_us_shipment_invoice_mig_20261008123005"
    )
    quiet = _run_op(monkeypatch, table_rebuild.TableRebuildConfig(region="ca"))
    assert quiet["extras"] == _rebuild.Extras((), "")


def test_the_job_runs_from_the_run_config_an_operator_gives_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Runs the job as the launchpad does, not by calling the op."""
    seen: dict[str, Any] = {}

    def fake_run(
        _cursor: Any,
        table: str,
        _now: Any,
        _logger: Any,
        extras: _rebuild.Extras,
    ) -> _rebuild.Outcome:
        seen.update(table=table, extras=extras)
        return _rebuild.Outcome(None, {}, None, [])

    monkeypatch.setattr(_rebuild, "run", fake_run)
    monkeypatch.setattr(sn_snowflake, "Client", mock.MagicMock())
    resources = {
        "s3_resource": dagster.ResourceDefinition.hardcoded_resource(
            mock.MagicMock()
        ),
        "snowflake": dagster.ResourceDefinition.hardcoded_resource(
            mock.MagicMock()
        ),
    }
    job = dagster.Definitions(
        jobs=[table_rebuild.TABLE_REBUILD_JOB], resources=resources
    ).resolve_job_def("seko_table_rebuild")
    result = job.execute_in_process(
        run_config={
            "ops": {
                "rebuild_snowflake_table": {
                    "config": {
                        "region": "us",
                        "delete_invoices": ["SEK1.xls"],
                    }
                }
            }
        }
    )
    assert result.success
    assert seen["table"] == "seko_us_shipment_invoice"
    assert seen["extras"] == _rebuild.Extras(("SEK1.xls",), "")


def test_the_module_loads_with_every_job_and_op_name_distinct() -> None:
    """The job and its op must not share a name."""
    stubs = dagster.Definitions(
        resources={
            "s3_resource": dagster.ResourceDefinition.mock_resource(),
            "snowflake": dagster.ResourceDefinition.mock_resource(),
        }
    )
    merged = dagster.Definitions.merge(seko_definitions.defs, stubs)
    names = [job.name for job in merged.resolve_all_job_defs()]
    assert "seko_table_rebuild" in names
    assert len(names) == len(set(names))
    job = merged.resolve_job_def("seko_table_rebuild")
    assert [node.name for node in job.nodes] == ["rebuild_snowflake_table"]
    assert not any(
        "rebuild" in key.to_user_string()
        for key in merged.resolve_all_asset_keys()
    )


def test_an_unknown_region_is_refused() -> None:
    """Only the two carrier regions are accepted."""
    with pytest.raises(ValueError):
        table_rebuild.TableRebuildConfig(region="fr")  # type: ignore[arg-type]
