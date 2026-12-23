"""In this module are tests for the shared report column handling."""

from sharkninja.third_party_logistics.assets import _report_columns

_DECLARED = ("sku", "total")


def test_a_matching_delivery_passes() -> None:
    """Tests an exact match passes."""
    assert _report_columns.columns_are_declared(
        "report_gzipped", _DECLARED, list(_DECLARED)
    ).passed


def test_both_kinds_of_drift_are_reported() -> None:
    """An added column is dropped and a removed one loads NULL, silently."""
    result = _report_columns.columns_are_declared(
        "report_gzipped", _DECLARED, ["sku", "wms_system_new"]
    )

    assert not result.passed
    assert result.metadata["undeclared_in_table"].value == ["wms_system_new"]
    assert result.metadata["absent_from_report"].value == ["total"]
