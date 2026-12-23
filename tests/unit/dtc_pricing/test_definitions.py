"""Tests for the Dagster definitions module."""

import datetime
import logging
from types import SimpleNamespace
from unittest import mock

import botocore
import pytest
from office365.runtime import client_request_exception

import dagster
from sharkninja.dtc_pricing import _config, _constants, definitions

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def _build_share_point_resource(general_contents: object) -> SimpleNamespace:
    """Creates a fake SharePoint resource returning the provided contents."""

    def get_general_folder_contents(site_name: str) -> object:
        assert site_name == _constants.SHARE_POINT_SITE_NAME
        return general_contents

    return SimpleNamespace(
        get_general_folder_contents=get_general_folder_contents,
    )


def test_sensor_triggers_run_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests that the sensor emits a run request."""
    general_contents = object()

    trigger_file = mock.Mock()
    trigger_file.name = definitions._TRIGGER_FILE_NAME
    delete_result = mock.Mock()
    trigger_file.delete_object.return_value = delete_result

    promo_folder_contents = [trigger_file, SimpleNamespace(name="other.txt")]
    promo_folder = SimpleNamespace(
        get_files=lambda: SimpleNamespace(
            execute_query=lambda: promo_folder_contents,
        )
    )

    def fake_get_item(collection: object, name: str) -> object:
        if collection is general_contents:
            assert name == _constants.ASSORTMENT_AND_PROMO
            return promo_folder
        if collection is promo_folder_contents:
            assert name == definitions._TRIGGER_FILE_NAME
            return trigger_file
        raise AssertionError("Unexpected arguments to get_item")

    monkeypatch.setattr(definitions.share_point, "get_item", fake_get_item)

    def fake_from_yaml_file(
        logger: logging.Logger, config_file: object
    ) -> _config.PromoConfig:
        assert isinstance(logger, logging.Logger)
        assert config_file is trigger_file
        return _config.PromoConfig(
            year=2026, destinations=[_config.Destination.SNOWFLAKE]
        )

    monkeypatch.setattr(
        definitions._config, "from_yaml_file", fake_from_yaml_file
    )

    context = dagster.build_sensor_context()
    share_point_res = _build_share_point_resource(general_contents)

    # pylint: disable=redundant-keyword-arg
    output = definitions.dtc_pricing_promo(
        context, share_point_resource=share_point_res
    )
    # pylint: enable=redundant-keyword-arg
    assert isinstance(output, dagster.RunRequest)
    # pylint: disable=no-member
    assert (
        output.run_config["ops"]["dtc_pricing_promo_data_frames"]["config"][
            "year"
        ]
        == 2026
    )
    # pylint: enable=no-member
    delete_result.execute_query.assert_called_once_with()
    trigger_file.delete_object.assert_called_once_with()


def test_sensor_skips_when_trigger_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tests that the sensor does not emit run requests."""
    general_contents = object()
    promo_folder_contents = [SimpleNamespace(name="other.txt")]
    promo_folder = SimpleNamespace(
        get_files=lambda: SimpleNamespace(
            execute_query=lambda: promo_folder_contents,
        )
    )

    def fake_get_item(collection: object, name: str) -> object:
        if collection is general_contents:
            assert name == _constants.ASSORTMENT_AND_PROMO
            return promo_folder
        raise AssertionError("Unexpected file lookup")

    monkeypatch.setattr(definitions.share_point, "get_item", fake_get_item)

    context = dagster.build_sensor_context()
    share_point_res = _build_share_point_resource(general_contents)

    # pylint: disable=redundant-keyword-arg
    output = definitions.dtc_pricing_promo(
        context, share_point_resource=share_point_res
    )
    # pylint: enable=redundant-keyword-arg
    assert isinstance(output, dagster.SkipReason)
    assert output.skip_message == "No trigger file found in SharePoint folder"


def test_sensor_skips_when_share_point_unavailable() -> None:
    """Tests that the sensor skips when SharePoint cannot be reached."""
    share_point_response = SimpleNamespace(
        headers={"try again": "later"}, content="throttled"
    )
    exception = client_request_exception.ClientRequestException(
        response=share_point_response
    )

    def get_general_folder_contents(site_name: str) -> object:
        assert site_name == _constants.SHARE_POINT_SITE_NAME
        raise exception

    context = dagster.build_sensor_context()
    share_point_res = SimpleNamespace(
        get_general_folder_contents=get_general_folder_contents,
    )

    # pylint: disable=redundant-keyword-arg
    output = definitions.dtc_pricing_promo(
        context, share_point_resource=share_point_res
    )
    # pylint: enable=redundant-keyword-arg
    assert isinstance(output, dagster.SkipReason)
    assert output.skip_message
    assert output.skip_message.startswith("Error interacting with SharePoint:")


def test_sr_and_employee_sensor_emits_run_request() -> None:
    """Tests that the sensor emits a run request for updated data."""
    last_modified = datetime.datetime(
        2024, 5, 10, tzinfo=datetime.timezone.utc
    )
    s3_client = SimpleNamespace(
        head_object=mock.Mock(return_value={"LastModified": last_modified})
    )
    s3_resource = SimpleNamespace(get_client=lambda: s3_client)

    # pylint: disable=redundant-keyword-arg
    output = definitions.dtc_pricing_sr_and_employee(s3_resource=s3_resource)
    # pylint: enable=redundant-keyword-arg

    assert isinstance(output, dagster.RunRequest)
    # pylint: disable=no-member
    assert output.run_key == last_modified.isoformat()
    # pylint: enable=no-member
    s3_client.head_object.assert_called_once_with(
        Bucket=_constants.S3_BUCKET,
        Key=_constants.SR_AND_EMPLOYEE_S3_KEY,
    )


def test_sr_and_employee_sensor_skips_on_client_error() -> None:
    """Tests that the sensor skips when S3 lookup fails."""
    error_response = {"Error": {"Code": "404", "Message": "Not Found"}}
    exception = botocore.exceptions.ClientError(
        error_response, "HeadObject"  # type: ignore[arg-type]
    )
    s3_client = SimpleNamespace(head_object=mock.Mock(side_effect=exception))
    s3_resource = SimpleNamespace(get_client=lambda: s3_client)

    # pylint: disable=redundant-keyword-arg
    output = definitions.dtc_pricing_sr_and_employee(s3_resource=s3_resource)
    # pylint: enable=redundant-keyword-arg

    assert isinstance(output, dagster.SkipReason)
    assert output.skip_message == str(exception)
    s3_client.head_object.assert_called_once_with(
        Bucket=_constants.S3_BUCKET,
        Key=_constants.SR_AND_EMPLOYEE_S3_KEY,
    )
