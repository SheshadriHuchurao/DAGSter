"""Tests what a feed's table step holds on disk and in memory until its
load: a day replay stages every delivery first."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import pathlib
from typing import Final
from unittest import mock

import pytest

import dagster
from sharkninja.vendor_email.assets import _factory
from tests.unit.vendor_email import _helpers

_FEED: Final = _helpers.feed()
_DELIVERY: Final = _helpers.delivery(attachment_name="Pick Slip_1.csv")


class TestStaging:
    """Tests what a day replay holds until its load."""

    @staticmethod
    def _download(
        _s3: object, _object_def: object, destination: pathlib.Path
    ) -> pathlib.Path:
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(b"Pick Slip\nA\n")
        return destination

    def test_the_raw_file_is_removed_even_when_parsing_refuses_it(
        self, tmp_path: pathlib.Path
    ) -> None:
        """S3 keeps the attachment, so the local copy goes after parsing."""
        with (
            mock.patch.object(
                _factory._storage, "download", side_effect=self._download
            ),
            mock.patch.object(
                _factory._parsing,
                "parse_delivery",
                side_effect=_factory._parsing.reject("bad"),
            ),
            pytest.raises(dagster.Failure, match="bad"),
        ):
            _factory._stage_delivery(
                mock.MagicMock(), _FEED, _DELIVERY, mock.MagicMock(), tmp_path
            )
        assert not (tmp_path / "attachment").exists()

    def test_a_refusal_is_kept_without_its_traceback(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The caught failure's traceback holds the parser's frames."""
        original = _raised(_factory._parsing.reject("missing header"))
        with mock.patch.object(
            _factory, "_stage_delivery", side_effect=original
        ):
            staged = _factory.stage(
                mock.MagicMock(),
                _FEED,
                [_DELIVERY],
                mock.MagicMock(),
                tmp_path,
            )
        ((delivery, kept),) = staged.rejected
        assert delivery == _DELIVERY
        assert kept is not original and kept.__traceback__ is None
        assert (kept.description, kept.allow_retries) == (
            "missing header",
            False,
        )


def _raised(failure: dagster.Failure) -> dagster.Failure:
    """The failure once raised and caught, so it carries a traceback."""
    with pytest.raises(dagster.Failure) as raised:
        raise failure
    return raised.value
