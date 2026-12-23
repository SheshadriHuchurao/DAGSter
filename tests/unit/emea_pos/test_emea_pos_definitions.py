"""Unit tests for `sharkninja.emea_pos.definitions`."""

import datetime
from unittest import mock

import paramiko
import pytest

import dagster
from sharkninja.emea_pos import _constants, definitions

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def _make_sftp_attr(
    filename: str, st_mtime: int | None
) -> paramiko.SFTPAttributes:
    """SFTP file attributes for tests."""
    attr = paramiko.SFTPAttributes()
    attr.filename = filename
    attr.st_mtime = st_mtime
    return attr


def _make_sftp_resource(
    present: list[paramiko.SFTPAttributes],
    archived: list[paramiko.SFTPAttributes] | None = None,
) -> mock.Mock:
    """An SFTP resource listing the given drop and archive directory files."""
    resource = mock.Mock()

    def listdir_attr(path: str) -> list[paramiko.SFTPAttributes]:
        if path == str(_constants.ARCHIVE_SFTP_DIRECTORY):
            return archived or []
        return present

    resource.get_client.return_value.listdir_attr.side_effect = listdir_attr
    return resource


def _saturday_mtime(hour: int) -> int:
    """A modification time on Saturday 2024-01-06 at the given hour."""
    return int(
        datetime.datetime(
            2024, 1, 6, hour, 0, tzinfo=_constants.TIME_ZONE
        ).timestamp()
    )


def test_emea_pos_sensor_emits_run_requests_for_filtered_files() -> None:
    """Sensor output containing run requests for desired company files."""
    regular_file = _make_sftp_attr(filename="41114_jlp.edi", st_mtime=None)
    currys_first_saturday = _make_sftp_attr(
        filename="41109_currys_1.edi",
        st_mtime=int(
            datetime.datetime(
                2024, 1, 6, 10, 0, tzinfo=datetime.UTC
            ).timestamp()
        ),
    )
    currys_second_saturday = _make_sftp_attr(
        filename="41109_currys_2.edi",
        st_mtime=int(
            datetime.datetime(
                2024, 1, 6, 12, 0, tzinfo=datetime.UTC
            ).timestamp()
        ),
    )
    ignored_company = _make_sftp_attr(
        filename="99999_other.edi", st_mtime=None
    )

    sftp_resource = _make_sftp_resource(
        [
            regular_file,
            currys_first_saturday,
            currys_second_saturday,
            ignored_company,
        ]
    )
    context = dagster.build_sensor_context(
        resources={"emea_pos_sftp_resource": sftp_resource}
    )

    result = definitions.emea_pos_sensor(context)

    assert isinstance(result, dagster.SensorResult)
    assert result.run_requests
    assert [request.partition_key for request in result.run_requests] == [
        "41114_jlp.edi",
        "41109_currys_1.edi",
    ]
    assert [request.run_key for request in result.run_requests] == [
        "41114_jlp.edi",
        "41109_currys_1.edi",
    ]

    assert result.dynamic_partitions_requests
    assert len(result.dynamic_partitions_requests) == 1
    partition_keys = result.dynamic_partitions_requests[0].partition_keys
    assert partition_keys == ["41114_jlp.edi", "41109_currys_1.edi"]


def test_filter_by_company_returns_only_expected_prefixes() -> None:
    """Filtered attributes containing only known company file prefixes."""
    file_attributes = [
        _make_sftp_attr(filename="41109_currys.edi", st_mtime=None),
        _make_sftp_attr(filename="41114_jlp.edi", st_mtime=None),
        _make_sftp_attr(filename="41261_expert.edi", st_mtime=None),
        _make_sftp_attr(filename="12345_unknown.edi", st_mtime=None),
    ]

    filtered = definitions._filter_by_company(file_attributes)

    assert [attr.filename for attr in filtered] == [
        "41109_currys.edi",
        "41114_jlp.edi",
        "41261_expert.edi",
    ]


def test_filter_out_second_currys_saturday_retains_expert_saturdays() -> None:
    """Retained file list keeping every same-day Expert SA Saturday file."""
    logger = mock.Mock()
    file_attributes = [
        _make_sftp_attr(
            filename="41261_first.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 6, 18, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
        _make_sftp_attr(
            filename="41261_second.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 6, 20, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
    ]

    retained = definitions._filter_out_second_currys_saturday(
        logger,
        file_attributes,
        [],
    )

    assert retained == ["41261_first.edi", "41261_second.edi"]
    logger.info.assert_not_called()


def test_filter_out_second_currys_saturday_skips_duplicate_saturday() -> None:
    """Retained file list excluding the second same-day Currys Saturday file."""
    logger = mock.Mock()
    file_attributes = [
        _make_sftp_attr(
            filename="41109_first.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 6, 18, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
        _make_sftp_attr(
            filename="41109_second.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 6, 20, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
        _make_sftp_attr(
            filename="41109_sunday.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 7, 10, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
        _make_sftp_attr(
            filename="41114_jlp.edi",
            st_mtime=int(
                datetime.datetime(
                    2024, 1, 8, 0, 0, tzinfo=_constants.TIME_ZONE
                ).timestamp()
            ),
        ),
    ]

    retained = definitions._filter_out_second_currys_saturday(
        logger,
        file_attributes,
        [],
    )

    assert retained == [
        "41109_first.edi",
        "41109_sunday.edi",
        "41114_jlp.edi",
    ]
    logger.info.assert_called_once()


def test_filter_out_second_currys_saturday_honors_archived_file() -> None:
    """Retained file list excluding a Currys file whose Saturday is archived.

    Regression test for the interaction between archiving and this rule. Once
    the retained file has been moved to the archive, the file this rule
    skipped is the only one left for that Saturday, so a rule reading the drop
    directory alone would ingest the duplicate it had just rejected.
    """
    logger = mock.Mock()
    remaining_duplicate = _make_sftp_attr(
        filename="41109_second.edi", st_mtime=_saturday_mtime(20)
    )
    already_archived = _make_sftp_attr(
        filename="41109_first.edi", st_mtime=_saturday_mtime(18)
    )

    retained = definitions._filter_out_second_currys_saturday(
        logger,
        [remaining_duplicate],
        [already_archived],
    )

    assert retained == []
    logger.info.assert_called_once()


def test_filter_out_second_currys_saturday_keeps_file_without_mtime() -> None:
    """Retained file list keeping a Currys file that has no modification time.

    A missing timestamp must not stop the tick, for that would hold up every
    retailer's files, and it must not silently discard the delivery.
    """
    logger = mock.Mock()
    file_attributes = [_make_sftp_attr(filename="41109.edi", st_mtime=None)]

    retained = definitions._filter_out_second_currys_saturday(
        logger,
        file_attributes,
        [],
    )

    assert retained == ["41109.edi"]
    logger.warning.assert_called_once()


def test_sensor_skips_currys_duplicate_of_an_archived_saturday() -> None:
    """Sensor output omitting a Currys file whose Saturday is archived."""
    sftp_resource = _make_sftp_resource(
        present=[
            _make_sftp_attr(
                filename="41109_second.edi", st_mtime=_saturday_mtime(20)
            )
        ],
        archived=[
            _make_sftp_attr(
                filename="41109_first.edi", st_mtime=_saturday_mtime(18)
            )
        ],
    )
    context = dagster.build_sensor_context(
        resources={"emea_pos_sftp_resource": sftp_resource}
    )

    result = definitions.emea_pos_sensor(context)

    assert isinstance(result, dagster.SensorResult)
    assert not result.run_requests


def test_claimed_currys_saturdays_ignores_other_archived_files() -> None:
    """Claimed Saturdays taken only from archived Currys files with a time.

    Another retailer's Saturday delivery must not claim the Currys slot, and
    an archived file whose timestamp is missing says nothing about which
    Saturday it belongs to. Nor may anything that is not an `.edi` file: the
    drop directory is filtered to that suffix before this rule sees it, so an
    archived log or partial file carrying the prefix would otherwise claim a
    Saturday and skip a real delivery.
    """
    archived = [
        _make_sftp_attr(
            filename="41109_currys.edi", st_mtime=_saturday_mtime(18)
        ),
        _make_sftp_attr(filename="41114_jlp.edi", st_mtime=_saturday_mtime(9)),
        _make_sftp_attr(filename="41109_no_time.edi", st_mtime=None),
        _make_sftp_attr(
            filename="41109_currys.edi.tmp", st_mtime=_saturday_mtime(11)
        ),
        _make_sftp_attr(
            filename="41109_transfer.log", st_mtime=_saturday_mtime(12)
        ),
    ]

    claimed = definitions._claimed_currys_saturdays(archived)

    assert claimed == {datetime.date(2024, 1, 6)}


def test_sensor_fails_when_the_archive_cannot_be_read() -> None:
    """A raised error, rather than a tick that proceeds without the archive.

    A run key is spent whatever a run's outcome, so a file requested while
    the archive is unreadable would upload to S3, fail to archive, and never
    be requested again. An unreadable archive also empties the set of claimed
    Saturdays, which would admit a Currys duplicate. Failing the tick
    requests nothing and leaves every file to be picked up later.
    """
    error = OSError("No such file")
    sftp_resource = mock.Mock()

    def listdir_attr(path: str) -> list[paramiko.SFTPAttributes]:
        if path == str(_constants.ARCHIVE_SFTP_DIRECTORY):
            raise error
        return [_make_sftp_attr(filename="41114_jlp.edi", st_mtime=None)]

    sftp_resource.get_client.return_value.listdir_attr.side_effect = (
        listdir_attr
    )
    context = dagster.build_sensor_context(
        resources={"emea_pos_sftp_resource": sftp_resource}
    )

    with pytest.raises(OSError) as exc_info:
        definitions.emea_pos_sensor(context)

    assert exc_info.value is error
