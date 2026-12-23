"""Tests a delivery's identity and where its bytes live in S3."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import datetime
import io
import pathlib
import re
from unittest import mock

import pytest

import dagster
from sharkninja.common import constants
from sharkninja.vendor_email import _constants, _storage
from tests.unit.vendor_email import _helpers


class TestIdentity:
    """Tests the key every run, row and manifest entry carries."""

    def test_the_key_digests_message_and_attachment(self) -> None:
        """Vendors reuse one file name, so the ids are the identity. The
        digest is pinned: keys in S3 and the manifest must not change."""
        key = _storage.delivery_key("m", "a")
        assert key == "0ee1453f9e392c3b018cd3de3f27f3f9"
        assert (
            len(
                {
                    key,
                    _storage.delivery_key("m", "b"),
                    _storage.delivery_key("n", "a"),
                }
            )
            == 3
        )

    def test_the_run_key_names_the_feed_and_never_the_file(self) -> None:
        """One sensor serves every job, and run keys are per sensor."""
        delivery = _helpers.delivery()
        run_key = _storage.run_key("acme_pickslip", delivery.key)
        assert run_key == f"vm:acme_pickslip:{delivery.key}"
        assert run_key.rsplit(":", 1)[1] == delivery.key
        assert len(delivery.key) == 32

    def test_received_date_is_the_utc_date(self) -> None:
        """The partition is the UTC date, whatever the
        offset Graph or a tag carried."""
        late = datetime.datetime(2026, 10, 7, 23, 59, 59, tzinfo=_helpers.UTC)
        plus_one = datetime.timezone(datetime.timedelta(hours=1))
        early = datetime.datetime(2026, 10, 8, 0, 30, tzinfo=plus_one)
        assert _helpers.delivery(received_at=late).received_date == (
            "2026-10-07"
        )
        assert _helpers.delivery(received_at=early).received_date == (
            "2026-10-07"
        )


class TestRecords:
    """Tests the tags and the JSON record a delivery travels as."""

    def test_tags_round_trip(self) -> None:
        """A run reconstructs exactly what the sensor routed."""
        delivery = _helpers.delivery()
        assert (
            _storage.delivery_from_tags("acme_pickslip", delivery.to_tags())
            == delivery
        )

    def test_json_keeps_what_the_fetch_learned(self) -> None:
        """The digest and size exist only once the bytes are fetched."""
        delivery = _helpers.delivery(content_sha256="ab" * 32, size_bytes=10)
        assert _storage.delivery_from_json(delivery.to_json()) == delivery

    def test_missing_tags_fail_naming_them(self) -> None:
        """A hand-launched run must say what it lacks."""
        tags = _helpers.delivery().to_tags()
        del tags[_constants.ATTACHMENT_TAG]
        with pytest.raises(dagster.Failure, match="attachment_id"):
            _storage.delivery_from_tags("acme_pickslip", tags)

    def test_a_key_tag_that_disagrees_fails(self) -> None:
        """A hand-edited tag must not load under someone else's key."""
        tags = {
            **_helpers.delivery().to_tags(),
            _constants.DELIVERY_KEY_TAG: "0" * 32,
        }
        with pytest.raises(dagster.Failure, match="does not match"):
            _storage.delivery_from_tags("acme_pickslip", tags)

    def test_a_record_whose_key_is_not_its_ids_is_refused(self) -> None:
        """A record must not load under the key of another delivery."""
        record = _helpers.delivery(key="0" * 32).to_json()
        with pytest.raises(ValueError, match="does not match"):
            _storage.delivery_from_json(record)

    def test_a_sidecar_holding_another_delivery_is_refused(self) -> None:
        """A misplaced record must not load its delivery under this key."""
        other = _helpers.delivery(
            message_id="msg-2", key=_storage.delivery_key("msg-2", "att-1")
        )
        resource = mock.MagicMock()
        resource.get_client.return_value.get_object.return_value = {
            "Body": io.BytesIO(other.to_json().encode())
        }
        with pytest.raises(dagster.Failure, match="holds delivery"):
            _storage.read_sidecar(
                resource, _helpers.feed().raw_data_set_def, _helpers.delivery()
            )

    def test_a_sidecar_of_another_feed_is_refused(self) -> None:
        """The same ids recorded for another feed are not this delivery."""
        resource = mock.MagicMock()
        resource.get_client.return_value.get_object.return_value = {
            "Body": io.BytesIO(
                _helpers.delivery(feed_id="other").to_json().encode()
            )
        }
        with pytest.raises(dagster.Failure, match="of other"):
            _storage.read_sidecar(
                resource, _helpers.feed().raw_data_set_def, _helpers.delivery()
            )

    @pytest.mark.parametrize(
        ("name", "usable"),
        [
            ("Pick Slip.xlsx", True),
            (" report.csv ", True),
            ("", False),
            ("  ", False),
            ("..", False),
            ("a/..", False),
        ],
    )
    def test_a_name_with_no_file_name_gets_a_stable_stand_in(
        self, name: str, usable: bool
    ) -> None:
        """An unnamed attachment still lands, under the same name each tick."""
        landed = _storage.usable_name("att-1", name)
        if usable:
            assert landed == name
        else:
            assert landed == _storage.usable_name("att-1", "")
            assert re.fullmatch(r"unnamed-attachment-[0-9a-f]{16}", landed)
            assert landed != _storage.usable_name("att-2", "")

    def test_only_a_message_tag_makes_a_delivery_run(self) -> None:
        """Without it, a run replays its whole day."""
        assert _storage.is_tagged(_helpers.delivery().to_tags())
        assert not _storage.is_tagged({})


class TestLayout:
    """Tests the S3 keys of one delivery."""

    def test_object_names_are_pinned(self) -> None:
        """A replay finds landed objects only while the names do not change.
        The names come from SEKO's helpers, so a change there fails here."""
        delivery = _helpers.delivery()
        feed = _helpers.feed()
        prefix = f"2026-10-07/{delivery.key}/"
        assert str(
            _storage.raw_object(
                feed.raw_data_set_def, delivery
            ).path_relative_to_data_set
        ) == (f"{prefix}Pick_Slip_20261007-2ab7214c.xlsx")
        assert str(
            _storage.parsed_object(
                feed.data_set_def, delivery, 1, delivery.file_name
            ).path_relative_to_data_set
        ) == (f"{prefix}001-Pick_Slip_20261007-2ab7214c.csv.gz")

    def test_raw_record_and_parsed_objects_share_a_prefix(self) -> None:
        """Everything about a delivery sits under date and key."""
        feed = _helpers.feed()
        delivery = _helpers.delivery()
        prefix = f"{delivery.received_date}/{delivery.key}/"
        raw = _storage.raw_object(feed.raw_data_set_def, delivery)
        record = _storage.sidecar_object(feed.raw_data_set_def, delivery)
        parsed = _storage.parsed_object(
            feed.data_set_def, delivery, 0, delivery.file_name
        )
        assert str(raw.path_relative_to_data_set).startswith(prefix)
        assert str(record.path_relative_to_data_set) == (
            f"{prefix}{_storage.SIDECAR_NAME}"
        )
        assert str(parsed.path_relative_to_data_set).startswith(
            f"{prefix}000-"
        )
        assert str(parsed.path).endswith(".csv.gz")
        assert str(raw.path).startswith(str(feed.raw_data_set_def.path))

    @pytest.mark.parametrize(
        "name",
        [
            "../../etc/passwd",
            "O'Brien & Co\\(1)&14082026&060051777.xls",
            "  Réal Stock B2C.csv  ",
            "a/b/c.csv",
            "delivery.json",
            "a.x'y",
            "a.x y",
            "a.x\\y",
            "a.é",
        ],
    )
    def test_hostile_names_stay_inside_the_delivery_prefix(
        self, name: str
    ) -> None:
        """A sender-chosen name stays inside its prefix. It cannot replace
        the delivery record or carry a character unsafe in SQL."""
        delivery = _helpers.delivery(attachment_name=name)
        relative = str(
            _storage.raw_object(
                _helpers.feed().raw_data_set_def, delivery
            ).path_relative_to_data_set
        )
        prefix = f"{delivery.received_date}/{delivery.key}/"
        tail = relative.removeprefix(prefix)
        assert relative.startswith(prefix)
        assert re.fullmatch(r"[A-Za-z0-9._-]+", tail)
        assert ".." not in tail
        assert tail != _storage.SIDECAR_NAME


class TestS3:
    """Tests that objects go to and come from the Dagster bucket."""

    def test_the_uri_is_built_by_the_shared_builder(self) -> None:
        """The URI comes from the shared builder, with this domain's bucket."""
        object_def = _storage.raw_object(
            _helpers.feed().raw_data_set_def, _helpers.delivery()
        )
        with mock.patch.object(
            _storage._sftp_family, "s3_uri", return_value="s3://built"
        ) as builder:
            assert _storage.s3_uri(object_def) == "s3://built"
        builder.assert_called_once_with(object_def, constants.NEW_AWS_BUCKET)

    def test_uploads_go_to_the_dagster_bucket(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Uploads use the Dagster bucket, not the legacy or SFTP bucket."""
        resource = mock.MagicMock()
        path = tmp_path / "x"
        path.write_text("x", encoding="utf-8")
        object_def = _storage.raw_object(
            _helpers.feed().raw_data_set_def, _helpers.delivery()
        )
        _storage.upload(resource, object_def, path)
        resource.get_client.return_value.upload_file.assert_called_once_with(
            str(path), constants.NEW_AWS_BUCKET, str(object_def.path)
        )
        assert _storage.s3_uri(object_def) == (
            f"s3://{constants.NEW_AWS_BUCKET}/{object_def.path}"
        )

    def test_downloads_come_from_the_dagster_bucket(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A download reads the bucket that uploads write, into a new folder."""
        resource = mock.MagicMock()
        object_def = _storage.raw_object(
            _helpers.feed().raw_data_set_def, _helpers.delivery()
        )
        destination = tmp_path / "new" / "x.xlsx"
        assert _storage.download(resource, object_def, destination) == (
            destination
        )
        assert destination.parent.is_dir()
        client = resource.get_client.return_value
        client.download_file.assert_called_once_with(
            constants.NEW_AWS_BUCKET, str(object_def.path), str(destination)
        )

    def test_a_day_is_every_delivery_record_under_its_date(self) -> None:
        """A replay finds a day's deliveries without the mailbox."""
        feed = _helpers.feed()
        first = _helpers.delivery()
        second = _helpers.delivery(
            message_id="msg-2",
            key=_storage.delivery_key("msg-2", "att-1"),
            received_at=_helpers.RECEIVED_AT + datetime.timedelta(hours=2),
        )
        records = {
            str(_storage.sidecar_object(feed.raw_data_set_def, d).path): (
                d.to_json().encode()
            )
            for d in (second, first)
        }
        client = mock.MagicMock()
        client.get_paginator.return_value.paginate.return_value = [
            {
                "Contents": [{"Key": key} for key in records]
                + [{"Key": f"{feed.raw_data_set_def.path}/x/raw.xlsx"}]
            }
        ]
        client.get_object.side_effect = lambda **kwargs: {
            "Body": io.BytesIO(records[kwargs["Key"]])
        }
        resource = mock.MagicMock()
        resource.get_client.return_value = client
        assert _storage.day_deliveries(
            resource, feed.raw_data_set_def, "2026-10-07", feed.feed_id
        ) == _storage.DayListing([first, second], ())
        paginate = client.get_paginator.return_value.paginate
        assert paginate.call_args.kwargs["Prefix"] == (
            f"{feed.raw_data_set_def.path}/2026-10-07/"
        )

    def test_an_unreadable_record_is_named_not_raised(self) -> None:
        """A corrupt delivery.json does not block its day. A replay keeps
        its rows by the key of the folder that holds it."""
        feed = _helpers.feed()
        good = _helpers.delivery()
        good_key = str(
            _storage.sidecar_object(feed.raw_data_set_def, good).path
        )
        bad_key = f"{feed.raw_data_set_def.path}/2026-10-07/k9/delivery.json"
        records = {good_key: good.to_json().encode(), bad_key: b"{not json"}
        client = mock.MagicMock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": key} for key in records]}
        ]
        client.get_object.side_effect = lambda **kwargs: {
            "Body": io.BytesIO(records[kwargs["Key"]])
        }
        resource = mock.MagicMock()
        resource.get_client.return_value = client
        assert _storage.day_deliveries(
            resource, feed.raw_data_set_def, "2026-10-07", feed.feed_id
        ) == _storage.DayListing([good], ("k9",))

    def test_a_record_in_another_deliverys_folder_is_unreadable(self) -> None:
        """A replay keeps, by folder key, the rows of a misplaced record."""
        feed = _helpers.feed()
        misplaced = f"{feed.raw_data_set_def.path}/2026-10-07/k9/delivery.json"
        client = mock.MagicMock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": misplaced}]}
        ]
        client.get_object.return_value = {
            "Body": io.BytesIO(_helpers.delivery().to_json().encode())
        }
        resource = mock.MagicMock()
        resource.get_client.return_value = client
        assert _storage.day_deliveries(
            resource, feed.raw_data_set_def, "2026-10-07", feed.feed_id
        ) == _storage.DayListing([], ("k9",))

    def test_a_record_of_another_feed_is_unreadable(self) -> None:
        """A replay never loads another feed's delivery as its own."""
        feed = _helpers.feed()
        other = _helpers.delivery(feed_id="other_feed")
        key = str(_storage.sidecar_object(feed.raw_data_set_def, other).path)
        client = mock.MagicMock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": key}]}
        ]
        client.get_object.return_value = {
            "Body": io.BytesIO(other.to_json().encode())
        }
        resource = mock.MagicMock()
        resource.get_client.return_value = client
        listing = _storage.day_deliveries(
            resource, feed.raw_data_set_def, "2026-10-07", feed.feed_id
        )
        assert (listing.deliveries, len(listing.unreadable)) == ([], 1)
