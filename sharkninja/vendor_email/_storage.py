"""A delivery's identity, and where its bytes live in S3.

The key digests the message and attachment ids: vendors reuse one name."""

import dataclasses
import datetime
import hashlib
import json
import pathlib
from collections.abc import Mapping
from typing import Final, NamedTuple

from dagster_aws import s3

import dagster
from sharkninja.common import division
from sharkninja.common import s3 as sn_s3
from sharkninja.common import utils
from sharkninja.seko.assets import _common as seko_common
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.vendor_email import _constants, _snowflake

SIDECAR_NAME: Final = "delivery.json"
QUARANTINE_DATA_SET: Final = division.PartitionedDataSetDef(
    domain_name=_constants.DOMAIN, raw_data_set_name="quarantine"
)

# Tells a reader that the sender gave no usable name; a digest follows.
_UNNAMED_STAND_IN: Final = "unnamed-attachment-"
_REQUIRED_TAGS: Final = (
    _constants.MESSAGE_TAG,
    _constants.ATTACHMENT_TAG,
    _constants.ATTACHMENT_NAME_TAG,
    _constants.RECEIVED_AT_TAG,
)


class Delivery(NamedTuple):
    """One attachment of one message, routed to one feed."""

    # The feed, or `quarantine`.
    feed_id: str
    # `delivery_key`: the replace scope and the manifest key.
    key: str
    # Graph's immutable message identifier.
    message_id: str
    # The RFC 5322 `Message-ID`.
    internet_message_id: str
    # Graph's attachment identifier.
    attachment_id: str
    # The name as sent.
    attachment_name: str
    # The From address.
    sender: str
    # The plus-alias that routed it.
    alias: str
    # When the mailbox received it.
    received_at: datetime.datetime
    # The digest of the fetched bytes, once fetched.
    content_sha256: str = ""
    # The fetched size, once fetched.
    size_bytes: int = 0

    @property
    def received_date(self) -> str:
        """The UTC date received, which is the run's partition key."""
        return (
            self.received_at.astimezone(datetime.timezone.utc)
            .date()
            .isoformat()
        )

    @property
    def file_name(self) -> str:
        """The name as sent, without surrounding whitespace."""
        return self.attachment_name.strip()

    def to_tags(self) -> dict[str, str]:
        """The run tags that let a run rebuild this delivery."""
        return {
            _constants.MESSAGE_TAG: self.message_id,
            _constants.INTERNET_MESSAGE_TAG: self.internet_message_id,
            _constants.ATTACHMENT_TAG: self.attachment_id,
            _constants.ATTACHMENT_NAME_TAG: self.attachment_name,
            _constants.SENDER_TAG: self.sender,
            _constants.ALIAS_TAG: self.alias,
            _constants.RECEIVED_AT_TAG: self.received_at.isoformat(),
            _constants.DELIVERY_KEY_TAG: self.key,
        }

    def to_json(self) -> str:
        """The delivery record written beside the raw attachment."""
        record = {
            **self._asdict(),
            "received_at": self.received_at.isoformat(),
        }
        return json.dumps(record, sort_keys=True)


class DayListing(NamedTuple):
    """Every delivery record landed under one received date."""

    # The records that could be read, oldest first.
    deliveries: list[Delivery]
    # The folder key of each record that could not be read.
    unreadable: tuple[str, ...]


@dataclasses.dataclass(frozen=True, kw_only=True)
class ObjectDef(division.PartitionDef):
    """One object of a data set, at a relative path built here."""

    # The object's path below the data set's path.
    relative: str

    def __post_init__(self) -> None:
        """Sets the object's paths."""
        tail = pathlib.Path(self.relative)
        object.__setattr__(self, "path", self.data_set_def.path / tail)
        object.__setattr__(self, "path_relative_to_data_set", tail)


def delivery_key(message_id: str, attachment_id: str) -> str:
    """The identity of one delivered file."""
    # Every stored key includes the trailing `|`, so it must stay.
    text = f"{message_id}|{attachment_id}|"
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def usable_name(attachment_id: str, name: str) -> str:
    """The name an attachment is landed under: the name as sent, or, if
    that has no file name, a stand-in from the attachment id."""
    if pathlib.PurePosixPath(name.strip()).name not in ("", ".."):
        return name
    digest = hashlib.sha256(attachment_id.encode("utf-8")).hexdigest()
    return f"{_UNNAMED_STAND_IN}{digest[:16]}"


def run_key(feed_id: str, key: str) -> str:
    """The sensor's run key for a delivery, namespaced by feed because
    run keys are unique per sensor rather than per job."""
    return f"vm:{feed_id}:{key}"


def is_tagged(tags: Mapping[str, str]) -> bool:
    """Whether a run is for one delivery rather than a whole day."""
    return bool(tags.get(_constants.MESSAGE_TAG))


def delivery_from_tags(feed_id: str, tags: Mapping[str, str]) -> Delivery:
    """The delivery a run's tags describe.

    Raises:
        dagster.Failure: A tag is missing, or the key tag is not of the ids.
    """
    missing = [tag for tag in _REQUIRED_TAGS if not tags.get(tag)]
    if missing:
        raise dagster.Failure(
            f"Run tags {missing} are missing. The vendor mail sensor sets "
            "them; a hand-launched delivery run must copy them from the "
            "sensor's or the quarantine run's tags."
        )
    message_id = tags[_constants.MESSAGE_TAG]
    attachment_id = tags[_constants.ATTACHMENT_TAG]
    key = delivery_key(message_id, attachment_id)
    if tags.get(_constants.DELIVERY_KEY_TAG, key) != key:
        raise dagster.Failure(
            f"Tag {_constants.DELIVERY_KEY_TAG} does not match the message "
            "and attachment tags; the run would load under another "
            "delivery's key."
        )
    return Delivery(
        feed_id=feed_id,
        key=key,
        message_id=message_id,
        internet_message_id=tags.get(_constants.INTERNET_MESSAGE_TAG, ""),
        attachment_id=attachment_id,
        attachment_name=tags[_constants.ATTACHMENT_NAME_TAG],
        sender=tags.get(_constants.SENDER_TAG, ""),
        alias=tags.get(_constants.ALIAS_TAG, ""),
        received_at=_utc(tags[_constants.RECEIVED_AT_TAG]),
    )


def delivery_from_json(text: str) -> Delivery:
    """The delivery a stored record describes.

    Raises:
        ValueError: The key is not the digest of the record's ids.
    """
    record = json.loads(text)
    record["received_at"] = _utc(record["received_at"])
    delivery = Delivery(**record)
    if delivery.key != delivery_key(
        delivery.message_id, delivery.attachment_id
    ):
        raise ValueError(f"Record key {delivery.key} does not match its ids.")
    return delivery


def raw_object(
    data_set_def: division.PartitionedDataSetDef, delivery: Delivery
) -> ObjectDef:
    """Where the untouched attachment lives, under a safe name.

    `file_name_for` adds a digest, so two names that reduce alike differ."""
    return ObjectDef(
        data_set_def=data_set_def,
        relative=(
            f"{_prefix(delivery)}"
            f"{_safe_segment(seko_common.file_name_for(delivery.file_name))}"
        ),
    )


def sidecar_object(
    data_set_def: division.PartitionedDataSetDef, delivery: Delivery
) -> ObjectDef:
    """Where the delivery record lives, beside its attachment."""
    return ObjectDef(
        data_set_def=data_set_def,
        relative=f"{_prefix(delivery)}{SIDECAR_NAME}",
    )


def parsed_object(
    data_set_def: division.PartitionedDataSetDef,
    delivery: Delivery,
    index: int,
    file_name: str,
) -> ObjectDef:
    """Where one parsed file of a delivery lives, numbered per file."""
    stem = seko_common.safe_stem(file_name)
    return ObjectDef(
        data_set_def=data_set_def,
        relative=(
            f"{_prefix(delivery)}{index:03d}-{stem}{division.COMPRESSED_CSV}"
        ),
    )


def s3_uri(object_def: division.PartitionDef) -> str:
    """An object's `s3://` URI in the Dagster bucket."""
    return _sftp_family.s3_uri(object_def, _snowflake.Client.bucket)


def upload(
    s3_resource: s3.S3Resource,
    object_def: division.PartitionDef,
    path: pathlib.Path,
) -> None:
    """Uploads a local file to the Dagster bucket."""
    utils.upload_file_to_s3(
        s3_resource, object_def, path, bucket=_snowflake.Client.bucket
    )


def download(
    s3_resource: s3.S3Resource,
    object_def: division.PartitionDef,
    destination: pathlib.Path,
) -> pathlib.Path:
    """Downloads an object from the Dagster bucket to a local file."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    s3_resource.get_client().download_file(
        _snowflake.Client.bucket, str(object_def.path), str(destination)
    )
    return destination


def read_sidecar(
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    delivery: Delivery,
) -> Delivery:
    """A delivery as its fetch recorded it, digest and size included.

    Raises:
        dagster.Failure: Without retries, when the record is another's.
    """
    body = sn_s3.download_s3_bytes(
        s3_resource.get_client(),
        _snowflake.Client.bucket,
        str(sidecar_object(data_set_def, delivery).path),
    )
    stored = delivery_from_json(body.decode("utf-8"))
    if (stored.key, stored.feed_id) != (delivery.key, delivery.feed_id):
        raise dagster.Failure(
            f"The record for delivery {delivery.key} of {delivery.feed_id} "
            f"holds delivery {stored.key} of {stored.feed_id}. Nothing was "
            "loaded.",
            allow_retries=False,
        )
    return stored


def day_deliveries(
    s3_resource: s3.S3Resource,
    data_set_def: division.PartitionedDataSetDef,
    date: str,
    feed_id: str,
) -> DayListing:
    """The feed's deliveries landed on one received date, oldest first,
    and the key of each record that is unreadable or not its own."""
    client = s3_resource.get_client()
    pages = client.get_paginator("list_objects_v2").paginate(
        Bucket=_snowflake.Client.bucket, Prefix=f"{data_set_def.path}/{date}/"
    )
    keys = [
        entry["Key"]
        for page in pages
        for entry in page.get("Contents", [])
        if entry["Key"].endswith(f"/{SIDECAR_NAME}")
    ]
    deliveries: list[Delivery] = []
    unreadable: list[str] = []
    for key in keys:
        body = sn_s3.download_s3_bytes(client, _snowflake.Client.bucket, key)
        try:
            delivery = delivery_from_json(body.decode("utf-8"))
            if key != str(sidecar_object(data_set_def, delivery).path):
                raise ValueError(f"{key} holds another delivery's record.")
            if delivery.feed_id != feed_id:
                raise ValueError(f"{key} holds {delivery.feed_id}'s record.")
            deliveries.append(delivery)
        except (ValueError, TypeError, KeyError, AttributeError):
            unreadable.append(pathlib.PurePosixPath(key).parent.name)
    return DayListing(
        sorted(deliveries, key=lambda delivery: delivery.received_at),
        tuple(unreadable),
    )


def _safe_segment(name: str) -> str:
    """A key segment with only characters safe in a key or a literal.

    SEKO's reduction keeps the suffix as sent, so the suffix is reduced too."""
    return _constants.UNSAFE_KEY_CHARS.sub("_", name)


def _prefix(delivery: Delivery) -> str:
    """The relative directory every object of a delivery shares."""
    return f"{delivery.received_date}/{delivery.key}/"


def _utc(text: str) -> datetime.datetime:
    """An ISO timestamp as an aware UTC datetime. A naive one is UTC."""
    moment = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    return moment.astimezone(datetime.timezone.utc)
