"""Builders shared by the vendor_email tests."""

import datetime
from typing import Any, Final

from sharkninja.vendor_email import (
    _feeds,
    _graph,
    _matching,
    _storage,
    catalog,
)

UTC: Final = datetime.timezone.utc
ALIAS: Final = "smarketing+acme@sharkninja.com"
SENDER: Final = "reports@acme.example"
RECEIVED_AT: Final = datetime.datetime(2026, 10, 7, 10, 33, 44, tzinfo=UTC)


def feed(**overrides: Any) -> _feeds.Feed:
    """A valid feed, changed only where a test needs it."""
    base = _feeds.Feed(
        feed_id="acme_pickslip",
        vendor="Acme",
        description="pick slips",
        aliases=(ALIAS,),
        senders=("@acme.example",),
        attachment_globs=("pick slip_*.xlsx",),
        file_format="xlsx",
        columns=(
            _feeds.Column("pickslip"),
            _feeds.Column("units", "NUMBER(38,0)"),
        ),
        max_hours_stale=6,
        cadence="every two hours",
    )
    return base._replace(**overrides)


def attachment(
    name: str = "Pick Slip_20261007.xlsx",
    identifier: str = "att-1",
    **overrides: Any,
) -> _graph.Attachment:
    """One file attachment as Graph describes it."""
    base = _graph.Attachment(
        identifier=identifier,
        name=name,
        size=2048,
        content_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        is_inline=False,
        odata_type=_graph.FILE_ATTACHMENT,
    )
    return base._replace(**overrides)


def message(
    *attachments: _graph.Attachment,
    identifier: str = "msg-1",
    sender: str = SENDER,
    recipients: tuple[str, ...] = (ALIAS,),
    received_at: datetime.datetime = RECEIVED_AT,
    authentication_failed: bool = False,
) -> _graph.Message:
    """One message as Graph describes it."""
    return _graph.Message(
        identifier=identifier,
        internet_message_id=f"<{identifier}@acme.example>",
        received_at=received_at,
        modified_at=received_at,
        subject="Pick slips",
        sender=sender,
        recipients=recipients,
        attachments=attachments or (attachment(),),
        authentication_failed=authentication_failed,
    )


def delivery(**overrides: Any) -> _storage.Delivery:
    """One routed delivery of the default message and attachment."""
    base = _storage.Delivery(
        feed_id="acme_pickslip",
        key=_storage.delivery_key("msg-1", "att-1"),
        message_id="msg-1",
        internet_message_id="<msg-1@acme.example>",
        attachment_id="att-1",
        attachment_name="Pick Slip_20261007.xlsx",
        sender=SENDER,
        alias=ALIAS,
        received_at=RECEIVED_AT,
    )
    return base._replace(**overrides)


def decide(
    sender: str,
    recipients: tuple[str, ...],
    name: str,
    **overrides: Any,
) -> _matching.Decision:
    """How the live catalog routes one attachment of one message."""
    mail = message(
        attachment(name, **overrides), sender=sender, recipients=recipients
    )
    return _matching.decide(mail, mail.attachments[0], catalog.FEEDS)
