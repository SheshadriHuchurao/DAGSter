"""Graph clients for the vendor mailbox, built on SEKO's client.

`MailReader` only reads. `MailMover` adds a permanent delete."""

import datetime
import functools
import logging
import re
import time
import urllib.parse
from collections.abc import Callable
from typing import Any, Final, NamedTuple, Optional

import requests

import dagster
from sharkninja.seko import _constants as seko_constants
from sharkninja.seko import email
from sharkninja.vendor_email import _constants

_GRAPH_ROOT: Final = "https://graph.microsoft.com/v1.0"
_MESSAGE_FIELDS: Final = (
    "id,internetMessageId,receivedDateTime,lastModifiedDateTime,subject,"
    "from,toRecipients,ccRecipients,internetMessageHeaders,parentFolderId,"
    "changeKey"
)
_INBOX: Final = "mailFolders('inbox')"
_FOLDER_FIELDS: Final = "id,displayName,childFolderCount"
_FOLDER_PAGE_SIZE: Final = 100
_AUTHENTICATION_HEADER: Final = "authentication-results"
# Exchange's verdict that the From address is spoofed. Only `fail` counts:
# Exchange delivers vendor mail that fails DMARC under `p=none`.
_COMPAUTH_FAIL: Final = re.compile(r"\bcompauth=fail\b", re.IGNORECASE)
# `@odata.type` is returned for every attachment without being selected.
_ATTACHMENT_FIELDS: Final = "id,name,size,contentType,isInline"
FILE_ATTACHMENT: Final = "#microsoft.graph.fileAttachment"
# The longest a delete waits on one `Retry-After`, so a mistaken header
# cannot stall the cleanup for hours.
_MAX_RETRY_WAIT_SECONDS: Final = 300
# Reads of a crowded second before the next listing starts there instead.
_SETTLE_READS: Final = 3


class TokenRenewalError(Exception):
    """Microsoft Graph did not issue a new token during a run.

    SEKO raises `dagster.Failure`, which a fetch reads as permanent.
    A fetch retries this error."""


class Attachment(NamedTuple):
    """One attachment of a message."""

    # Graph's immutable attachment identifier.
    identifier: str
    # The name as sent, untrimmed.
    name: str
    # The size Graph reports, in bytes.
    size: int
    # The MIME type, lower-cased.
    content_type: str
    # Whether it is embedded in the body, e.g. a logo.
    is_inline: bool
    # Graph's kind; only file attachments carry bytes.
    odata_type: str

    @property
    def clean_name(self) -> str:
        """The name without the stray whitespace senders add."""
        return self.name.strip()

    @property
    def is_file(self) -> bool:
        """Whether this is a file rather than an attached message."""
        return self.odata_type == FILE_ATTACHMENT


class Message(NamedTuple):
    """One message in the vendor mailbox."""

    # Graph's immutable identifier, which survives moves.
    identifier: str
    # The RFC 5322 `Message-ID`, the same everywhere.
    internet_message_id: str
    # When the mailbox received it, in UTC.
    received_at: datetime.datetime
    # When it last changed (a move too), in UTC.
    modified_at: datetime.datetime
    # The subject line, for logging.
    subject: str
    # The From address, lower-cased.
    sender: str
    # Every To and Cc address, lower-cased.
    recipients: tuple[str, ...]
    # Every attachment, inline ones included.
    attachments: tuple[Attachment, ...]
    # Whether Exchange said `compauth=fail`.
    authentication_failed: bool = False


class Page(NamedTuple):
    """One capped listing, and whether mail is left beyond it."""

    messages: tuple[Message, ...]
    truncated: bool
    # The earliest second whose reads never agreed, so the next listing
    # starts there. None: every second was read in full.
    unsettled: Optional[datetime.datetime] = None


class MailReader(email.Resource):
    """A read-only Graph client for the vendor mailbox: every call is a
    GET, and Graph does not mark mail read on retrieval."""

    def list_deliveries(
        self,
        modified_since: datetime.datetime,
        logger: logging.Logger,
        limit: int = _constants.MAX_MESSAGES_PER_TICK,
    ) -> Page:
        """Inbox-tree messages changed at or after a moment, oldest first.

        Stops at `limit` or the time budget, but only after the start
        second. A second left unchecked is returned as unsettled."""
        stamp = _stamp(modified_since)
        deadline = time.monotonic() + _constants.LISTING_BUDGET_SECONDS
        folders = self.inbox_folder_ids(logger)
        # Graph requires the `$orderby` property to lead the `$filter`.
        in_folders = " or ".join(
            f"parentFolderId eq {_odata_string(folder)}" for folder in folders
        )

        # By identifier, so a message read twice is kept once.
        found: dict[str, Message] = {}
        read = functools.partial(
            self._read_page,
            allowed=frozenset(folders),
            found=found,
            logger=logger,
        )
        page_since = stamp
        offset_paged: set[str] = set()
        url: Optional[str] = self._listing(stamp, in_folders)
        while url and (
            (len(found) < limit and time.monotonic() < deadline)
            or (
                bool(found)
                and _stamp(list(found.values())[-1].modified_at) == stamp
            )
        ):
            url, last, _ = read(url)
            last = last or page_since
            # Graph pages by offset, which skips a message when an earlier
            # one changes. So a page starts at the last change read instead.
            if url and last != page_since:
                page_since, url = last, self._listing(last, in_folders)
            elif url:
                offset_paged.add(last)
        # A second left unchecked when the budget is spent is listed again.
        unsettled = [
            second
            for second in sorted(offset_paged)
            if time.monotonic() >= deadline
            or not self._settled(second, in_folders, read)
        ]
        logger.info(
            "Listed %d message(s) changed on or after %s%s",
            len(found),
            stamp,
            "; more are waiting" if url else "",
        )
        return Page(
            tuple(sorted(found.values(), key=lambda m: m.modified_at)),
            truncated=bool(url),
            unsettled=_moment(unsettled[0]) if unsettled else None,
        )

    def inbox_folder_ids(self, logger: logging.Logger) -> tuple[str, ...]:
        """The Inbox's identifier, then every folder under it at any
        depth, reading every page of each folder's children."""
        inbox = self._get_json(
            f"{self._mailbox_url()}/{_INBOX}?$select=id", logger
        )
        found = [str(inbox["id"])]
        pending = [found[0]]
        query = urllib.parse.urlencode(
            {"$select": _FOLDER_FIELDS, "$top": _FOLDER_PAGE_SIZE}
        )
        while pending:
            parent = urllib.parse.quote(pending.pop(), safe="")
            url: Optional[str] = (
                f"{self._mailbox_url()}/mailFolders/{parent}/childFolders"
                f"?{query}"
            )
            while url:
                payload = self._get_json(url, logger)
                for folder in payload["value"]:
                    found.append(str(folder["id"]))
                    if int(folder.get("childFolderCount") or 0):
                        pending.append(str(folder["id"]))
                url = payload.get("@odata.nextLink")
        logger.info(
            "Reading the Inbox and %d folder(s) under it", len(found) - 1
        )
        return tuple(found)

    def list_attachments(
        self, message_identifier: str, logger: logging.Logger
    ) -> tuple[Attachment, ...]:
        """Every attachment a message carries now, metadata only."""
        query = urllib.parse.urlencode({"$select": _ATTACHMENT_FIELDS})
        url: Optional[str] = (
            f"{self._message_url(message_identifier)}/attachments?{query}"
        )
        attachments: list[Attachment] = []
        # Every page is read: routing must see every attachment.
        while url:
            payload = self._get_json(url, logger)
            attachments.extend(
                _to_attachment(item) for item in payload["value"]
            )
            url = payload.get("@odata.nextLink")
        return tuple(attachments)

    def attachment_size(
        self,
        message_identifier: str,
        attachment_identifier: str,
        logger: logging.Logger,
    ) -> int:
        """The size Graph reports for one attachment, in bytes. 0 for an
        attached message, whose `size` is not its MIME length."""
        quoted = urllib.parse.quote(attachment_identifier, safe="")
        query = urllib.parse.urlencode({"$select": "size"})
        url = (
            f"{self._message_url(message_identifier)}/attachments/"
            f"{quoted}?{query}"
        )
        payload = self._get_json(url, logger)
        if (payload.get("@odata.type") or FILE_ATTACHMENT) != FILE_ATTACHMENT:
            return 0
        return int(payload.get("size") or 0)

    def _read_page(
        self,
        url: str,
        allowed: frozenset[str],
        found: dict[str, Message],
        logger: logging.Logger,
    ) -> tuple[Optional[str], Optional[str], tuple[str, ...]]:
        """Adds a listing page's unread Inbox-tree messages. Returns the
        next page's URL, its last change's second and each message's
        identifier and version."""
        payload = self._get_json(url, logger)
        items = payload["value"]
        for item in items:
            # Checked again here, so that mail outside the Inbox can never
            # route even if the filter were ignored.
            if item.get("parentFolderId") in allowed:
                # Listed oldest first, so a message read again is a newer
                # version, kept in place of the old one and placed last.
                found.pop(item["id"], None)
                found[item["id"]] = self._whole(
                    _to_message(item), item, logger
                )
        last = (
            _stamp(_moment(items[-1]["lastModifiedDateTime"]))
            if items
            else None
        )
        return (
            payload.get("@odata.nextLink"),
            last,
            # A change within the second keeps the time but not the key.
            tuple(
                f"{item['id']}@{item.get('changeKey', '')}" for item in items
            ),
        )

    def _settled(
        self,
        second: str,
        in_folders: str,
        read: Callable[
            [str], tuple[Optional[str], Optional[str], tuple[str, ...]]
        ],
    ) -> bool:
        """Whether two reads of one second in a row list the same message
        versions. Offset paging is all one second allows."""
        previous: Optional[frozenset[str]] = None
        for _ in range(_SETTLE_READS):
            listed: set[str] = set()
            url: Optional[str] = self._listing(second, in_folders, second)
            while url:
                url, _, identifiers = read(url)
                listed.update(identifiers)
            if listed == previous:
                return True
            previous = frozenset(listed)
        return False

    def _listing(
        self, since: str, in_folders: str, within: Optional[str] = None
    ) -> str:
        """The URL of the Inbox-tree messages changed at or after `since`,
        or only within the second `within`."""
        before = (
            f" and lastModifiedDateTime lt "
            f"{_stamp(_moment(within) + datetime.timedelta(seconds=1))}"
            if within
            else ""
        )
        query = urllib.parse.urlencode(
            {
                "$select": _MESSAGE_FIELDS,
                "$expand": f"attachments($select={_ATTACHMENT_FIELDS})",
                "$filter": (
                    f"lastModifiedDateTime ge {since}{before} and "
                    "receivedDateTime "
                    f"ge {_stamp(_constants.SENSOR_START_DATE)} and "
                    f"({in_folders})"
                ),
                # A move changes a message, so mail moved in late is read.
                "$orderby": "lastModifiedDateTime asc",
                "$top": _constants.MESSAGE_PAGE_SIZE,
            }
        )
        return f"{self._mailbox_url()}/messages?{query}"

    def _whole(
        self, message: Message, item: dict[str, Any], logger: logging.Logger
    ) -> Message:
        """The message with every attachment, when Graph paged the
        expanded list: a file past the first page would never route."""
        if "attachments@odata.nextLink" not in item:
            return message
        return message._replace(
            attachments=self.list_attachments(message.identifier, logger)
        )

    def _request(
        self, url: str, logger: logging.Logger, stream: bool = False
    ) -> requests.Response:
        """One GET as SEKO's client sends it, renewing the token once on
        401. Every read comes through here, the listings and the
        attachment download alike."""
        return self._renewing(
            functools.partial(super()._request, url, logger, stream), logger
        )

    def _renewing(
        self, send: Callable[[], requests.Response], logger: logging.Logger
    ) -> requests.Response:
        """One request, sent again once with a new token on a 401.

        A second 401 is returned: a refused new token means a wrong grant.

        Raises:
            TokenRenewalError: The token endpoint refused the renewal.
        """
        response = send()
        if response.status_code != 401:
            return response
        # Closed first: a streamed download holds its connection until
        # the body is read, and this one never is.
        response.close()
        try:
            self._renew_token(logger)
        except dagster.Failure as error:
            raise TokenRenewalError(error.description or str(error)) from error
        return send()

    def _renew_token(self, logger: logging.Logger) -> None:
        """Replaces the session's expired bearer token with a new one."""
        logger.info("Microsoft Graph returned HTTP 401; renewing the token")
        self._session.headers["Authorization"] = (
            f"Bearer {self._access_token()}"
        )

    def _mailbox_url(self) -> str:
        """The mailbox's Graph URL."""
        return f"{_GRAPH_ROOT}/users/{urllib.parse.quote(self.mailbox)}"

    def _message_url(self, message_identifier: str) -> str:
        """One message's Graph URL, its identifier percent-encoded
        because immutable identifiers are padded base64url."""
        quoted = urllib.parse.quote(message_identifier, safe="")
        return f"{self._mailbox_url()}/messages/{quoted}"


class MailMover(MailReader):
    """The cleanup job's client: the reader plus one write.

    Kept as its own class so that only the cleanup op can be handed it.
    """

    def list_received_before(
        self, cutoff: datetime.datetime, logger: logging.Logger
    ) -> tuple[str, ...]:
        """Every message received before `cutoff`, in any folder. Read in
        full first: Graph pages by offset, so a delete would skip mail."""
        query = urllib.parse.urlencode(
            {
                "$select": "id",
                "$filter": f"receivedDateTime lt {_stamp(cutoff)}",
                "$top": _constants.MESSAGE_PAGE_SIZE,
            }
        )
        url: Optional[str] = f"{self._mailbox_url()}/messages?{query}"
        found: dict[str, None] = {}
        while url:
            payload = self._get_json(url, logger)
            found.update(
                dict.fromkeys(item["id"] for item in payload["value"])
            )
            url = payload.get("@odata.nextLink")
        logger.info(
            "Listed %d message(s) received before %s",
            len(found),
            _stamp(cutoff),
        )
        return tuple(found)

    def delete_permanently(
        self,
        message_identifier: str,
        logger: logging.Logger,
        sleep: Callable[[float], None] = time.sleep,
    ) -> bool:
        """Deletes one message past Deleted Items, freeing quota at once.

        Throttling and 5xx faults are retried up to `DELETE_MAX_ATTEMPTS`.

        Args:
            message_identifier: Graph's immutable message identifier.
            logger: Logger for the retries.
            sleep: How a retry waits; replaced in tests.

        Returns:
            False when the message is already gone, True once deleted.

        Raises:
            dagster.Failure: Graph refused the delete, or every retry failed.
        """
        # Every attempt may renew: a long `Retry-After` can outlast the
        # token, and its 401 is not the role's fault.
        send = functools.partial(
            self._renewing,
            functools.partial(self._post_delete, message_identifier),
            logger,
        )
        response = send()
        for attempt in range(1, _constants.DELETE_MAX_ATTEMPTS):
            if not _transient(response):
                break
            wait = _retry_delay(response, attempt)
            logger.warning(
                "Microsoft Graph returned HTTP %s deleting message %s; "
                "retrying in %ds (attempt %d of %d)",
                response.status_code,
                message_identifier,
                wait,
                attempt + 1,
                _constants.DELETE_MAX_ATTEMPTS,
            )
            sleep(wait)
            response = send()
        if response.status_code == 404:
            logger.warning(
                "Message %s is no longer in the mailbox", message_identifier
            )
            return False
        if _transient(response):
            raise dagster.Failure(
                f"Microsoft Graph still returned HTTP {response.status_code} "
                f"deleting message {message_identifier} after "
                f"{_constants.DELETE_MAX_ATTEMPTS} attempts. The fault is "
                "transient (throttling or a server error); run the cleanup "
                "again later."
            )
        if response.status_code == 401:
            raise dagster.Failure(
                f"Microsoft Graph rejected a renewed token deleting message "
                f"{message_identifier} (HTTP 401). Check the app's "
                "credentials and its token grant."
            )
        if response.status_code == 403:
            raise dagster.Failure(
                f"Microsoft Graph refused to delete message "
                f"{message_identifier} with HTTP 403. "
                f"Check the app's Mail.ReadWrite role on {self.mailbox}."
            )
        if not response.ok:
            raise dagster.Failure(
                f"Microsoft Graph refused to delete message "
                f"{message_identifier} with HTTP {response.status_code}."
            )
        return True

    def _post_delete(self, message_identifier: str) -> requests.Response:
        """One permanent delete request."""
        return self._session.post(
            f"{self._message_url(message_identifier)}/permanentDelete",
            timeout=_constants.REQUEST_TIMEOUT_SECONDS,
        )


def _transient(response: requests.Response) -> bool:
    """Whether a response is throttling or a server error, both of which
    a later request may get past, as SEKO's client judges them."""
    return response.status_code in seko_constants.RETRYABLE_STATUS_CODES


def _retry_delay(response: requests.Response, attempt: int) -> int:
    """Seconds to wait before a retry: `Retry-After` when Graph sends a
    number of seconds, at most `_MAX_RETRY_WAIT_SECONDS`, otherwise
    doubling from two."""
    retry_after = str(response.headers.get("Retry-After") or "")
    if retry_after.isdigit():
        return min(int(retry_after), _MAX_RETRY_WAIT_SECONDS)
    return int(2**attempt)


def _to_message(item: dict[str, Any]) -> Message:
    """One of Graph's message objects as a `Message`."""
    recipients = [
        address
        for field in ("toRecipients", "ccRecipients")
        for address in _addresses(item.get(field))
    ]
    return Message(
        identifier=item["id"],
        internet_message_id=item.get("internetMessageId") or "",
        received_at=_moment(item["receivedDateTime"]),
        modified_at=_moment(item["lastModifiedDateTime"]),
        subject=item.get("subject") or "",
        sender=_address(item.get("from")),
        recipients=tuple(recipients),
        attachments=tuple(
            _to_attachment(entry) for entry in item.get("attachments") or ()
        ),
        authentication_failed=_authentication_failed(
            item.get("internetMessageHeaders")
        ),
    )


def _moment(text: str) -> datetime.datetime:
    """One of Graph's ISO timestamps, in UTC."""
    return datetime.datetime.fromisoformat(
        text.replace("Z", "+00:00")
    ).astimezone(datetime.timezone.utc)


def _stamp(moment: datetime.datetime) -> str:
    """A moment as a Graph filter literal, to the second, in UTC."""
    return moment.astimezone(datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def _odata_string(value: str) -> str:
    """A value as an OData string literal, its quotes doubled."""
    return "'" + value.replace("'", "''") + "'"


def _authentication_failed(headers: Any) -> bool:
    """Whether any `Authentication-Results` header says `compauth=fail`.

    A sender cannot remove the header of Exchange, so any `fail` counts."""
    return any(
        str(header.get("name") or "").lower() == _AUTHENTICATION_HEADER
        and bool(_COMPAUTH_FAIL.search(str(header.get("value") or "")))
        for header in headers or ()
    )


def _to_attachment(item: dict[str, Any]) -> Attachment:
    """One of Graph's attachment objects as an `Attachment`."""
    return Attachment(
        identifier=item["id"],
        name=item.get("name") or "",
        size=int(item.get("size") or 0),
        content_type=str(item.get("contentType") or "").lower(),
        is_inline=bool(item.get("isInline")),
        odata_type=item.get("@odata.type") or FILE_ATTACHMENT,
    )


def _address(recipient: Any) -> str:
    """One recipient object's address, lower-cased, or empty."""
    mailbox = (recipient or {}).get("emailAddress") or {}
    return str(mailbox.get("address") or "").lower()


def _addresses(recipients: Any) -> list[str]:
    """Every non-empty address in a recipient collection."""
    return [address for address in map(_address, recipients or ()) if address]
