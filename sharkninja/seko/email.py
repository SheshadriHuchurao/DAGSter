"""Read-only access to the shared mailbox over Microsoft Graph.

This resource talks to Graph through `requests` rather than the
`office365` client used by `sharkninja.common.share_point`. Two of this
module's requirements need the query sent verbatim, which that client's
object model does not expose:

  * Attachment metadata is expanded into the message listing with a
    nested `$select`. Without it Graph returns every attachment's
    `contentBytes` as well: the one message holding the history archive
    answers in 20 MB rather than 1.3 KB, on every tick.
  * An attachment is streamed to disk rather than held in memory, so a
    15 MB archive costs about a megabyte of resident memory.

It is also a separate Entra app registration from the SharePoint one,
scoped by Exchange RBAC to this single mailbox, so it cannot read any
other. Nothing here mutates the mailbox: every call is a GET, and Graph
does not mark a message read on retrieval. That matters because local,
branch and production deployments all poll the same mailbox, and each
tracks what it has processed in its own Dagster instance instead.
"""

import datetime
import logging
import pathlib
import time
import urllib.parse
from typing import Any, Final, Iterator, NamedTuple, Optional

import pydantic
import requests

import dagster
from sharkninja.seko import _constants

_GRAPH_ROOT: Final = "https://graph.microsoft.com/v1.0"
_LOGIN_ROOT: Final = "https://login.microsoftonline.com"
_SCOPE: Final = "https://graph.microsoft.com/.default"

# Everything the sensor needs to decide whether a message qualifies and
# which of its attachments to run, in one request. `attachments` MUST
# carry a nested `$select`; see the module docstring.
_MESSAGE_FIELDS: Final = (
    "id,receivedDateTime,subject,from,toRecipients,ccRecipients"
)
_ATTACHMENT_FIELDS: Final = "id,name,size,contentType"

_DOWNLOAD_CHUNK_BYTES: Final = 1024 * 256


class Attachment(NamedTuple):
    """One file attached to a message.

    Attributes:
        identifier: Graph's identifier, used to fetch the content.
        name: The file name as the carrier sent it, untrimmed.
        size: The size Graph reports, in bytes. This counts MIME
            overhead and so exceeds the decoded file slightly.
    """

    identifier: str
    name: str
    size: int

    @property
    def clean_name(self) -> str:
        """The file name without the stray whitespace carriers add."""
        return self.name.strip()

    @property
    def suffix(self) -> str:
        """The lower-case extension, tolerating a trailing space."""
        return pathlib.PurePosixPath(self.clean_name).suffix.lower()


class Message(NamedTuple):
    """One message in the shared mailbox.

    Attributes:
        identifier: Graph's immutable identifier, which this client
            asks for explicitly. It survives the message being moved
            between folders, which the default identifier does not --
            and has to, because a run requested now may not fetch its
            attachment until much later.
        received_at: When the mailbox received the message, in UTC.
        subject: The subject line, for logging.
        sender: The sender's address, lower-cased.
        recipients: Every To and Cc address, lower-cased. Both are
            needed: some carriers copy the alias rather than address it.
        attachments: Every attachment, including inline images.
    """

    identifier: str
    received_at: datetime.datetime
    subject: str
    sender: str
    recipients: tuple[str, ...]
    attachments: tuple[Attachment, ...]


class Resource(dagster.ConfigurableResource):
    """A read-only Microsoft Graph client for one mailbox."""

    mailbox: str
    tenant_id: str
    client_id: str
    client_secret: str
    _session: requests.Session = pydantic.PrivateAttr()

    def setup_for_execution(
        self, context: dagster.InitResourceContext
    ) -> None:
        """Authenticates and opens a connection-pooling session."""
        assert context.log
        context.log.info("Creating a Microsoft Graph mail client")
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Bearer {self._access_token()}",
                # Graph's default identifiers are folder-scoped and are
                # reassigned when a message moves. A run is requested by
                # the sensor and may not fetch its attachment until much
                # later, by which time a mailbox rule or a person could
                # have moved the message and invalidated the identifier
                # the run was given -- and every retry would carry the
                # same stale one. Immutable identifiers survive the move.
                "Prefer": 'IdType="ImmutableId"',
            }
        )
        context.log.info("Microsoft Graph mail client created")

    def list_messages(
        self,
        received_since: datetime.datetime,
        logger: logging.Logger,
        page_size: int = _constants.MESSAGE_PAGE_SIZE,
    ) -> list[Message]:
        """Every message received on or after a moment, newest first.

        The bound is inclusive so that two messages sharing a timestamp
        cannot straddle it and leave one permanently unseen; processing
        is made exactly-once by the run key instead.

        Args:
            received_since: Earliest `receivedDateTime` to return, in
                UTC.
            logger: Logger used for informational logging.
            page_size: Messages requested per Graph call.

        Returns:
            The messages, each carrying its attachments' metadata.
        """
        query = urllib.parse.urlencode(
            {
                "$select": _MESSAGE_FIELDS,
                "$expand": f"attachments($select={_ATTACHMENT_FIELDS})",
                "$filter": (
                    "receivedDateTime ge "
                    f"{received_since.strftime('%Y-%m-%dT%H:%M:%SZ')}"
                ),
                "$orderby": "receivedDateTime desc",
                "$top": page_size,
            }
        )
        url: Optional[str] = (
            f"{_GRAPH_ROOT}/users/{self.mailbox}/messages?{query}"
        )
        messages: list[Message] = []
        pages = 0
        while url:
            payload = self._get_json(url, logger)
            messages.extend(
                _to_message(item) for item in payload.get("value", [])
            )
            url = payload.get("@odata.nextLink")
            pages += 1
        logger.info(
            "Listed %d message(s) received on or after %s in %d Graph "
            "call(s)",
            len(messages),
            received_since.isoformat(),
            pages,
        )
        return messages

    def download_attachment(
        self,
        message_identifier: str,
        attachment: Attachment,
        destination: pathlib.Path,
        logger: logging.Logger,
    ) -> pathlib.Path:
        """Writes one attachment's content to a local file.

        The response is streamed, so an archive of tens of megabytes
        never has to be held whole.

        Args:
            message_identifier: Graph's identifier for the message.
            attachment: The attachment to fetch.
            destination: Directory to write into. Created if absent.
            logger: Logger used for informational logging.

        Returns:
            The path written.
        """
        destination.mkdir(parents=True, exist_ok=True)
        # The basename only. The name is whatever the sender put in the
        # MIME part, and joining it unchecked lets `..` segments walk out
        # of the scratch directory while an absolute name replaces it
        # outright, writing sender-supplied bytes wherever the process
        # can reach.
        name = pathlib.PurePosixPath(attachment.clean_name).name
        if not name:
            raise dagster.Failure(
                f"Attachment {attachment.identifier!r} has no usable file "
                "name, so there is nowhere safe to write it."
            )
        path = destination / name
        # Percent-encoded: Graph's immutable identifiers are base64url
        # with padding, so they can carry characters a URL path reads as
        # structure rather than as part of the identifier.
        url = (
            f"{_GRAPH_ROOT}/users/{urllib.parse.quote(self.mailbox)}"
            f"/messages/{urllib.parse.quote(message_identifier, safe='')}"
            f"/attachments/"
            f"{urllib.parse.quote(attachment.identifier, safe='')}/$value"
        )
        written = 0
        with self._request(url, logger, stream=True) as response:
            response.raise_for_status()
            with path.open("wb") as sink:
                for chunk in response.iter_content(_DOWNLOAD_CHUNK_BYTES):
                    written += len(chunk)
                    # Counted as received, not taken from the size Graph
                    # reports: the sender chooses the content, and the
                    # member ceiling only applies once an archive is
                    # already on disk. Without this a single attachment
                    # can fill the worker and take every run sharing it
                    # down with it.
                    if written > _constants.MAX_ATTACHMENT_BYTES:
                        path.unlink(missing_ok=True)
                        raise dagster.Failure(
                            f"{attachment.clean_name!r} is larger than "
                            f"{_constants.MAX_ATTACHMENT_BYTES} bytes and "
                            "has not been downloaded. Nothing either "
                            "carrier has sent comes close, so the "
                            "attachment is not what it claims to be."
                        )
                    sink.write(chunk)
        logger.info(
            "Downloaded %r (%d bytes on disk) to %s",
            attachment.clean_name,
            path.stat().st_size,
            path,
        )
        return path

    def _access_token(self) -> str:
        """A client-credentials token for the Graph API."""
        response = requests.post(
            f"{_LOGIN_ROOT}/{self.tenant_id}/oauth2/v2.0/token",
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "scope": _SCOPE,
            },
            timeout=_constants.REQUEST_TIMEOUT_SECONDS,
        )
        # Deliberately not raise_for_status(): the body of a failed
        # token response can echo the request, and the secret with it.
        if not response.ok:
            raise dagster.Failure(
                "Microsoft Graph rejected the client credentials with "
                f"HTTP {response.status_code}. Check the app "
                "registration's client secret, which expires roughly "
                "every 24 months, and its Mail.Read grant."
            )
        return str(response.json()["access_token"])

    def _get_json(self, url: str, logger: logging.Logger) -> dict[str, Any]:
        """The decoded body of one GET."""
        with self._request(url, logger) as response:
            response.raise_for_status()
            return dict(response.json())

    def _request(
        self, url: str, logger: logging.Logger, stream: bool = False
    ) -> requests.Response:
        """One GET, retried on throttling and transient server errors.

        Authorisation failures are never retried: a 401 or 403 means the
        app registration or its Exchange RBAC scope is wrong, and
        retrying would bury that behind a timeout.
        """
        response: Optional[requests.Response] = None
        for attempt in range(_constants.MAX_REQUEST_ATTEMPTS):
            response = self._session.get(
                url,
                timeout=_constants.REQUEST_TIMEOUT_SECONDS,
                stream=stream,
            )
            if response.status_code not in _constants.RETRYABLE_STATUS_CODES:
                return response
            wait = _retry_delay(response, attempt)
            logger.warning(
                "Microsoft Graph returned HTTP %s; retrying in %ds "
                "(attempt %d of %d)",
                response.status_code,
                wait,
                attempt + 1,
                _constants.MAX_REQUEST_ATTEMPTS,
            )
            if attempt < _constants.MAX_REQUEST_ATTEMPTS - 1:
                # A streamed response holds its connection until the
                # body is read or the response is closed, and a retried
                # one is never read. Without this a throttled archive
                # download leaks a connection per attempt.
                response.close()
                time.sleep(wait)
        assert response is not None
        return response


def _retry_delay(response: requests.Response, attempt: int) -> int:
    """Seconds to wait before retrying, honouring `Retry-After`."""
    retry_after = response.headers.get("Retry-After", "")
    if retry_after.isdigit():
        return int(retry_after)
    return 2**attempt


def _addresses(recipients: Any) -> Iterator[str]:
    """Every address in one of Graph's recipient collections."""
    for recipient in recipients or ():
        address = (recipient.get("emailAddress") or {}).get("address")
        if address:
            yield address.lower()


def _to_message(payload: dict[str, Any]) -> Message:
    """One of Graph's message objects as a `Message`."""
    sender = (payload.get("from") or {}).get("emailAddress") or {}
    return Message(
        identifier=payload["id"],
        received_at=datetime.datetime.fromisoformat(
            payload["receivedDateTime"].replace("Z", "+00:00")
        ),
        subject=payload.get("subject") or "",
        sender=(sender.get("address") or "").lower(),
        recipients=tuple(
            list(_addresses(payload.get("toRecipients")))
            + list(_addresses(payload.get("ccRecipients")))
        ),
        attachments=tuple(
            Attachment(
                identifier=item["id"],
                name=item.get("name") or "",
                size=int(item.get("size") or 0),
            )
            for item in payload.get("attachments") or ()
        ),
    )
