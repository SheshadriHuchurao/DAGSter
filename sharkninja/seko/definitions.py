"""Definitions for the seko domain.

A mailbox sensor starts one ingestion job per carrier. A manual job rebuilds a table.
"""

import collections
import datetime
import json
import pathlib
import re
import tempfile
import types
import zipfile
from collections.abc import Mapping
from typing import Final, NamedTuple

from requests import RequestException

import dagster
from sharkninja.common import env_id, utils
from sharkninja.seko import _constants, email
from sharkninja.seko.assets import (
    _checks,
    _common,
    ca_shipment_invoice,
    table_rebuild,
    us_shipment_invoice,
)

# Through utils.AssetLoader rather than by calling the factory here, so
# the group name is applied the same way it is everywhere else.
_LOADER: Final = utils.AssetLoader(_constants.DOMAIN)
_US_ASSETS: Final = _LOADER.load(us_shipment_invoice)
_CA_ASSETS: Final = _LOADER.load(ca_shipment_invoice)

# Collected here because `AssetLoader` gathers assets only.
_CHECKS: Final = [
    *_checks.build_invoice_checks(_constants.UNITED_STATES),
    *_checks.build_invoice_checks(_constants.CANADA),
]

_US_JOB: Final = utils.define_asset_job(
    _constants.DOMAIN, "us_shipment_invoice", _US_ASSETS
)
_CA_JOB: Final = utils.define_asset_job(
    _constants.DOMAIN, "ca_shipment_invoice", _CA_ASSETS
)

_JOBS_BY_REGION: Final = {
    _constants.UNITED_STATES.name: _US_JOB,
    _constants.CANADA.name: _CA_JOB,
}


class _Cursor(NamedTuple):
    """What one tick leaves for the next.

    Attributes:
        since: The moment to list mail from, inclusive.
        held: Consecutive failed ticks per unreadable archive
            attachment, keyed on its identifier, so that one corrupt
            archive cannot pin `since` for good. Counted per attachment
            rather than per tick: a shared counter would let an archive
            that had spent the budget rob the next one that failed of
            its own retries.
        expanded: Archive attachments already opened on a message that
            sits exactly on `since`. The bound is inclusive, so those
            messages are listed again on every tick; without this their
            archives would be downloaded and opened again each time,
            which for the fifteen-megabyte history archive means every
            five minutes until newer mail arrives. Identifiers rather
            than a timestamp, because a genuinely new message can share
            a second with the one that set the cursor, and that is the
            case the inclusive bound exists to protect.
        skipped: Attachments given up on as unreadable. The Graph bound
            is inclusive, so these are listed on every tick; they are
            named here and left unexpanded rather than downloaded again
            for ever. Named per attachment, so a corrupt archive never
            costs a readable workbook on the same message.
    """

    since: datetime.datetime
    # Immutable, because a NamedTuple default is created once and shared
    # by every instance built without one. `held` is only ever read and
    # rebuilt, so this costs nothing today and makes an in-place write
    # fail loudly rather than bleed counts between ticks.
    held: Mapping[str, int] = types.MappingProxyType({})
    skipped: tuple[str, ...] = ()
    expanded: tuple[str, ...] = ()


class _Found(NamedTuple):
    """What one message yielded when it was looked at.

    Attributes:
        requests: A run for each invoice the message carries.
        unreadable: Identifiers of the archive attachments that could
            not be expanded. Held per attachment rather than per
            message, so a corrupt archive never costs a readable
            workbook sitting beside it.
        expanded: Identifiers of the archive attachments opened, so the
            next tick can leave them alone if the cursor has not moved
            past them.
    """

    requests: list[dagster.RunRequest]
    unreadable: tuple[str, ...]
    expanded: tuple[str, ...]


class _ArchiveUnreadable(Exception):
    """An archive attachment could not be expanded.

    Distinct from a message that carries no workbook: the invoices are
    there and have not been seen, so the tick must not move past them.
    """


@dagster.sensor(
    name="seko_invoice_sensor",
    jobs=[_US_JOB, _CA_JOB],
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
    description=(
        "Requests one run per carrier invoice attached to mail in the "
        "shared mailbox, including invoices inside a history archive."
    ),
)
def seko_invoice_sensor(
    context: dagster.SensorEvaluationContext,
    seko_mail_resource: email.Resource,
) -> dagster.SensorResult:
    """Requests a run for every invoice not already processed."""
    return evaluate_tick(context, seko_mail_resource)


def evaluate_tick(
    context: dagster.SensorEvaluationContext,
    mail: email.Resource,
) -> dagster.SensorResult:
    """One tick's work, separated from the sensor that schedules it.

    Kept as a plain function so it can be exercised directly against a
    stub mailbox, without Dagster having to resolve a resource.

    The cursor holds the newest `receivedDateTime` seen, so a tick reads
    only mail that arrived since the last one. It is a timestamp rather
    than a record of what has been handled: that job belongs to the run
    key, which Dagster stores per deployment, and a set of every
    identifier seen would grow without bound. The one exception is an
    archive given up on as unreadable, which is named in the cursor
    precisely because the inclusive bound below would otherwise offer it
    again on every tick, for ever.

    The bound is inclusive, so the newest message is listed again on
    the following tick and its invoices requested a second time. That
    is deliberate and costs nothing: Dagster drops a run key it has
    already run, whereas an exclusive bound would silently lose an
    invoice that happened to arrive in the same second as the one that
    set the cursor.

    Nothing about the mailbox is modified. Read state cannot be used as
    the marker of what has been processed because local, branch and
    production deployments all read the same mailbox, and whichever
    marked a message first would hide it from the others.
    """
    started_at = datetime.datetime.now(datetime.timezone.utc)
    cursor = _read_cursor(context.cursor)
    context.log.info(
        "Tick starting from %s; %d archive(s) held, %d given up on, "
        "%d already expanded at the bound",
        cursor.since.isoformat(),
        len(cursor.held),
        len(cursor.skipped),
        len(cursor.expanded),
    )
    if cursor.held or cursor.skipped:
        context.log.info(
            "Cursor detail -- held: %s; skipped: %s",
            dict(cursor.held) or "none",
            list(cursor.skipped) or "none",
        )
    messages = mail.list_messages(cursor.since, context.log)
    requests: dict[str, dagster.RunRequest] = {}
    newest = cursor.since
    tally: collections.Counter[str] = collections.Counter()
    # Oldest first, so that where the same invoice was delivered twice
    # the copy that arrived on its own is kept and the one repeated
    # inside a later archive is the one dropped.
    unreadable: dict[str, datetime.datetime] = {}
    # Archives opened, kept against the moment their message arrived.
    # Only those sharing the final `newest` are worth carrying: the
    # inclusive bound lists exactly those again, and anything older the
    # cursor has moved past for good.
    opened: dict[datetime.datetime, list[str]] = {}
    for message in sorted(messages, key=lambda item: item.received_at):
        newest = max(newest, message.received_at)
        region = _region_for(message)
        if region is None:
            context.log.debug(
                "Not a carrier invoice: %r from %s at %s",
                message.subject,
                message.sender,
                message.received_at.isoformat(),
            )
            tally[f"sender:{message.sender}"] += 1
            continue
        tally["matched"] += 1
        found = _run_requests(context, mail, message, region, cursor)
        if found.expanded:
            opened.setdefault(message.received_at, []).extend(found.expanded)
        # Scoped to the attachment that failed, not to the message. A
        # message can carry a readable workbook and a corrupt archive at
        # once, and abandoning the message would take the good invoices
        # with it -- permanently, once the archive is given up on.
        for identifier in found.unreadable:
            unreadable[identifier] = message.received_at
        for request in found.requests:
            if request.run_key in requests:
                tally["repeated"] += 1
                context.log.info(
                    "Already requested %s in this tick; the carrier sent "
                    "that invoice more than once",
                    request.run_key,
                )
                continue
            requests[str(request.run_key)] = request
    context.log.info(
        "Tick scanned %d message(s) since %s: %d from a carrier, %d "
        "invoice(s) requested, %d repeat delivery/deliveries dropped",
        len(messages),
        cursor.since.isoformat(),
        tally["matched"],
        len(requests),
        tally["repeated"],
    )
    _log_tick_finished(context, started_at, newest, tally)
    return dagster.SensorResult(
        run_requests=list(requests.values()),
        cursor=_write_cursor(
            _hold_for_archive(
                context,
                cursor,
                newest,
                unreadable,
                tuple(opened.get(newest, ())),
            )
        ),
    )


def _log_tick_finished(
    context: dagster.SensorEvaluationContext,
    started_at: datetime.datetime,
    newest: datetime.datetime,
    tally: "collections.Counter[str]",
) -> None:
    """Closes out a tick in the log.

    The duration matters because the whole evaluation runs inside the
    daemon's timeout, and a tick abandoned midway writes no cursor, so
    the next one repeats the same work and overruns again. The senders
    matter because a carrier quietly changing the address it posts to
    looks, from the inside, exactly like a mailbox that has gone quiet.
    """
    elapsed = (
        datetime.datetime.now(datetime.timezone.utc) - started_at
    ).total_seconds()
    context.log.info(
        "Tick finished in %.1fs, cursor advancing to %s",
        elapsed,
        newest.isoformat(),
    )
    if elapsed > _constants.TICK_DURATION_WARNING_SECONDS:
        context.log.warning(
            "Tick took %.1fs. The daemon allows %ds per sensor "
            "evaluation, and a tick that overruns is abandoned with its "
            "cursor unwritten, so the next one repeats the same work.",
            elapsed,
            _constants.SENSOR_EVALUATION_TIMEOUT_SECONDS,
        )
    strangers = {
        key.removeprefix("sender:"): count
        for key, count in tally.items()
        if key.startswith("sender:")
    }
    if strangers:
        context.log.info(
            "Senders in the mailbox that are not a carrier: %s",
            ", ".join(
                f"{sender} x{count}"
                for sender, count in sorted(strangers.items())
            ),
        )


defs = dagster.Definitions(
    assets=[*_US_ASSETS, *_CA_ASSETS],
    jobs=[_US_JOB, _CA_JOB, table_rebuild.TABLE_REBUILD_JOB],
    asset_checks=_CHECKS,
    sensors=[seko_invoice_sensor],
    resources={
        "seko_mail_resource": email.Resource(
            mailbox=_constants.MAILBOX_UPN,
            tenant_id=dagster.EnvVar("SEKO_GRAPH_TENANT_ID"),
            client_id=dagster.EnvVar("SEKO_GRAPH_CLIENT_ID"),
            client_secret=dagster.EnvVar("SEKO_GRAPH_CLIENT_SECRET"),
        ),
    },
)


def _hold_for_archive(
    context: dagster.SensorEvaluationContext,
    cursor: _Cursor,
    newest: datetime.datetime,
    unreadable: dict[str, datetime.datetime],
    opened: tuple[str, ...],
) -> _Cursor:
    """Where the cursor lands when an archive could not be read.

    An archive that cannot be opened is not a message without invoices:
    twenty-nine were inside the one SEKO sent, and advancing past it
    would lose every one of them with no run ever having failed. So the
    cursor is held back for the next tick to read it again.

    Held for a bounded number of ticks per archive attachment, though. A transient
    Graph failure clears on a retry; a genuinely corrupt archive never
    does, and holding for that would pin the cursor for good -- with no
    escape but editing the cursor by hand. The count is kept against
    each archive attachment, not each message, so one message carrying
    two archives gives each its own budget and an archive that has
    spent its own cannot rob the next one to fail.

    Giving up records the attachment, and does not simply release the
    cursor. The Graph bound is inclusive, deliberately, so that an
    invoice arriving in the same second as the one that set the cursor
    is not lost; releasing a cursor that sits on the corrupt archive
    would therefore list it again, expand it again, and start the whole
    count over for ever. An attachment named here is left unexpanded
    instead, so the cursor moves past it as later mail arrives, and the
    readable attachments on the same message are unaffected.
    """
    if not unreadable:
        return _Cursor(
            newest,
            {},
            cursor.skipped,
            opened,
        )
    held = {name: cursor.held.get(name, 0) + 1 for name in unreadable}
    spent = {
        name: arrived
        for name, arrived in unreadable.items()
        if held[name] > _constants.MAX_ARCHIVE_RETRY_TICKS
    }
    waiting = {
        name: arrived
        for name, arrived in unreadable.items()
        if name not in spent
    }
    for name, arrived in sorted(spent.items(), key=lambda item: item[1]):
        context.log.error(
            "Giving up on the archive on message %s received at %s after "
            "%d tick(s). It will not be opened again. Its invoices have "
            "NOT been ingested and need loading by hand.",
            name,
            arrived.isoformat(),
            held[name],
        )
    # Recorded before either return. An archive that has spent its
    # budget must be named whether or not another is still waiting: if
    # the two share a `receivedDateTime` -- the very case the inclusive
    # bound exists to support -- the cursor stays on that timestamp, and
    # an unnamed archive would be listed again, downloaded again, and
    # start its count from nought, for ever.
    #
    # Kept whole, not trimmed. A bound looks prudent and is the one
    # thing that can bring the loop back: drop an abandonment that is
    # still at the inclusive boundary and that archive is offered again,
    # retried to exhaustion, and displaces another -- so some unreadable
    # attachment is always holding the cursor. The list only grows when
    # an archive is genuinely abandoned, which is rare enough that its
    # size is not the risk.
    abandoned = tuple(
        name for name in cursor.skipped if name not in spent
    ) + tuple(sorted(spent, key=lambda name: spent[name]))
    if waiting:
        held_back = min(newest, *waiting.values())
        return _Cursor(
            held_back,
            {name: held[name] for name in waiting},
            abandoned,
            # The cursor is being pulled back to the waiting archive, so
            # what was opened at a later moment is no longer at the
            # boundary and must be opened again when the cursor reaches
            # it.
            opened if held_back == newest else (),
        )
    return _Cursor(newest, {}, abandoned, opened)


def _read_cursor(cursor: str | None) -> _Cursor:
    """What a tick should read from, and what it already gave up on.

    An absent or unreadable cursor falls back to the fixed start date
    rather than to "recently": a rolling window would permanently skip
    any invoice older than itself the first time the sensor was stopped
    or redeployed.

    `held` is how many consecutive ticks an unreadable archive has held
    the cursor back, and `skipped` names the archives already abandoned,
    which the inclusive Graph bound would otherwise offer for ever. A
    cursor written before either existed was a bare timestamp, so that
    form is still read, with nothing held and nothing skipped.
    """
    if not cursor:
        return _Cursor(_constants.SENSOR_START_DATE)
    try:
        stored = json.loads(cursor)
    except json.JSONDecodeError:
        stored = cursor
    if isinstance(stored, dict):
        moment = stored.get("since")
        held = stored.get("held") or {}
        skipped = stored.get("skipped") or ()
        expanded = stored.get("expanded") or ()
    else:
        moment, held, skipped, expanded = stored, {}, (), ()
    # A cursor written before the count was kept per attachment carried a
    # bare integer; every archive simply starts its budget afresh.
    if not isinstance(held, dict):
        held = {}
    try:
        return _Cursor(
            datetime.datetime.fromisoformat(str(moment)),
            {str(k): int(v) for k, v in held.items()},
            tuple(str(name) for name in skipped),
            tuple(str(name) for name in expanded),
        )
    except (TypeError, ValueError):
        return _Cursor(_constants.SENSOR_START_DATE)


def _write_cursor(cursor: _Cursor) -> str:
    """The cursor as it is stored between ticks."""
    return json.dumps(
        {
            "since": cursor.since.isoformat(),
            "held": dict(cursor.held),
            "skipped": list(cursor.skipped),
            "expanded": list(cursor.expanded),
        }
    )


def _region_for(message: email.Message) -> _constants.Region | None:
    """The carrier a message is from, if it is one of ours.

    Both tests have to pass. The mailbox receives unrelated feeds, so
    the sender must be a carrier; and the carriers write to several
    SharkNinja addresses, so the invoice alias must be among the
    recipients. The alias is checked against To and Cc together,
    because some of the Canadian mail only copies it.
    """
    # Compared whole, not as a substring. Recipients are already
    # lower-cased addresses, and a substring test would accept
    # `...@sharkninja.com.example` -- a domain an outsider can register
    # -- as though it were ours.
    if _constants.ALIAS not in message.recipients:
        return None
    for region in _constants.REGIONS:
        if any(_from_carrier(message.sender, s) for s in region.senders):
            return region
    return None


def _from_carrier(sender: str, allowed: str) -> bool:
    """Whether an address is the carrier's, rather than merely like it.

    Anchored rather than a substring test. `"@nafreightgroup.com" in
    sender` is also true of `billing@nafreightgroup.com.example.net`,
    a domain anyone can register and send from with valid SPF, which
    would let an outsider put a workbook into this pipeline.
    """
    if allowed.startswith("@"):
        return sender.endswith(allowed)
    return sender == allowed


def _run_requests(
    context: dagster.SensorEvaluationContext,
    mail: email.Resource,
    message: email.Message,
    region: _constants.Region,
    cursor: _Cursor,
) -> _Found:
    """The runs one message's invoices deserve, and what could not be
    opened.

    An archive that cannot be expanded costs that attachment and no
    more. The same message may carry a workbook of its own, and losing
    it because a different attachment was corrupt would be a silent
    loss with no run ever having failed.
    """
    requests: list[dagster.RunRequest] = []
    unreadable: list[str] = []
    expanded: list[str] = []
    # Only a message sitting exactly on the cursor can have been seen
    # before; anything newer is genuinely new.
    seen_before = (
        cursor.expanded if message.received_at == cursor.since else ()
    )
    for attachment in message.attachments:
        if attachment.identifier in seen_before:
            # Opened on an earlier tick, at this same cursor moment.
            # Its runs were requested then and Dagster has their keys;
            # opening it again would download the archive for nothing.
            expanded.append(attachment.identifier)
            continue
        if attachment.identifier in cursor.skipped:
            context.log.warning(
                "Leaving %r on %r unopened: it was given up on after "
                "%d tick(s) and its invoices still need loading by hand",
                attachment.clean_name,
                message.subject,
                _constants.MAX_ARCHIVE_RETRY_TICKS,
            )
            continue
        if attachment.suffix in _constants.WORKBOOK_EXTENSIONS:
            if not _is_ours(context, attachment.clean_name, region):
                continue
            requests.append(
                _run_request(message, attachment, region, member=None)
            )
        elif attachment.suffix in _constants.ARCHIVE_EXTENSIONS:
            try:
                members = _archive_members(context, mail, message, attachment)
            except _ArchiveUnreadable as error:
                # Held back so the next tick reads it again. Treating it
                # as an attachment that simply carried no workbook would
                # advance the cursor past it, and every invoice inside
                # would be lost with no run ever having failed.
                context.log.error(
                    "Could not expand %r on %r from %s (%s); holding the "
                    "cursor at %s so the next tick reads it again",
                    attachment.clean_name,
                    message.subject,
                    message.sender,
                    error,
                    message.received_at.isoformat(),
                )
                unreadable.append(attachment.identifier)
                continue
            expanded.append(attachment.identifier)
            for member in members:
                if not _is_ours(context, member, region):
                    continue
                requests.append(
                    _run_request(message, attachment, region, member=member)
                )
    if not requests and not unreadable:
        context.log.info(
            "Skipping %r from %s: it carries no invoice workbook",
            message.subject,
            message.sender,
        )
    return _Found(requests, tuple(unreadable), tuple(expanded))


def _is_ours(
    context: dagster.SensorEvaluationContext,
    invoice_name: str,
    region: _constants.Region,
) -> bool:
    """Whether an invoice is worth starting a run for.

    Three answers, not two. A name carrying the carrier's marker for our
    account is ours. A name carrying a marker for an account known not
    to be ours -- SEKO also bills Shevick Sales Corp and has twice sent
    their invoices to this alias -- is skipped without a run, since
    opening it would only end in a refusal.

    Anything else is unknown, and unknown is opened. The marker is the
    carrier's own convention and could change at any time; treating its
    absence as proof the invoice is not ours would let a renaming on
    their side delete our invoices silently, with the cursor advancing
    past them and no run ever having failed. The account number on the
    summary sheet decides those, which is what the docstring on
    `verify_account` means by calling it the authority.
    """
    name = invoice_name.lower()
    marker = region.required_name_marker
    if marker is not None and re.search(
        rf"{re.escape(marker)}(?![a-z0-9])", name
    ):
        return True
    for foreign in region.foreign_name_markers:
        if re.search(rf"{re.escape(foreign)}(?![a-z0-9])", name):
            context.log.info(
                "Skipping %r: its name carries %r, which bills an "
                "account that is not ours",
                invoice_name,
                foreign,
            )
            return False
    if marker is not None:
        context.log.warning(
            "%r carries neither %r nor a marker for an account known "
            "not to be ours. Opening it so its account number can "
            "decide, rather than assuming a naming change means the "
            "invoice is not ours.",
            invoice_name,
            marker,
        )
    return True


def _run_request(
    message: email.Message,
    attachment: email.Attachment,
    region: _constants.Region,
    member: str | None,
) -> dagster.RunRequest:
    """The run for one invoice, keyed so it can only happen once."""
    # The bare file name, not the path inside the archive. An invoice
    # must have one identity however it arrived, because `_file_name` in
    # Snowflake is derived from this and both the pre-load guard and the
    # duplicate check compare on it. The same invoice is delivered both
    # on its own and inside the history archive, so a name carrying the
    # archive's folders would make those two deliveries different rows
    # and let one invoice load twice.
    invoice_name = pathlib.PurePosixPath(member or attachment.clean_name).name
    tags = {
        _common.MESSAGE_TAG: message.identifier,
        _common.ATTACHMENT_TAG: attachment.identifier,
        _common.ATTACHMENT_NAME_TAG: attachment.clean_name,
        _common.INVOICE_TAG: invoice_name,
        _constants.CONCURRENCY_TAG: region.name,
        "dagster/max_retries": _constants.RUN_MAX_RETRIES,
        "dagster/retry_strategy": _constants.RUN_RETRY_STRATEGY,
    }
    if member:
        tags[_common.MEMBER_TAG] = member
    return dagster.RunRequest(
        job_name=_JOBS_BY_REGION[region.name].name,
        run_key=_common.run_key_for(region.name, invoice_name),
        tags=tags,
    )


def _archive_members(
    context: dagster.SensorEvaluationContext,
    mail: email.Resource,
    message: email.Message,
    attachment: email.Attachment,
) -> list[str]:
    """The workbooks inside an archive attachment.

    The archive has to be fetched to be listed, which is why the cursor
    matters: this happens once per deployment rather than once per tick.
    SEKO delivered eight months of history this way, so an archive that
    went unopened would cost 29 invoices.
    """
    with tempfile.TemporaryDirectory() as scratch:
        # The fetch belongs inside the guard, not beside it. Only
        # `BadZipFile` used to be caught, so every other way an archive
        # can refuse to be read -- Graph answering 404 because the mail
        # moved between the listing and the fetch, 403, an attachment
        # over `MAX_ATTACHMENT_BYTES`, a full disk -- escaped the tick
        # entirely. That cost the cursor, which is never written when a
        # tick raises, and every readable invoice found beside the
        # archive, and in the oversize case it never cleared: the same
        # attachment was offered again every tick for ever. Routing
        # them all through `_ArchiveUnreadable` puts them under
        # `MAX_ARCHIVE_RETRY_TICKS`, which is what bounds a failure
        # instead of letting it stop the module.
        try:
            path = mail.download_attachment(
                message.identifier,
                attachment,
                pathlib.Path(scratch),
                context.log,
            )
            with zipfile.ZipFile(path) as archive:
                members = [
                    name
                    for name in archive.namelist()
                    if pathlib.PurePosixPath(name).suffix.lower()
                    in _constants.WORKBOOK_EXTENSIONS
                ]
        except (
            zipfile.BadZipFile,
            dagster.Failure,
            RequestException,
            OSError,
        ) as error:
            context.log.warning(
                "Archive %r on message %s could not be read (%s: %s)",
                attachment.clean_name,
                message.identifier,
                type(error).__name__,
                error,
            )
            raise _ArchiveUnreadable(
                f"{attachment.clean_name!r} could not be opened"
            ) from error
    context.log.info(
        "Archive %r holds %d invoice workbook(s)",
        attachment.clean_name,
        len(members),
    )
    return members
