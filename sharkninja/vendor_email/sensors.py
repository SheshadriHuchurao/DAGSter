"""One tick of the vendor mail sensor, apart from the decorated sensor so
a test can drive it. The sensor only reads the mailbox."""

import collections
import dataclasses
import datetime
import json
from collections.abc import Mapping, Sequence
from typing import NamedTuple, Optional

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import (
    _constants,
    _feeds,
    _graph,
    _matching,
    _storage,
)


class Cursor(NamedTuple):
    """What one tick leaves for the next.

    Attributes:
        since: The newest change time read.
        resume: Where a capped listing stopped, or None.
    """

    since: datetime.datetime
    resume: Optional[datetime.datetime] = None
    # Where the reading of content-check results stopped.
    checked: Optional[str] = None


class Targets(NamedTuple):
    """The jobs a tick may request, by feed id."""

    feed_jobs: Mapping[str, str]
    quarantine_job: str


@dataclasses.dataclass
class _Tick:
    """What one tick has found so far."""

    requests: dict[str, dagster.RunRequest] = dataclasses.field(
        default_factory=dict
    )
    tally: collections.Counter[str] = dataclasses.field(
        default_factory=collections.Counter
    )

    def take_resolved(
        self,
        context: dagster.SensorEvaluationContext,
        instance: dagster.DagsterInstance,
        after: Optional[str],
        targets: Targets,
    ) -> Optional[str]:
        """Adds the feed runs of resolved quarantines, and returns where
        reading stopped."""
        requests, checked = resolved_requests(instance, after, targets)
        for request in requests:
            context.log.info(
                "Requesting %s for a file the content check resolved",
                request.job_name,
            )
            self.tally["load"] += 1
            # Same run as a matched delivery's, plus the quarantine link.
            self.requests[str(request.run_key)] = request
        return checked

    def take(
        self,
        context: dagster.SensorEvaluationContext,
        message: _graph.Message,
        feeds: Sequence[_feeds.Feed],
        targets: Targets,
    ) -> None:
        """Routes every attachment of one message."""
        for attachment in message.attachments:
            decision = _matching.decide(message, attachment, feeds)
            self.tally[decision.action] += 1
            if decision.action == "ignore":
                continue
            request = run_request(message, attachment, decision, targets)
            self.requests.setdefault(str(request.run_key), request)
            if decision.feed is None:
                context.log.warning(
                    "Quarantining %r from %s to %s: %s",
                    attachment.clean_name,
                    message.sender,
                    decision.alias or "no alias",
                    decision.reason,
                )


def resolved_requests(
    instance: dagster.DagsterInstance,
    after: Optional[str],
    targets: Targets,
) -> tuple[list[dagster.RunRequest], Optional[str]]:
    """The feed run of each content check after `after` that named a
    feed, keyed as a matched delivery's run, and where reading stopped."""
    found = instance.fetch_materializations(
        dagster.AssetKey(_constants.CONTENT_CHECK_ASSET_NAME),
        limit=_constants.RESOLVED_BATCH,
        cursor=after,
        ascending=True,
    )
    requests = []
    for record in found.records:
        materialization = record.asset_materialization
        entry = (
            materialization.metadata.get(_constants.RESOLVED_FEED_KEY)
            if materialization is not None
            else None
        )
        feed_id = str(entry.value) if entry is not None else ""
        if feed_id not in targets.feed_jobs:
            continue
        run = instance.get_run_by_id(record.run_id)
        if run is None:
            continue
        delivery = _storage.delivery_from_tags(feed_id, run.tags)
        requests.append(
            dagster.RunRequest(
                job_name=targets.feed_jobs[feed_id],
                run_key=_storage.run_key(feed_id, delivery.key),
                partition_key=delivery.received_date,
                tags={
                    **run_tags(delivery),
                    _constants.RESOLVED_BY_TAG: record.run_id,
                },
            )
        )
    return requests, (found.cursor if found.records else after)


def default_status(
    environment: env_id.Environment,
) -> dagster.DefaultSensorStatus:
    """RUNNING in PROD only. A branch deployment counts as STG, and would
    fetch all mail again, copying consumer data out of PROD."""
    if environment == env_id.Environment.PROD:
        return dagster.DefaultSensorStatus.RUNNING
    return dagster.DefaultSensorStatus.STOPPED


def evaluate_tick(
    context: dagster.SensorEvaluationContext,
    reader: _graph.MailReader,
    feeds: Sequence[_feeds.Feed],
    targets: Targets,
    instance: Optional[dagster.DagsterInstance] = None,
) -> dagster.SensorResult:
    """One tick's runs and its next cursor, plus resolved files' runs with
    `instance`. One sensor requests both, so a spent run key never reruns."""
    started = datetime.datetime.now(datetime.timezone.utc)
    cursor = read_cursor(context.cursor)
    start = listing_start(cursor)
    page = reader.list_deliveries(start, context.log)
    tick = _Tick()
    for message in page.messages:
        tick.take(context, message, feeds, targets)
    checked = cursor.checked
    if instance is not None:
        checked = tick.take_resolved(context, instance, checked, targets)
    newest = max([cursor.since, *(m.modified_at for m in page.messages)])
    _log_tick(context, started, newest, page, tick)
    resume = None
    if page.truncated:
        # The listing pages past its start second, so this is always later.
        resume = max((m.modified_at for m in page.messages), default=start)
    if page.unsettled is not None:
        # A crowded second whose reads never agreed is listed again.
        resume = min(filter(None, (resume, page.unsettled)))
    return dagster.SensorResult(
        run_requests=list(tick.requests.values()),
        cursor=write_cursor(Cursor(newest, resume, checked)),
    )


def listing_start(cursor: Cursor) -> datetime.datetime:
    """Where a tick lists from: where a capped listing stopped, or else
    `SENSOR_LOOKBACK` before the newest change read, never before the
    start date."""
    if cursor.resume is not None:
        return cursor.resume
    return max(
        cursor.since - _constants.SENSOR_LOOKBACK, _constants.SENSOR_START_DATE
    )


def run_request(
    message: _graph.Message,
    attachment: _graph.Attachment,
    decision: _matching.Decision,
    targets: Targets,
) -> dagster.RunRequest:
    """The run for one routed attachment, keyed so it happens once."""
    feed_id = (
        decision.feed.feed_id
        if decision.feed is not None
        else _constants.QUARANTINE_FEED_ID
    )
    delivery = _storage.Delivery(
        feed_id=feed_id,
        key=_storage.delivery_key(message.identifier, attachment.identifier),
        message_id=message.identifier,
        internet_message_id=message.internet_message_id,
        attachment_id=attachment.identifier,
        attachment_name=_storage.usable_name(
            attachment.identifier, attachment.name
        ),
        sender=message.sender,
        alias=decision.alias,
        received_at=message.received_at,
    )
    tags = run_tags(delivery)
    if decision.feed is None:
        tags[_constants.REASON_TAG] = decision.reason
        if decision.candidates:
            tags[_constants.CANDIDATES_TAG] = ",".join(decision.candidates)
        if decision.resolvable:
            tags[_constants.RESOLVABLE_TAG] = "true"
        return dagster.RunRequest(
            job_name=targets.quarantine_job,
            run_key=_storage.run_key(feed_id, delivery.key),
            tags=tags,
        )
    return dagster.RunRequest(
        job_name=targets.feed_jobs[feed_id],
        run_key=_storage.run_key(feed_id, delivery.key),
        partition_key=delivery.received_date,
        tags=tags,
    )


def run_tags(delivery: _storage.Delivery) -> dict[str, str]:
    """A delivery's tags and the retry tags every routed run gets."""
    return {
        **delivery.to_tags(),
        "dagster/max_retries": _constants.RUN_MAX_RETRIES,
        "dagster/retry_strategy": _constants.RUN_RETRY_STRATEGY,
        _constants.RUN_RETRY_ON_STEP_FAILURE_TAG: (
            _constants.RUN_RETRY_ON_STEP_FAILURE
        ),
    }


def read_cursor(raw: Optional[str]) -> Cursor:
    """The stored cursor, or the start date if absent or unreadable.
    A naive timestamp is UTC. A lost `checked` cannot run a load twice."""
    if not raw:
        return Cursor(_constants.SENSOR_START_DATE)
    try:
        stored = json.loads(raw)
        since = _utc_moment(stored["since"])
        resume = (
            _utc_moment(stored["resume"]) if stored.get("resume") else None
        )
    except (TypeError, ValueError, KeyError, AttributeError):
        return Cursor(_constants.SENSOR_START_DATE)
    checked = stored.get("checked")
    return Cursor(
        max(since, _constants.SENSOR_START_DATE),
        None if resume is None else max(resume, _constants.SENSOR_START_DATE),
        checked if isinstance(checked, str) else None,
    )


def write_cursor(cursor: Cursor) -> str:
    """The cursor as it is stored between ticks."""
    return json.dumps(
        {
            "since": cursor.since.isoformat(),
            "resume": (
                None if cursor.resume is None else cursor.resume.isoformat()
            ),
            "checked": cursor.checked,
        },
        sort_keys=True,
    )


def _log_tick(
    context: dagster.SensorEvaluationContext,
    started: datetime.datetime,
    newest: datetime.datetime,
    page: _graph.Page,
    tick: _Tick,
) -> None:
    """Closes out a tick in the log, warning before the daemon's limit."""
    elapsed = (
        datetime.datetime.now(datetime.timezone.utc) - started
    ).total_seconds()
    context.log.info(
        "Tick read %d message(s): %d attachment(s) to load, %d quarantined, "
        "%d ignored; %d run(s) requested; cursor to %s in %.1fs%s",
        len(page.messages),
        tick.tally["load"],
        tick.tally["quarantine"],
        tick.tally["ignore"],
        len(tick.requests),
        newest.isoformat(),
        elapsed,
        "; more mail is waiting" if page.truncated else "",
    )
    if elapsed > _constants.TICK_DURATION_WARNING_SECONDS:
        context.log.warning(
            "Tick took %.1fs; the daemon abandons an evaluation after %ds "
            "and writes no cursor.",
            elapsed,
            _constants.SENSOR_EVALUATION_TIMEOUT_SECONDS,
        )


def _utc_moment(text: str) -> datetime.datetime:
    """An ISO timestamp in UTC; one without an offset is read as UTC."""
    moment = datetime.datetime.fromisoformat(text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    return moment.astimezone(datetime.timezone.utc)
