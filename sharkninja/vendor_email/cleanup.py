"""Daily, PROD only: permanently deletes all vendor mailbox mail older than
the age, loaded or not. The only code that writes to the mailbox."""

import collections
import datetime
import logging
from typing import Final, NamedTuple

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import _constants, _graph

JOB_NAME: Final = "vendor_email_mailbox_cleanup"


class CleanupConfig(dagster.Config):
    """How old mail must be to delete, and whether to only log."""

    min_age_days: int = _constants.CLEANUP_MIN_AGE_DAYS
    dry_run: bool = _constants.CLEANUP_DRY_RUN


class Outcome(NamedTuple):
    """What one cleanup did, by message."""

    deleted: int
    would_delete: int
    gone: int


@dagster.op(
    name="delete_old_mail",
    pool=_constants.GRAPH_POOL,
    # A retry lists the mailbox again. Deleted mail is no longer listed.
    retry_policy=_constants.LOAD_RETRY_POLICY,
)
def delete_old_mail(
    context: dagster.OpExecutionContext,
    config: CleanupConfig,
    vendor_email_mover: _graph.MailMover,
) -> None:
    """Permanently deletes every message older than the configured age."""
    if env_id.environment != env_id.Environment.PROD:
        context.log.warning(
            "Mailbox cleanup runs only in PROD; this is %s, so nothing was "
            "read or deleted.",
            env_id.environment.value,
        )
        return
    if config.min_age_days < _constants.CLEANUP_MIN_AGE_FLOOR_DAYS:
        raise dagster.Failure(
            f"min_age_days={config.min_age_days} is below the floor of "
            f"{_constants.CLEANUP_MIN_AGE_FLOOR_DAYS}; nothing was deleted."
        )
    outcome = clean(vendor_email_mover, config, context.log)
    context.log.info(
        "Mailbox cleanup (%s): %s",
        "dry run" if config.dry_run else "live",
        outcome._asdict(),
    )


# Built from the op's definition. An `@job` body calls the op with no
# arguments. Pylint rejects that as E1120, and the repo allows no disable.
vendor_email_mailbox_cleanup = dagster.GraphDefinition(
    name=JOB_NAME,
    node_defs=[delete_old_mail],
    description=(
        "Permanently deletes every vendor mailbox message older than the "
        "configured age, in any folder, loaded or not. PROD only."
    ),
).to_job(
    name=JOB_NAME,
    tags={"domain": str(_constants.DOMAIN)},
    executor_def=dagster.in_process_executor,
)


def clean(
    mover: _graph.MailMover,
    config: CleanupConfig,
    logger: logging.Logger,
) -> Outcome:
    """Deletes, unless dry, every message received before the cutoff."""
    cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(
        days=config.min_age_days
    )
    counts: collections.Counter[str] = collections.Counter()
    for message_id in mover.list_received_before(cutoff, logger):
        if config.dry_run:
            logger.info("Dry run: would delete message %s", message_id)
            counts["would_delete"] += 1
        elif mover.delete_permanently(message_id, logger):
            # A permanent delete cannot be undone, so each one is on record.
            logger.info("Deleted message %s permanently", message_id)
            counts["deleted"] += 1
        else:
            counts["gone"] += 1
    return Outcome(counts["deleted"], counts["would_delete"], counts["gone"])
