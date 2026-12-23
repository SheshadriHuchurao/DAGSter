"""The asset chain each carrier's invoices travel, built per region.

One factory produces both chains. Everything that differs between SEKO
and NAFF is a field on `_constants.Region`, so this module has no
per-carrier branching and a third carrier would be a new instance
rather than a new code path.

The chain is the repo's usual source -> S3 -> Snowflake shape with one
addition: the untouched workbook is copied to S3 before it is parsed.
A mailbox is not an archive: mail is retained at somebody else's
discretion and can be moved or deleted without notice, so the source
bytes are kept where we control them. That preserves the evidence --
what the carrier actually sent, against what we parsed from it -- and
is the precondition for reprocessing. It is not by itself a recovery
path: this chain always fetches from the mailbox, so replaying a
retained workbook through it would need an asset that reads the
retained object, which does not exist yet.
"""

import dataclasses
import functools
import hashlib
import logging
import pathlib
import re
import shutil
import time
import zipfile
from typing import Any, Final, NamedTuple, Union

import dagster_snowflake
import pandas as pd
from dagster_aws import s3

import dagster
from sharkninja.common import constants, division
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.seko import _constants, email
from sharkninja.seko.assets import _parsing

# A date column, not merely a column whose name contains "date":
# `last_update` would otherwise match.
_DATE_COLUMN: Final = re.compile(r"(^|_)date(_|$)")

# Run tags the sensor sets. The asset re-derives everything else, so a
# run launched by hand needs only these.
MESSAGE_TAG: Final = "seko_message_id"
ATTACHMENT_TAG: Final = "seko_attachment_id"
ATTACHMENT_NAME_TAG: Final = "seko_attachment_name"
MEMBER_TAG: Final = "seko_archive_member"
INVOICE_TAG: Final = "seko_invoice_name"
# Set by hand to load an invoice the table already holds. A carrier that
# re-issues a correction under the original file name is otherwise
# unloadable by any route: the sensor drops the run key as a repeat, and
# the pre-load guard below stops a manual run. The rows it already holds
# are not removed, so whoever sets this is saying they will reconcile the
# two copies downstream.
FORCE_RELOAD_TAG: Final = "seko_force_reload"

_DOWNLOAD_DIR: Final = pathlib.Path("./tmp_seko")

# Characters that are awkward in an S3 key or a Snowflake file literal.
# Invoice names carry currency symbols, commas and brackets.
_UNSAFE: Final = re.compile(r"[^A-Za-z0-9._-]+")

# Snowflake hands a result row back as a mapping or a tuple, depending
# on the cursor in use.
_Row = Union[dict[Any, Any], tuple[Any, ...]]


class _AssetNames(NamedTuple):
    """The five asset names making up one region's chain."""

    local: str
    raw_in_s3: str
    gzipped: str
    in_s3: str
    snowflake_table: str


@dataclasses.dataclass(frozen=True, kw_only=True)
class SekoInvoicePartitionDef(division.PartitionDef):
    """One invoice, keyed by the file name the carrier gave it.

    Attributes:
        file_stem: The invoice's file name without its extension.
    """

    file_stem: str

    def __post_init__(self) -> None:
        """Sets the partition's paths.

        The extension is appended rather than substituted. Invoice names
        end in an amount, so `pathlib.with_suffix` would read `.59` as
        an extension and replace it, losing part of the name and
        colliding two invoices whose amounts share a whole-dollar part.
        """
        path_tail = pathlib.Path(f"{self.file_stem}{self.extension}")
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


def build_invoice_assets(
    region: _constants.Region,
) -> list[dagster.AssetsDefinition]:
    """The five assets carrying one region's invoices to Snowflake.

    Args:
        region: The carrier's configuration.

    Returns:
        The assets, in dependency order.
    """
    stem = f"seko_{region.name}_shipment_invoice"
    names = _AssetNames(
        local=f"{stem}_local",
        raw_in_s3=f"{stem}_raw_in_s3",
        gzipped=f"{stem}_gzipped",
        in_s3=f"{stem}_in_s3",
        snowflake_table=f"{stem}_snowflake_table",
    )

    @dagster.asset(
        name=names.local,
        compute_kind=constants.S3,
        retry_policy=_constants.FETCH_RETRY_POLICY,
        description=(
            f"One {region.carrier} invoice workbook on the local file "
            "system, fetched from the mailbox."
        ),
    )
    def invoice_local(
        context: dagster.AssetExecutionContext,
        seko_mail_resource: email.Resource,
    ) -> None:
        sweep_stale_scratch(context.log)
        workbook_path = _fetch_workbook(context, seko_mail_resource)
        # Before the next asset retains a copy in S3. The carrier bills
        # more than one company from this address and has misdirected
        # another company's invoice to our alias; Canada has no marker
        # in the file name, so the account number on the summary sheet
        # is the only thing that catches it. Verified here rather than
        # at parse time so their customer names and addresses are never
        # written to our bucket at all.
        verify_account(workbook_path, region, context.log)

    @dagster.asset(
        name=names.raw_in_s3,
        compute_kind=constants.S3,
        deps=[dagster.AssetKey(names.local)],
        description=(
            f"The untouched {region.carrier} workbook in S3. Keeps the "
            "bytes as the carrier sent them, against what was parsed "
            "from them; nothing reads it back yet."
        ),
    )
    def invoice_raw_in_s3(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
    ) -> None:
        workbook_path = written_earlier(
            workbook_path_for(context.run), names.local
        )
        # The key carries a digest of the bytes, not the name alone.
        # A carrier re-issuing a correction under the original file
        # name is a flow this module supports, and a name-only key
        # would overwrite the invoice this asset exists to preserve.
        # Identical bytes still land on one key, so a re-delivery of
        # the same invoice does not accumulate copies.
        # Streamed, not read whole. Downloads are bounded at 256 MB and
        # nothing caps how many invoices run at once, so reading each
        # workbook into memory purely to hash it would undo the point of
        # streaming it to disk in the first place.
        with workbook_path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        partition_def = SekoInvoicePartitionDef(
            data_set_def=region.raw_data_set_def,
            file_stem=f"{safe_stem(workbook_path.name)}-{digest[:12]}",
            extension=workbook_path.suffix,
        )
        utils.upload_file_to_s3(s3_resource, partition_def, workbook_path)
        context.log.info(
            "Retained the original workbook at %s", partition_def.path
        )

    @dagster.asset(
        name=names.gzipped,
        deps=[
            dagster.AssetKey(names.local),
            dagster.AssetKey(names.raw_in_s3),
        ],
        description=(
            f"One {region.carrier} invoice's shipment rows as a gzipped "
            "CSV, with the carrier's own column names preserved."
        ),
    )
    def invoice_gzipped(
        context: dagster.AssetExecutionContext,
    ) -> None:
        workbook_path = written_earlier(
            workbook_path_for(context.run), names.local
        )
        frame = parse_workbook(context.log, workbook_path, region)
        gzipped_path = gzipped_path_for(context.run)
        utils.write_data_frame_to_csv(frame, gzipped_path.with_suffix(""))
        # Deterministic: Snowflake's COPY history keys on the object's
        # ETag, so identical content must compress to identical bytes
        # for a reload of the same key to be skipped. The ordinary
        # `gzip_file` stamps the current time into the header, which
        # makes every rewrite a different object and every reload a
        # fresh COPY of rows the table already holds.
        gzipped = utils.gzip_file_deterministically(
            gzipped_path.with_suffix("")
        )
        context.log.info(
            "Wrote %d row(s) to %s (%d bytes)",
            len(frame),
            gzipped,
            gzipped.stat().st_size,
        )

    @dagster.asset(
        name=names.in_s3,
        compute_kind=constants.S3,
        deps=[dagster.AssetKey(names.gzipped)],
        description=(
            f"One {region.carrier} invoice's gzipped CSV in the S3 "
            "bucket Snowflake stages from."
        ),
    )
    def invoice_in_s3(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
    ) -> None:
        gzipped_path = written_earlier(
            gzipped_path_for(context.run), names.gzipped
        )
        utils.upload_file_to_s3(
            s3_resource, _partition_def(region, gzipped_path), gzipped_path
        )
        context.log.info(
            "Uploaded %s to %s",
            gzipped_path.name,
            _partition_def(region, gzipped_path).path,
        )

    @dagster.asset(
        name=names.snowflake_table,
        compute_kind=constants.SNOWFLAKE,
        deps=[
            dagster.AssetKey(names.gzipped),
            dagster.AssetKey(names.in_s3),
        ],
        description=(
            f"The Snowflake table holding every {region.carrier} "
            "shipment line billed to SharkNinja."
        ),
    )
    def invoice_snowflake_table(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: dagster_snowflake.SnowflakeResource,
    ) -> None:
        gzipped_path = written_earlier(
            gzipped_path_for(context.run), names.gzipped
        )
        partition_def = _partition_def(region, gzipped_path)
        invoice_name = file_name_for(required_tag(context, INVOICE_TAG))
        with snowflake.get_connection() as connection:
            # The concrete `Client` rather than a `BaseClient`
            # subclass: its `create_stage` pins the stage to
            # `constants.BUCKET`, which is the bucket the legacy
            # `s3_resource` writes to. Uploading through
            # `new_s3_resource` instead would leave the stage
            # pointing at a bucket the file is not in, and the COPY
            # would report success having loaded nothing.
            client = sn_snowflake.Client(
                context.log, s3_resource, region.data_set_def, connection
            )
            # The full table setup, not just the schema, although
            # `copy_file_into_table` performs it again below. The guard
            # query reads the table, and on the first invoice a
            # deployment ever loads the table does not exist yet:
            # selecting from it raises "does not exist or not
            # authorized" and the run dies before it can copy anything.
            # The repeated setup is the cost of the guard being able to
            # ask its question at all.
            client.create_table_declare_schema()
            already = _rows_already_loaded(client, region, invoice_name)
            forced = context.run.tags.get(FORCE_RELOAD_TAG, "").lower() in (
                "1",
                "true",
                "yes",
            )
            if already and forced:
                context.log.warning(
                    "%s already holds %d row(s) from %r, but %s is set: "
                    "loading it again. The table is append-only, so both "
                    "copies will be present and need reconciling "
                    "downstream.",
                    region.table_name,
                    already,
                    invoice_name,
                    FORCE_RELOAD_TAG,
                )
            elif already:
                context.log.warning(
                    "Skipping the load: %s already holds %d row(s) from "
                    "%r. The table is append-only, so copying it again "
                    "would double the invoice. Set %s on a manual run to "
                    "load it anyway, for a correction the carrier "
                    "re-issued under the same name.",
                    region.table_name,
                    already,
                    invoice_name,
                    FORCE_RELOAD_TAG,
                )
                return
            context.log.info(
                "Loading %s into %s", gzipped_path.name, region.table_name
            )
            client.copy_file_into_table(
                invoice_name,
                partition_def,
                local_file_path=gzipped_path,
            )
            _log_rows_loaded(context, client, region, invoice_name, already)

    return [
        invoice_local,
        invoice_raw_in_s3,
        invoice_gzipped,
        invoice_in_s3,
        invoice_snowflake_table,
    ]


def _distinguisher(name: str) -> str:
    """A short digest of a name, for telling reduced names apart.

    The reduction below maps every awkward character to an underscore,
    which is not reversible: two invoices whose names differ only in
    such characters reduce to the same text. That text is both the run
    key and `_file_name`, so a collision would have the sensor treat
    two invoices as one and the pre-load guard skip the second after the
    first landed -- an invoice lost with no run having failed. Carrying
    a digest of the name as sent keeps the reduction readable while
    making it injective in practice.
    """
    return hashlib.sha256(name.strip().encode()).hexdigest()[:8]


def safe_stem(name: str) -> str:
    """A file name reduced to characters safe in a key or literal."""
    stem = pathlib.PurePosixPath(name.strip()).stem
    reduced = _UNSAFE.sub("_", stem).strip("_")
    return f"{reduced}-{_distinguisher(stem)}"


def file_name_for(invoice_name: str) -> str:
    """The value an invoice's rows carry as `_file_name`.

    Reduced to the characters a file name needs, for two reasons. It is
    interpolated into Snowflake string literals, and the repo's
    `escape_sql_literal` only doubles quotes, which Snowflake's own
    backslash escapes defeat; a carrier that named an attachment with a
    backslash would corrupt the statement. And it is the value both the
    pre-load guard and the duplicate check compare on, so it has to be
    derived the same way every time rather than carry whatever
    punctuation the carrier used.
    """
    name = pathlib.PurePosixPath(invoice_name).name
    return f"{safe_stem(name)}{pathlib.PurePosixPath(name).suffix}"


def run_key_for(region_name: str, name: str) -> str:
    """The run key identifying one invoice, wherever it arrived from.

    Keyed on the file name rather than the message, because three
    invoices were delivered twice: once on their own and again inside
    the history archive, under byte-identical names. A message-scoped
    key would treat those as different work and load each of them
    twice.

    Namespaced by carrier, because one sensor serves both jobs and a
    run key is unique to the sensor rather than to the job it targets.
    Two carriers naming a file alike would otherwise share a key, and
    whichever was seen second would be dropped -- inside the tick by
    the request map, and afterwards by Dagster.
    """
    full = pathlib.PurePosixPath(name.strip()).name
    stem = _UNSAFE.sub("_", full).lower()
    return f"{region_name}:{stem}-{_distinguisher(full)}"


def sweep_stale_scratch(logger: logging.Logger) -> int:
    """Removes working directories left behind by older runs.

    A run does not delete its own directory. The asset checks read the
    gzipped CSV back, and their ordering against the table asset is not
    guaranteed, so a run tidying up after itself could take a file away
    from a check still reading it. Sweeping on the way in avoids that
    entirely: anything older than the retention window belongs to a run
    that finished long ago, since a run lasts minutes.

    Returns:
        How many directories were removed.
    """
    cutoff = time.time() - _constants.SCRATCH_RETENTION_SECONDS
    removed = 0
    for entry in _DOWNLOAD_DIR.glob("*"):
        try:
            if entry.is_dir() and entry.stat().st_mtime < cutoff:
                shutil.rmtree(entry, ignore_errors=True)
                removed += 1
        except OSError:
            # A directory disappearing underneath the sweep is the
            # sweep's own outcome arriving from another run, not a
            # problem worth failing an invoice over.
            continue
    if removed:
        logger.info(
            "Removed %d working director(ies) older than %d hour(s)",
            removed,
            _constants.SCRATCH_RETENTION_SECONDS // 3600,
        )
    return removed


def scratch_dir(run_id: str) -> pathlib.Path:
    """This run's own working directory.

    Per run, so that invoices being processed at the same time cannot
    overwrite one another's files. Nothing deletes it, matching the
    other modules here; a run id keeps the contents traceable.
    """
    return _DOWNLOAD_DIR / run_id


def written_earlier(path: pathlib.Path, by_asset: str) -> pathlib.Path:
    """The path, or a failure naming the assumption that has broken.

    The chain hands files between its assets through the local disk, so
    it takes for granted that every step of a run shares one machine.
    That holds under Dagster's default executor, which runs steps as
    subprocesses, and it is what the whole chain rests on: configure a
    step-isolating executor and the file would have to travel through S3
    instead. Nothing in Dagster announces that change, so the first sign
    would be a bare FileNotFoundError deep in a run. This says what was
    assumed, so the answer is in the failure rather than in someone's
    memory of this module.
    """
    if path.exists():
        return path
    raise dagster.Failure(
        f"{path.name!r} is not in this run's working directory. "
        f"{by_asset!r} writes it earlier in this same run, and the "
        "steps of a run share one machine under Dagster's default "
        "executor. If a step-isolating executor has been configured "
        "for this job, this chain cannot hand files over on local disk "
        "and would have to stage them through S3. The likelier cause is "
        "a re-execution from failure: that is a new run with its own "
        "empty directory, and the steps it skips are the ones that fill "
        "it. Re-run the whole job instead, which re-fetches."
    )


def workbook_path_for(run: dagster.DagsterRun) -> pathlib.Path:
    """Where this run's invoice workbook lives on disk.

    Derived from the run rather than handed along the chain. Dagster
    stores a value passed between assets under the asset's own key, and
    these assets carry no partition, so every run of a job writes that
    one key: with invoices running at the same time, the last writer
    wins and the others read a path belonging to a run that is not
    theirs. The run id is unique, so deriving the path makes that
    impossible rather than unlikely.

    Raises:
        dagster.Failure: If the run carries no invoice name, for the
            same reason `gzipped_path_for` does.
    """
    return scratch_dir(run.run_id) / _invoice_file_name(run)


def _invoice_file_name(run: dagster.DagsterRun) -> str:
    """The bare file name this run's invoice arrived under."""
    invoice = run.tags.get(INVOICE_TAG)
    if not invoice:
        raise dagster.Failure(
            f"Run tag {INVOICE_TAG!r} is missing. This asset is launched "
            "by the seko invoice sensor, which sets it; materialising it "
            "by hand means supplying the tags the sensor would have."
        )
    return pathlib.PurePosixPath(invoice).name


def gzipped_path_for(run: dagster.DagsterRun) -> pathlib.Path:
    """Where this run writes its gzipped CSV.

    Derived from the run's tags rather than passed along the chain, so
    that a check can find the file without the asset having to hand it
    over.

    Raises:
        dagster.Failure: If the run carries no invoice name. Falling
            back to a default here would put rows in Snowflake under a
            `_file_name` that neither the pre-load guard nor the
            duplicate check can match, so a later correct run would
            load the invoice a second time without anything noticing.
    """
    invoice = run.tags.get(INVOICE_TAG)
    if not invoice:
        raise dagster.Failure(
            f"Run tag {INVOICE_TAG!r} is missing. This asset is launched "
            "by the seko invoice sensor, which sets it; materialising it "
            "by hand means supplying the tags the sensor would have."
        )
    name = f"{safe_stem(invoice)}{division.COMPRESSED_CSV}"
    return scratch_dir(run.run_id) / name


def _ours() -> str:
    """The account number SharkNinja is billed under.

    Read from the environment rather than committed: AGENTS.md forbids
    account identifiers as string literals. An invoice is rejected when
    it does not match, so an unset variable has to fail loudly rather
    than compare against an empty string and reject everything with a
    confusing message.
    """
    account = dagster.EnvVar(_constants.ACCOUNT_NUMBER_VAR).get_value()
    if not account:
        raise dagster.Failure(
            f"{_constants.ACCOUNT_NUMBER_VAR} is not set, so there is no "
            "way to tell whose invoice this is. It must be provisioned "
            "in every environment this module runs in."
        )
    return account


def _assert_account_is_ours(cells: list[str], file_name: str) -> None:
    """Fails unless the summary sheet bills SharkNinja's account.

    Raises:
        dagster.Failure: If the sheet carries no account number, or one
            that is not ours.
    """
    account = _parsing.account_number(cells)
    if account is None:
        raise dagster.Failure(
            f"No account number on the summary sheet of {file_name!r}. "
            "Without it there is no way to tell whose invoice this is."
        )
    if account != _ours():
        raise dagster.Failure(
            f"{file_name!r} bills account {account!r}, which is not "
            "SharkNinja's. The carrier has sent another company's "
            "invoice to our alias; it holds that company's customer "
            "names and addresses and must not be loaded. Raise the "
            "misdirection with the carrier."
        )


def verify_account(
    path: pathlib.Path,
    region: _constants.Region,
    logger: logging.Logger,
) -> None:
    """Fails unless the workbook bills SharkNinja, reading only its
    summary sheet.

    Costs one extra open of a small workbook, which buys the guarantee
    that another company's invoice is rejected before any part of it is
    retained.
    """
    try:
        with pd.ExcelFile(path, engine=region.engine) as workbook:
            summary = _parsing.resolve_sheet(
                list(workbook.sheet_names), region.summary_sheets, "summary"
            )
    except ValueError as error:
        raise dagster.Failure(
            f"Could not read {path.name!r} as a {region.carrier} invoice: "
            f"{error}"
        ) from error
    _assert_account_is_ours(
        _parsing.summary_text(
            _parsing.read_sheet(path, region.engine, summary, header=None)
        ),
        path.name,
    )
    logger.info("%r bills our account", path.name)


def parse_workbook(
    logger: logging.Logger,
    path: pathlib.Path,
    region: _constants.Region,
) -> pd.DataFrame:
    """One workbook's shipment rows, ready to be written as CSV.

    Raises:
        dagster.Failure: The workbook belongs to another company, is
            missing a sheet we need, or carries no manifest date. Each
            means loading it would be worse than stopping.
    """
    try:
        with pd.ExcelFile(path, engine=region.engine) as workbook:
            sheets = list(workbook.sheet_names)
            detail = _parsing.resolve_sheet(
                sheets, region.detail_sheets, "detail"
            )
            summary = _parsing.resolve_sheet(
                sheets, region.summary_sheets, "summary"
            )
    except ValueError as error:
        raise dagster.Failure(
            f"Could not read {path.name!r} as a {region.carrier} invoice: "
            f"{error}"
        ) from error
    logger.info(
        "Reading %r: detail sheet %r, summary sheet %r",
        path.name,
        detail,
        summary,
    )

    cells = _parsing.summary_text(
        _parsing.read_sheet(path, region.engine, summary, header=None)
    )
    _assert_account_is_ours(cells, path.name)

    invoice_date = _parsing.value_after_label(
        cells, _constants.MANIFEST_DATE_LABEL
    )
    if not invoice_date:
        raise dagster.Failure(
            f"No manifest date on the summary sheet of {path.name!r}; the "
            "detail sheet carries no date of its own."
        )

    # Both of these raise a bare ValueError on schema drift -- a
    # duplicated header, or a key column that is not there at all --
    # which are the two likeliest ways a carrier's format change shows
    # up. Wrapped so they read as an operator-facing failure naming the
    # file, rather than as an unhandled traceback.
    try:
        frame = _parsing.read_sheet(path, region.engine, detail)
        frame = _parsing.prepare_headers(
            frame, region.max_unlabelled_charges, logger, region.header_aliases
        )
        frame = _parsing.drop_non_shipment_rows(
            frame, _parsing.normalise_column(region.key_column), logger
        )
    except ValueError as error:
        raise dagster.Failure(
            f"Could not read the detail sheet of {path.name!r} as a "
            f"{region.carrier} invoice: {error}"
        ) from error
    parsed_date = _parsing.to_date(invoice_date)
    if parsed_date is None:
        raise dagster.Failure(
            f"The manifest date on {path.name!r} reads {invoice_date!r}, "
            "which is not a date. Every row takes its invoice date from "
            "this one cell, so none of them can be dated."
        )
    frame = _parsing.nullify_placeholders(frame)
    frame = _normalise_dates(frame, logger, path.name)
    frame = _normalise_numbers(frame, region, logger, path.name)
    frame = frame.assign(invoice_date=parsed_date)
    # The billed total belongs in the log, not only in the table. SEKO
    # write the invoice total into the file name, so this is the one
    # number that can be reconciled against the carrier's own figure
    # without opening Snowflake -- which is exactly what is wanted while
    # the pipeline is being watched week by week.
    target = _parsing.normalise_column(region.sum_target_column)
    billed = (
        frame[target].sum(skipna=True) if target in frame.columns else None
    )
    logger.info(
        "Parsed %d shipment row(s) from %r, invoice date %s, %s %s",
        len(frame),
        path.name,
        parsed_date,
        region.sum_target_column.lower(),
        f"{billed:,.2f}" if billed is not None else "not on this invoice",
    )
    return frame


def _partition_def(
    region: _constants.Region, gzipped_path: pathlib.Path
) -> SekoInvoicePartitionDef:
    """Where one invoice's gzipped CSV belongs in S3."""
    # The name this file was written under is already a safe stem, so it
    # is only stripped of its extension here. Passing it through
    # `safe_stem` a second time would read the cents in `17_621.90` as an
    # extension and drop them, and the COPY would look for a key that was
    # never uploaded.
    return SekoInvoicePartitionDef(
        data_set_def=region.data_set_def,
        file_stem=gzipped_path.name.removesuffix(division.COMPRESSED_CSV),
    )


def required_tag(
    context: (
        dagster.AssetExecutionContext | dagster.AssetCheckExecutionContext
    ),
    name: str,
) -> str:
    """One run tag, or a failure naming what should have set it."""
    value = context.run.tags.get(name)
    if not value:
        raise dagster.Failure(
            f"Run tag {name!r} is missing. This asset is launched by the "
            "seko invoice sensor, which sets it; materialising it by hand "
            "means supplying the tags the sensor would have."
        )
    return value


def _fetch_workbook(
    context: dagster.AssetExecutionContext,
    mail: email.Resource,
) -> pathlib.Path:
    """The invoice workbook this run is for, on the local disk."""
    message_id = required_tag(context, MESSAGE_TAG)
    attachment = email.Attachment(
        identifier=required_tag(context, ATTACHMENT_TAG),
        name=required_tag(context, ATTACHMENT_NAME_TAG),
        size=0,
    )
    member = context.run.tags.get(MEMBER_TAG)
    scratch = scratch_dir(context.run_id)
    context.log.info(
        "Fetching %r from message %s%s",
        attachment.clean_name,
        message_id,
        f" (archive member {member!r})" if member else "",
    )
    downloaded = mail.download_attachment(
        message_id,
        attachment,
        scratch,
        context.log,
    )
    fetched = (
        downloaded
        if not member
        else _extract_member(downloaded, member, scratch, context.log)
    )
    # The name the carrier sent is what the run is tagged with, so these
    # already agree; normalising anyway means a change to either one
    # cannot silently leave the downstream assets looking elsewhere.
    target = workbook_path_for(context.run)
    if fetched != target:
        fetched.replace(target)
    return target


class _MemberTooLarge(Exception):
    """A member unpacked past the ceiling and was abandoned."""


def _extract_member(
    archive_path: pathlib.Path,
    member: str,
    scratch: pathlib.Path,
    logger: logging.Logger,
) -> pathlib.Path:
    """One workbook streamed out of a downloaded archive.

    Streamed rather than read whole: the history archive is 15 MB of
    compressed workbooks, and holding it in memory to reach one of them
    costs about twenty times what streaming does.

    Stopped at `MAX_MEMBER_BYTES`, counted as the bytes actually
    written. A zip states its own uncompressed sizes and an archive is
    outside input, so those headers cannot be the limit -- a member that
    claims to be small and expands without end would fill the worker's
    disk and take every run sharing it down.

    Raises:
        dagster.Failure: If the member cannot be read, or unpacks past
            the ceiling.
    """
    try:
        with zipfile.ZipFile(archive_path) as archive:
            target = scratch / pathlib.PurePosixPath(member).name
            written = 0
            with archive.open(member) as source, target.open("wb") as sink:
                while True:
                    chunk = source.read(1024 * 256)
                    if not chunk:
                        break
                    written += len(chunk)
                    if written > _constants.MAX_MEMBER_BYTES:
                        raise _MemberTooLarge(
                            f"{member!r} in {archive_path.name!r} unpacks "
                            f"past {_constants.MAX_MEMBER_BYTES} bytes"
                        )
                    sink.write(chunk)
    except _MemberTooLarge as error:
        target.unlink(missing_ok=True)
        raise dagster.Failure(
            f"{error}. No invoice this carrier has sent comes close, so "
            "the archive is malformed or not what it claims to be; it "
            "has not been unpacked."
        ) from error
    except (zipfile.BadZipFile, KeyError) as error:
        raise dagster.Failure(
            f"Could not read {member!r} from {archive_path.name!r}: {error}"
        ) from error
    logger.info("Extracted %r (%d bytes)", target.name, target.stat().st_size)
    return target


# A column the table declares as a number, read from the DDL so that the
# two cannot drift: a charge type added to the table is rescued below
# from the moment it is declared, without a second list to maintain.
_NUMBER_COLUMN: Final = re.compile(
    r"^[ ]{4}([a-z_][a-z0-9_]*)[ ]+NUMBER[(]",
    re.MULTILINE | re.IGNORECASE,
)


@functools.lru_cache(maxsize=None)
def numeric_columns(table_name: str) -> frozenset[str]:
    """Every column the table declares as a number."""
    path = (
        pathlib.Path(__file__).parent.parent
        / "sql"
        / f"create_table_{table_name}.sql"
    )
    return frozenset(_NUMBER_COLUMN.findall(path.read_text(encoding="utf-8")))


def _normalise_numbers(
    frame: pd.DataFrame,
    region: _constants.Region,
    logger: logging.Logger,
    file_name: str,
) -> pd.DataFrame:
    """The frame with every numeric column written as a number.

    The same bargain `_normalise_dates` makes, for the other half of the
    table. Snowflake rejects the whole COPY over one cell it cannot read,
    so a charge written `(120.00)` as a credit, or `$1,234.56` in a cell
    someone formatted as text, would cost the entire invoice. Converting
    here costs one field instead.

    Nulling a charge silently would be its own problem, which is why the
    reconciliation check exists: a charge dropped here no longer sums to
    the invoice's own total, so the check goes red rather than the number
    quietly going missing.
    """
    declared = numeric_columns(region.table_name)
    for column in [c for c in frame.columns if c in declared]:
        converted = frame[column].map(_parsing.to_number)
        unreadable = [
            str(value)
            for value, result in zip(frame[column], converted)
            if result is None and str(value).strip() not in ("", "None")
        ]
        if unreadable:
            # Count and column only, for the same reason as the dates.
            logger.warning(
                "Dropped %d unreadable %s value(s) from %r; the carrier "
                "wrote something that is not a number",
                len(unreadable),
                column,
                file_name,
            )
        frame[column] = converted
    return frame


def _normalise_dates(
    frame: pd.DataFrame, logger: logging.Logger, file_name: str
) -> pd.DataFrame:
    """The frame with every date column written as an ISO date.

    The carriers mostly write `YYYY-MM-DD`, but not always: one invoice
    ships on `19-02-2026` and another delivers on `06-31-2026`. Snowflake
    rejects the whole COPY over a single cell it cannot read, so each one
    is converted here and anything left unreadable becomes NULL, which
    costs one field rather than the entire invoice.
    """
    for column in [c for c in frame.columns if _DATE_COLUMN.search(c)]:
        converted = frame[column].map(_parsing.to_date)
        unreadable = [
            str(value)
            for value, result in zip(frame[column], converted)
            if result is None and str(value).strip() not in ("", "None")
        ]
        if unreadable:
            # The count and the column, never the value. A shifted
            # workbook puts a consignee's name or address in a column
            # this reads, and a sample would carry it into the logs.
            logger.warning(
                "Dropped %d unreadable %s value(s) from %r; the carrier "
                "wrote something that is not a date",
                len(unreadable),
                column,
                file_name,
            )
        frame[column] = converted
    return frame


def _rows_already_loaded(
    client: sn_snowflake.Client,
    region: _constants.Region,
    invoice_name: str,
) -> int:
    """How many rows this invoice has already contributed.

    Asked of the table itself, immediately before the copy, because
    that is the only question whose answer cannot go stale. The run key
    stops the sensor requesting the same invoice twice, but it lives in
    the Dagster instance rather than in Snowflake: clearing it, running
    against a fresh instance, or materialising the asset by hand all
    leave the run key with nothing to say, and this table has no
    primary key to fall back on.
    """
    return _first_count(
        client.execute_domain_script(
            "loaded_row_count",
            {"table_name": region.table_name, "file_name": invoice_name},
        )
    )


def _first_count(rows: list[_Row]) -> int:
    """The first column of the first row, as a count."""
    for row in rows:
        values = list(row.values()) if isinstance(row, dict) else list(row)
        if values:
            return int(values[0] or 0)
    return 0


def _log_rows_loaded(
    context: dagster.AssetExecutionContext,
    client: sn_snowflake.Client,
    region: _constants.Region,
    invoice_name: str,
    before: int,
) -> None:
    """Reports how many rows this COPY added, and to what.

    Measured across the COPY, not as the table's total for this
    invoice. The total is whatever the table holds under this
    `_file_name` however it got there, so on a forced reload of an
    invoice already present it reports rows that were there all along
    and reads as success whether or not this COPY appended anything.

    Read back from the table rather than from the COPY's own result,
    which `copy_file_into_table` does not return to its caller.

    Raises:
        dagster.Failure: If the COPY added nothing. The COPY carries no
            FORCE, so Snowflake skips an object whose ETag is already in
            its load history: re-copying an unchanged invoice does
            nothing, which is also why a delete-the-rows-and-rerun
            recovery does nothing. A workbook that yielded no shipment
            rows lands here too. Either way the run must not report an
            invoice as landed when none of it did, and no table check
            can see it -- zero load events reads the same as never
            loaded.
    """
    loaded = _rows_already_loaded(client, region, invoice_name) - before
    if loaded > 0:
        context.log.info(
            "Loaded %d row(s) from %r into %s.%s",
            loaded,
            invoice_name,
            str(_constants.DOMAIN).upper(),
            region.table_name.upper(),
        )
    else:
        raise dagster.Failure(
            f"The COPY of {invoice_name!r} added no rows to "
            f"{region.table_name}; it held {before} before and holds "
            "the same now. Either the workbook carried no shipment "
            "rows, or its contents are unchanged and Snowflake skipped "
            "an object already in its load history. In the second case "
            "the invoice has to reach the stage as different bytes "
            "before it will load again -- re-running this asset will "
            "not do it, and neither will deleting the rows by hand. "
            "Letting the run succeed here would report an invoice as "
            "landed when none of it did."
        )
