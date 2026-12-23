"""Shared constants for the seko domain.

SEKO (United States) and North American Freight Group, trading as NAFF
(Canada), email weekly freight invoices as Excel attachments to a shared
mailbox. The two carriers bill the same SharkNinja account but deliver
structurally different workbooks, so each is ingested by its own asset
chain built from the `Region` configuration below.
"""

import datetime
from typing import Final, NamedTuple

import dagster
from sharkninja.common import division

DOMAIN: Final = division.DomainName("seko")

# --- Mailbox -------------------------------------------------------------
# The mailbox is shared with unrelated feeds (DPD, Meltwater, internal
# mail), so a message qualifies only when BOTH the sender and the
# plus-alias match. The alias reaches `MAILBOX_UPN`, which is what Graph
# is addressed against.
MAILBOX_UPN: Final = "dataintegrations@sharkninja.com"
ALIAS: Final = "dataintegrations+sekodrayage@sharkninja.com"

# Earliest mail the sensor will ever consider. Deliberately a fixed date
# rather than a rolling window: a window would permanently skip anything
# older than itself if the sensor were ever stopped, redeployed, or had
# its cursor cleared. The sensor's cursor narrows this on every tick
# after the first, so the full scan happens once per deployment.
SENSOR_START_DATE: Final = datetime.datetime(
    2026, 1, 1, tzinfo=datetime.timezone.utc
)

# SEKO also bills Shevick Sales Corp. DBA Sleep On Latex, and has twice
# sent that company's invoices to this alias, from the same address and
# in the same batch as ours. The workbooks are structurally identical to
# ours, so this is the only thing that tells them apart, and every one
# is checked against it before a single row is parsed.
#
# `Region.required_name_marker` skips the obvious cases earlier, at the
# sensor, so no run is started for an invoice that was never ours. That
# is a convenience and nothing more: file naming is the carrier's
# choice and could change, whereas the account number is what the
# invoice actually says.
# Resolved at run time, not committed: AGENTS.md forbids account
# identifiers as string literals. Every environment this module runs in
# must define it; where it is unset the ownership check cannot say
# whose invoice it is looking at, and every run fails.
ACCOUNT_NUMBER_VAR: Final = "SEKO_ACCOUNT_NUMBER"

# Attachment extensions worth downloading. `.zip` is included because
# SEKO delivered eight months of US history as a single archive of 29
# workbooks; filtering to spreadsheets alone would have discarded it
# without a word.
WORKBOOK_EXTENSIONS: Final = (".xls", ".xlsx")
ARCHIVE_EXTENSIONS: Final = (".zip",)

# --- Sensor --------------------------------------------------------------
SENSOR_INTERVAL_SECONDS: Final = 300

# Every qualifying invoice found in a tick is requested, with no cap.
# A cap looks prudent and is not: the history archive holds 29 invoices,
# so any cap below that would emit part of it, leave the cursor short of
# the archive's message, and download the whole 15 MB again on the next
# tick. Dagster's run coordinator already queues beyond the deployment's
# `max_concurrent_runs`, which is the thing a cap would be for.

# Page size for the Graph message listing.
MESSAGE_PAGE_SIZE: Final = 50

# Tag read by the deployment's `tag_concurrency_limits`, if a limit is
# ever needed. No limit is configured today: Dagster queues runs beyond
# `max_concurrent_runs` rather than failing them, so an unusually large
# delivery is slow rather than broken.
CONCURRENCY_TAG: Final = "seko_invoice"

# Run-level retries. The sensor's cursor advances whether or not a run
# later succeeds, so a run that fails transiently is not re-requested;
# these retries are what covers that.
RUN_MAX_RETRIES: Final = "2"

# Retried from the beginning, not from the failed step. Dagster's default
# is FROM_FAILURE, which reloads the previous run's outputs and carries on
# where it stopped -- but this chain passes local file paths between its
# steps, and a retry runs in a new container where the previous run's
# scratch directory does not exist. A FROM_FAILURE retry would therefore
# load a path to a file that is not there and fail on every attempt,
# leaving the retries above doing nothing at all. Re-running the whole
# chain costs one more download of a small workbook, and the pre-load
# guard means a COPY that already succeeded is not repeated.
# ALL_STEPS, not FROM_FAILURE, and the difference is load-bearing. A
# retry is a new run with a new run id, so it gets its own empty working
# directory. FROM_FAILURE resumes at the step that failed and treats the
# earlier ones as already done, so nothing would ever fetch the workbook
# into the retry's directory and the resumed step would look into an
# empty folder. ALL_STEPS re-fetches, which costs one small download and
# is what makes a retry able to succeed at all. The pre-load guard stops
# a COPY that already committed from repeating.
RUN_RETRY_STRATEGY: Final = "ALL_STEPS"

# How long a finished run's working directory is kept before a later run
# sweeps it away. Nothing deletes a directory at the end of its own run:
# the asset checks read the gzipped CSV back after the table asset has
# run, and their order against it is not guaranteed, so a run tidying up
# after itself could pull a file out from under a check still reading
# it. A later run removing directories that are hours old cannot race
# anything, because a run lasts minutes.
SCRATCH_RETENTION_SECONDS: Final = 24 * 60 * 60

# How many consecutive ticks an unreadable archive may hold the sensor
# cursor back before the sensor gives up and advances past it. A
# transient Graph failure clears well inside this; a corrupt archive
# never does, and without a bound it would pin the cursor for good.
MAX_ARCHIVE_RETRY_TICKS: Final = 3

# The most a single workbook may occupy once unpacked. Archive bytes
# come from outside, and a zip's own headers cannot be trusted to say
# how much they will become, so this is counted as the bytes actually
# written. The largest invoice any carrier has sent is 0.95 MB, so this
# leaves room for sixty times that before it trips.
MAX_MEMBER_BYTES: Final = 64 * 1024 * 1024

# The most an attachment may occupy as it is downloaded, counted on the
# bytes actually received rather than on the size Graph reports. The
# member ceiling above only applies once an archive is already on disk,
# so without this a large attachment fills the worker before anything
# has looked inside it. The history archive, the largest thing either
# carrier has sent, is 15 MB.
MAX_ATTACHMENT_BYTES: Final = 256 * 1024 * 1024

# --- Graph requests ------------------------------------------------------
REQUEST_TIMEOUT_SECONDS: Final = 60
MAX_REQUEST_ATTEMPTS: Final = 5
RETRYABLE_STATUS_CODES: Final = frozenset({429, 500, 502, 503, 504})

# The daemon abandons a sensor evaluation that runs past this, and a
# tick abandoned midway writes no cursor, so the next one repeats the
# same work and overruns again. A first tick on a new deployment is the
# expensive one: it lists the mailbox back to `SENSOR_START_DATE` and
# opens the history archive. Measured at 23s against the real mailbox,
# so the warning sits well below the limit to give notice while there
# is still room, rather than once ticks have already started failing.
SENSOR_EVALUATION_TIMEOUT_SECONDS: Final = 60
TICK_DURATION_WARNING_SECONDS: Final = 30

FETCH_RETRY_POLICY: Final = dagster.RetryPolicy(
    max_retries=3,
    delay=30,
    backoff=dagster.Backoff.EXPONENTIAL,
)

# --- Parsing -------------------------------------------------------------
# Values carriers use in place of an empty numeric cell. Loaded as NULL,
# because Snowflake rejects them outright in a NUMBER column.
NULL_PLACEHOLDERS: Final = frozenset({"-", "n/a", "nan", "none"})

# Prefix pandas gives a column whose header cell is blank. NAFF ships
# real charge columns that way, so such a column is captured rather than
# dropped whenever it holds any value.
UNNAMED_COLUMN_PREFIX: Final = "Unnamed:"
UNLABELLED_CHARGE_TEMPLATE: Final = "unlabelled_charge_{number}"

# Label preceding the account number and the manifest date on a summary
# sheet. The summary is a free-form block rather than a table, so both
# are located by scanning it.
ACCOUNT_LABEL: Final = "acct#"
MANIFEST_DATE_LABEL: Final = "manifest date"

# --- Checks --------------------------------------------------------------
# A row's charge columns must sum to its subtotal. The largest deviation
# across every invoice held is $0.29, from a carrier's own arithmetic,
# while the smallest charge ever carried in an unlabelled column is $75.
# A dollar therefore ignores the carriers' rounding and still catches a
# dropped column.
CHARGE_SUM_TOLERANCE: Final = 1.00


class Region(NamedTuple):
    """One carrier's invoices, and everything that differs about them.

    Every difference between the two carriers is a field here, so the
    asset factory in `assets/_common.py` stays free of per-region
    branching and a third carrier would be a new instance rather than a
    new code path.

    Attributes:
        name: Short region code, used as the suffix of every asset name
            and of the Snowflake table.
        carrier: The carrier's name, for logging and documentation.
        senders: Lower-case sender patterns, each either a whole
            address or an `@domain` suffix. A suffix is anchored at the
            `@`, never matched loose inside the address, so a look-alike
            domain cannot satisfy it; NAFF needs the suffix form
            because it bills from individual mailboxes on one domain.
        engine: The pandas Excel engine the carrier's workbooks need.
        detail_sheets: Accepted names of the sheet holding one row per
            shipment, normalised for comparison.
        summary_sheets: Accepted names of the sheet holding the account
            number and manifest date, normalised for comparison.
        key_column: Source header of the carrier's tracking number. This
            is the field that distinguishes a shipment row from the
            padding and totals rows that share the sheet.
        subtotal_column: Source header the charge columns must sum to,
            or None where the carrier bills no subtotal and the charges
            sum to the total instead.
        total_column: Source header of the row's billed total.
        non_charge_columns: Normalised names of every column that is not
            a charge. Anything outside this set is summed by the
            reconciliation check, so a charge type nobody has seen yet
            is included automatically.
        required_name_marker: A fragment every one of this carrier's
            invoices to us carries in its file name, or None where the
            carrier's names have no such marker. Matched on a word
            boundary rather than literally, so that a separator the
            carrier changes -- `-SHA 07-06` becoming `-SHA_07-06` or
            `-SHA.xls` -- does not silently skip a real invoice. Its
            presence is a fast yes; its absence is not a no, because
            the account number on the summary sheet remains the
            authority.
        foreign_name_markers: Fragments naming an account that is known
            not to be ours. These are the only names skipped without
            opening the workbook. Anything matching neither list is
            unknown rather than foreign, so it is opened and judged on
            its account number -- a carrier changing how it names our
            invoices must not be able to make them disappear.
        max_unlabelled_charges: Blank-header charge columns the table
            reserves room for.
        header_aliases: Pairs of a normalised header the carrier has
            billed under and the declared column that charge belongs
            in. A charge a carrier spells a new way is mapped onto the
            column it already has rather than given another, because a
            header the table does not declare is dropped by the COPY.
            Every target must be a column the table declares.
        max_days_stale: Days without a successful load before the
            freshness check reports the feed as stopped.
        cadence: Human description of when invoices are expected, for
            the freshness check's message.
        data_set_def: Destination of the parsed, gzipped CSV.
        raw_data_set_def: Destination of the untouched attachment, which
            is what makes the mail safe to delete later.
    """

    name: str
    carrier: str
    senders: tuple[str, ...]
    engine: str
    detail_sheets: tuple[str, ...]
    summary_sheets: tuple[str, ...]
    key_column: str
    subtotal_column: str | None
    total_column: str
    non_charge_columns: frozenset[str]
    required_name_marker: str | None
    foreign_name_markers: tuple[str, ...]
    max_unlabelled_charges: int
    max_days_stale: int
    cadence: str
    data_set_def: division.PartitionedDataSetDef
    raw_data_set_def: division.PartitionedDataSetDef
    header_aliases: tuple[tuple[str, str], ...] = ()

    @property
    def table_name(self) -> str:
        """The Snowflake table the region's invoices are loaded into."""
        return str(self.data_set_def.data_set_name)

    @property
    def sum_target_column(self) -> str:
        """The column the row's charge columns are expected to sum to."""
        return self.subtotal_column or self.total_column


def _data_set_def(name: str) -> division.PartitionedDataSetDef:
    """Returns a partitioned data set definition in this domain."""
    return division.PartitionedDataSetDef(
        domain_name=DOMAIN, raw_data_set_name=name
    )


# Columns present on every workbook of a region and never summed as a
# charge. Held separately from `Region` only to keep the instances
# readable.
_SHARED_NON_CHARGE: Final = frozenset(
    {
        "invoice_number",
        "reference",
        "shipper_reference",
        "cons_reference",
        "ship_date",
        "service",
        "shipper",
        "consignee",
        "product",
        "pieces",
        "weight",
        "actual_weight",
        "pod_name",
        "del_date",
        "total_charge",
        "invoice_date",
    }
)

_US_NON_CHARGE: Final = _SHARED_NON_CHARGE | {
    "seko_reference",
    "shipper_address",
    "consignee_address",
    "s_city",
    "s_state",
    "s_zip",
    "c_city",
    "c_state",
    "c_zip",
}

_CA_NON_CHARGE: Final = _SHARED_NON_CHARGE | {
    "s_city",
    "s_province",
    "c_city",
    "c_province",
    "c_postal",
    "subtotal",
    "tax_code",
    "tax_percent",
    "tax",
}

UNITED_STATES: Final = Region(
    name="us",
    carrier="SEKO",
    senders=("corp.billing@sekologistics.com",),
    engine="xlrd",
    detail_sheets=("detail",),
    summary_sheets=("seko summary",),
    key_column="Seko Reference",
    subtotal_column=None,
    total_column="Total Charge",
    non_charge_columns=_US_NON_CHARGE,
    # SEKO names each invoice for the account it bills: ours is -SHA.
    # Shevick Sales Corp's are -SHE and have twice reached this alias.
    required_name_marker="-sha",
    # SEKO bills Shevick Sales Corp from the same address and has twice
    # misdirected their invoices to our alias. Named here so they are
    # skipped without a run, rather than opened and then refused.
    foreign_name_markers=("-she",),
    max_unlabelled_charges=0,
    max_days_stale=10,
    cadence="weekly, on a Monday",
    data_set_def=_data_set_def("seko_us_shipment_invoice"),
    raw_data_set_def=_data_set_def("seko_us_shipment_invoice_raw"),
)

CANADA: Final = Region(
    name="ca",
    carrier="NAFF",
    senders=("@nafreightgroup.com",),
    engine="openpyxl",
    detail_sheets=("invoice detail",),
    summary_sheets=("naff summary",),
    key_column="Shipper Reference",
    subtotal_column="Subtotal",
    total_column="Total Charge",
    non_charge_columns=_CA_NON_CHARGE,
    # NAFF's names carry no equivalent marker.
    required_name_marker=None,
    foreign_name_markers=(),
    max_unlabelled_charges=2,
    max_days_stale=10,
    cadence="weekly, on a Friday",
    data_set_def=_data_set_def("seko_ca_shipment_invoice"),
    raw_data_set_def=_data_set_def("seko_ca_shipment_invoice_raw"),
    # NAFF's beyond-charge headers vary between invoices, and a header the
    # table does not declare is dropped by the COPY, so `Beyond
    # Delivery/Pickup` is mapped onto `beyond_delivery`. It is read as the
    # delivery charge from its name; NAFF has not confirmed it.
    header_aliases=(("beyond_delivery_pickup", "beyond_delivery"),),
)

REGIONS: Final = (UNITED_STATES, CANADA)
