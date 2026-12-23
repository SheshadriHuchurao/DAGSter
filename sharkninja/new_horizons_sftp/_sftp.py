"""SFTP fetch helpers for the New Horizons SFTP pipeline.

Reads a New Horizons export from the SFTP drop straight into a pandas
DataFrame in memory (no local disk), applying the per-source parsing described
by its :class:`~._constants.SourceSpec` (delimiter, optional ZIP member, fixed
column projection, and PO_DETAILS / WEEKS_OF_SUPPLY header cleaning).
"""

import logging
import time
from io import BytesIO, StringIO
from typing import Optional
from zipfile import ZipFile

import pandas as pd
import paramiko

from sharkninja.common import sftp

from . import _constants

# A session dropped mid-read raises SSHException or EOFError, which are not OSError subclasses.
_RETRYABLE_ERRORS = (OSError, paramiko.SSHException, EOFError)

# Literal header substitutions for ``clean_special_chars`` sources: spaces to
# underscores, then strip -.$() so headers match the fixed projection.
_SPECIAL_CHAR_REPLACEMENTS = (
    (" ", "_"),
    ("-", ""),
    (".", ""),
    ("$", ""),
    ("(", ""),
    (")", ""),
)


def fetch_dataframe(
    sftp_resource: sftp.Resource,
    spec: _constants.SourceSpec,
    logger: logging.Logger,
) -> pd.DataFrame:
    """A source's SFTP export downloaded and parsed into a DataFrame.

    The download is retried: the New Horizons exports are written by an
    upstream process whose schedule can overlap this pipeline's run window, so
    a file that is still being written (or briefly replaced) causes the SFTP
    ``open`` to fail.
    """
    raw = _download_with_retry(sftp_resource, spec, logger)

    if spec.is_zip:
        data_frame = _read_zip_member(raw, spec)
    else:
        data_frame = pd.read_csv(
            StringIO(raw.decode("utf-8")), sep=spec.delimiter
        )
    logger.info(
        "Parsed %s: %d rows x %d cols",
        spec.key,
        len(data_frame),
        data_frame.shape[1],
    )
    return _clean_columns(data_frame, spec)


def _download_with_retry(
    sftp_resource: sftp.Resource,
    spec: _constants.SourceSpec,
    logger: logging.Logger,
) -> bytes:
    """The raw bytes of a source file, re-read on transient SFTP failures."""
    last_error: Optional[Exception] = None
    for attempt in range(1, _constants.SFTP_DOWNLOAD_ATTEMPTS + 1):
        try:
            raw = _download_once(sftp_resource, spec, logger)
        except paramiko.AuthenticationException:
            # Retrying with the same rejected credentials cannot succeed.
            raise
        except _RETRYABLE_ERRORS as error:
            last_error = error
            logger.warning(
                "SFTP download of %s failed (attempt %d/%d): %s: %s",
                spec.key,
                attempt,
                _constants.SFTP_DOWNLOAD_ATTEMPTS,
                type(error).__name__,
                error,
            )
            if attempt < _constants.SFTP_DOWNLOAD_ATTEMPTS:
                time.sleep(_constants.SFTP_RETRY_DELAY_SECONDS)
            continue
        if last_error is not None:
            logger.info(
                "SFTP download of %s succeeded on attempt %d after %s",
                spec.key,
                attempt,
                type(last_error).__name__,
            )
        return raw
    if last_error is None:
        raise RuntimeError(
            "SFTP download retry loop exhausted without capturing an error; "
            "SFTP_DOWNLOAD_ATTEMPTS must be >= 1, got "
            f"{_constants.SFTP_DOWNLOAD_ATTEMPTS}."
        )
    raise last_error


def _download_once(
    sftp_resource: sftp.Resource,
    spec: _constants.SourceSpec,
    logger: logging.Logger,
) -> bytes:
    """The raw bytes of a source file from a single fresh SFTP connection."""
    client = sftp_resource.get_client()
    try:
        logger.info("Reading %s from SFTP: %s", spec.key, spec.sftp_path)
        with client.open(spec.sftp_path, "rb") as remote_file:
            return remote_file.read()
    finally:
        client.close()


def _read_zip_member(raw: bytes, spec: _constants.SourceSpec) -> pd.DataFrame:
    """Reads the configured CSV member out of an in-memory ZIP."""
    member: Optional[str] = spec.zip_member
    if member is None:
        raise ValueError(f"{spec.key} is a ZIP source but has no zip_member")
    with ZipFile(BytesIO(raw)) as zip_file:
        with zip_file.open(member) as member_file:
            return pd.read_csv(member_file, sep=spec.delimiter)


def _clean_columns(
    data_frame: pd.DataFrame, spec: _constants.SourceSpec
) -> pd.DataFrame:
    """Upper-cases headers and applies the source's column rules."""
    data_frame.columns = data_frame.columns.str.upper()

    if spec.clean_special_chars:
        # WEEKS_OF_SUPPLY headers carry spaces and -.$() punctuation; strip it
        # (literal, not regex) so they match the fixed projection below.
        columns = data_frame.columns
        for old, new in _SPECIAL_CHAR_REPLACEMENTS:
            columns = columns.str.replace(old, new, regex=False)
        data_frame.columns = columns

    if spec.clean_leading_digits:
        data_frame.columns = data_frame.columns.map(
            lambda name: (
                "_" + name.replace(" ", "_")
                if name and name[0].isdigit()
                else name.replace(" ", "_")
            )
        )

    if spec.columns is not None:
        # Fixed projection: keep exactly the listed columns, in order, filling
        # any that are absent from the source with NULL.
        projected = pd.DataFrame()
        for column in spec.columns:
            projected[column] = (
                data_frame[column] if column in data_frame.columns else None
            )
        return projected

    return data_frame
