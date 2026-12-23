"""Tests for the masking engine (exact-behavior parity)."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from sharkninja.common.pii_redaction import engine


def test_pii_hash_matches_sha256_hexdigest() -> None:
    """Pii hash matches sha256 hexdigest."""
    value = "agent@example.com"
    assert engine.pii_hash(value) == hashlib.sha256(value.encode()).hexdigest()


def test_pii_hash_passes_through_non_strings() -> None:
    """Pii hash passes through non strings."""
    assert engine.pii_hash(None) is None
    assert engine.pii_hash("") == ""
    assert engine.pii_hash(5) == 5


def test_redact_pii_text_masks_person_and_email() -> None:
    """Redact pii text masks person and email."""
    text = "Call John Smith at john@example.com please"
    out = engine.redact_pii_text(text)
    assert "John Smith" not in out
    assert "john@example.com" not in out
    assert "<PERSON>" in out
    assert "<EMAIL_ADDRESS>" in out


def test_redact_pii_text_masks_malformed_emails() -> None:
    # ASR-mangled addresses the strict recognizer misses must still be masked
    # (0-leak): typo TLD, double dot, spoken "und". The local part must go.
    """Redact pii text masks malformed emails."""
    for local, addr in [
        ("johnm", "johnm@gmail.ccom"),
        ("sarah", "sarah@web..de"),
        ("kunde", "kunde@gmailundhotmail..com"),
        ("info", "info@t.-online..de"),
    ]:
        out = engine.redact_pii_text(f"reach me at {addr} thanks")
        assert local not in out, f"local part leaked for {addr!r}: {out!r}"
        assert "<EMAIL_ADDRESS>" in out


def test_redact_pii_text_masks_letter_spelled_name() -> None:
    """Redact pii text masks letter spelled name.

    A surname dictated letter-by-letter escapes NER; the spelled recognizer
    must catch it.
    """
    out = engine.redact_pii_text("the name is L-O-R-R-A-I-N-E on the account")
    assert "L-O-R-R-A-I-N-E" not in out
    assert "<SPELLED_PII>" in out


def test_redact_pii_text_keeps_brand_and_model_tokens() -> None:
    """Redact pii text keeps brand and model tokens."""
    text = "The Shark Ninja model NV681UKT40 is great"
    out = engine.redact_pii_text(text)
    assert "Shark" in out
    assert "Ninja" in out
    assert "NV681UKT40" in out


def test_redact_pii_text_masks_country_street_addresses() -> None:
    # One representative street per country recognizer (US/CA/UK/FR/DE/ES/IT/NL).
    # A regression in any street regex must fail here — the residual audit does
    # NOT scan for STREET_ADDRESS, so this is the only net catching it.
    """Redact pii text masks country street addresses."""
    cases = [
        ("123 Main Street", "123 Main Street"),
        ("200 Granville Crescent", "200 Granville Crescent"),
        ("12 Baker Street", "12 Baker Street"),
        ("5 Rue de la Paix", "Rue de la Paix"),
        ("Hauptstraße 12", "Hauptstraße 12"),
        ("Calle Mayor 5", "Calle Mayor 5"),
        ("Via Roma 10", "Via Roma 10"),
        ("Kerkstraat 12", "Kerkstraat 12"),
    ]
    for addr, leaked in cases:
        out = engine.redact_pii_text(f"Ship it to {addr} tomorrow")
        assert leaked not in out, f"street leaked for {addr!r}: {out!r}"
        # A lone street may surface as <STREET_ADDRESS> or be clustered into
        # <FULL_ADDRESS>; either is a correct mask (the value is what matters).
        assert (
            "<STREET_ADDRESS>" in out or "<FULL_ADDRESS>" in out
        ), f"no street mask for {addr!r}: {out!r}"


def test_redact_pii_text_masks_country_postal_codes() -> None:
    # One representative postcode per postal recognizer (US/CA/UK/NL).
    """Redact pii text masks country postal codes."""
    cases = [
        ("WA 98101", "98101"),
        ("M5X 1A9", "M5X 1A9"),
        ("NW1 6XE", "NW1 6XE"),
        ("1234 AB", "1234 AB"),
    ]
    for code, leaked in cases:
        out = engine.redact_pii_text(f"the postcode is {code} on file")
        assert leaked not in out, f"postcode leaked for {code!r}: {out!r}"
        assert (
            "<POSTAL_CODE>" in out or "<FULL_ADDRESS>" in out
        ), f"no postcode mask for {code!r}: {out!r}"


def test_redact_pii_text_trims_brand_suffix_from_person_name() -> None:
    # "John Shark" is a real person whose surname collides with a brand token:
    # the given name must be redacted, the trailing brand token kept.
    """Redact pii text trims brand suffix from person name."""
    out = engine.redact_pii_text("Please call John Shark back")
    assert "John" not in out
    assert "Shark" in out
    assert "<PERSON>" in out


def test_redact_pii_text_batch_matches_single() -> None:
    # Batched NLP path must produce byte-identical output to the per-text
    # path across PII-varied text, duplicates, and per-value extra_names.
    """Redact pii text batch matches single."""
    values = [
        "Email me at a@b.com",
        "no pii here",
        "Call John Smith at john@example.com",
        "Ship to 12 Baker Street, London NW1 6XE",
        "The Shark Ninja model NV681UKT40",
        "Email me at a@b.com",  # duplicate -> exercises dedup + cache
        "Priya will follow up tomorrow",
        # New recognizers must be identical across batch/single paths too:
        "reach me at sarah@web..de thanks",  # malformed/broad email
        "the name is L-O-R-R-A-I-N-E on file",  # spelled-out PII
    ]
    extras = [
        frozenset(),
        frozenset(),
        frozenset(),
        frozenset(),
        frozenset(),
        frozenset(),
        frozenset({"Priya"}),
        frozenset(),
        frozenset(),
    ]
    batched = engine.redact_pii_text_batch(values, extras)
    singles = [engine.redact_pii_text(v, e) for v, e in zip(values, extras)]
    assert batched == singles
    # And the new-recognizer outputs are actually masked (not just equal).
    assert "sarah" not in batched[7] and "<EMAIL_ADDRESS>" in batched[7]
    assert (
        "L-O-R-R-A-I-N-E" not in batched[8] and "<SPELLED_PII>" in batched[8]
    )


def test_extract_next_step_assignee_finds_leading_name() -> None:
    """Extract next step assignee finds leading name."""
    assert engine.extract_next_step_assignee(
        "John Smith: follow up with customer"
    ) == frozenset({"John Smith"})
    assert (
        engine.extract_next_step_assignee("action: send email") == frozenset()
    )


# --------------------------------------------------------------------------
# assert_texts_clean — PREVENTIVE in-memory residual check (pre-cache/merge)
# --------------------------------------------------------------------------
def test_assert_texts_clean_passes_on_masked_output() -> None:
    """Assert texts clean passes on masked output."""
    engine.assert_texts_clean(
        [
            "reach me at <EMAIL_ADDRESS> thanks",
            "the name is <SPELLED_PII>",
            "no pii",
            "",
        ]
    )


def test_assert_texts_clean_raises_on_residual_email() -> None:
    """Assert texts clean raises on residual email."""
    try:
        engine.assert_texts_clean(["reach me at sarah@web..de"])
        assert False, "expected ValueError"
    except ValueError as exc:
        assert "Residual PII" in str(exc)
        assert "sarah" not in str(exc)  # must not echo the leaked value


def test_assert_texts_clean_raises_on_residual_spelled() -> None:
    """Assert texts clean raises on residual spelled."""
    raised = False
    try:
        engine.assert_texts_clean(["the name is L-O-R-R-A-I-N-E here"])
    except ValueError:
        raised = True
    assert raised


def test_assert_texts_clean_ignores_non_strings() -> None:
    """Assert texts clean ignores non strings."""
    engine.assert_texts_clean([None, 5, "clean"])  # no raise


# --------------------------------------------------------------------------
# enforce_texts_clean — LAST-RESORT scrub (mask the straggler, don't fail)
# --------------------------------------------------------------------------
def test_enforce_texts_clean_masks_residual_email_with_placeholder() -> None:
    # The scrub routes the match through the SAME anonymizer the normal path
    # uses, so the replacement is the recognizer's own <EMAIL_ADDRESS>
    # placeholder rather than a second masking format.
    """Enforce texts clean masks residual email with placeholder."""
    out = engine.enforce_texts_clean(["reach me at sarah@web..de"])
    assert "sarah" not in out[0]
    assert "<EMAIL_ADDRESS>" in out[0]
    engine.assert_texts_clean(out)  # now clean


def test_enforce_texts_clean_masks_residual_spelled() -> None:
    """Enforce texts clean masks residual spelled."""
    out = engine.enforce_texts_clean(["the name is L-O-R-R-A-I-N-E here"])
    assert "L-O-R-R-A-I-N-E" not in out[0]
    assert "<SPELLED_PII>" in out[0]
    engine.assert_texts_clean(out)


def test_enforce_texts_clean_masks_spelled_before_a_non_ascii_letter() -> None:
    # Snowflake's \b is ASCII-only, so the post-MERGE audit sees a boundary
    # between the match and an accented letter where Python's Unicode \b does
    # not. Unscrubbed here, such a value fails that audit and kills the batch.
    """Enforce texts clean masks spelled before a non-ASCII letter."""
    out = engine.enforce_texts_clean(["L-O-Rößchen"])
    assert "L-O-R" not in out[0]
    assert "<SPELLED_PII>" in out[0]


def test_enforce_texts_clean_leaves_clean_text_untouched() -> None:
    # No scrub, no log, byte-for-byte identical output for the common case.
    """Enforce texts clean leaves clean text untouched."""
    clean = ["visit <LOCATION> on <DATE>", "spoke to <PERSON>", "", None, 7]
    assert engine.enforce_texts_clean(list(clean)) == clean


def test_enforce_texts_clean_logs_shape_not_content(
    caplog: Any,
) -> None:
    # The warning must be actionable (which pattern, which column, what the
    # match looked like structurally) while carrying none of the PII.
    """Enforce texts clean logs shape not content."""
    with caplog.at_level(logging.WARNING):
        engine.enforce_texts_clean(["mail sarah@web..de now"], "ITEMS[].text")
    logged = caplog.text
    assert "sarah" not in logged
    assert "email" in logged
    assert "ITEMS[].text" in logged
    assert "aaaaa@a" in logged  # shape of the match, not the match


def test_residual_shape_classes_characters() -> None:
    """Residual shape classes characters."""
    assert engine.residual_shape("Ann.42@corp.com") == "Aaa.99@aaaa.aaa"


def test_scrub_residual_reports_every_pattern_that_fired() -> None:
    """Scrub residual reports every pattern that fired."""
    _text, fired = engine.scrub_residual("a@b and L-O-R-R-A-I-N-E")
    assert fired == ["email", "spelled"]


def test_scrub_residual_is_a_no_op_on_clean_text() -> None:
    """Scrub residual is a no op on clean text."""
    assert engine.scrub_residual("nothing here") == ("nothing here", [])
