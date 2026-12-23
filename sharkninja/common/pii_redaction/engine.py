"""Source-agnostic PII masking engine.

The home of the hashing and Presidio text-redaction primitives for this
domain. They were moved verbatim from the legacy Zoom interaction-detail asset,
which still carries its own inline copy so the old redacted table and this
pipeline can run in parallel during cut-over (that copy is marked TEMPORARY and
``duplicate-code``-silenced in ``sharkninja/zoom/assets/interaction_detail.py``,
and is deleted when legacy is retired). Public, non-underscore names at the
bottom are thin aliases over those primitives.
"""

import functools
import hashlib
import logging
import re
import time
from typing import Any, Final, cast

import presidio_analyzer
import presidio_anonymizer
from presidio_analyzer import nlp_engine as _nlp_engine

from sharkninja.common.pii_redaction import recognizers

_log = logging.getLogger(__name__)

_PII_ENTITIES: Final = (
    "PERSON",
    "EMAIL_ADDRESS",
    "PHONE_NUMBER",
    # LOCATION is detected by the spaCy NER model (city/country names).
    "LOCATION",
    # STREET_ADDRESS and POSTAL_CODE are detected by the country-specific
    # PatternRecognizers registered below.  FULL_ADDRESS is emitted by
    # recognizers.FullAddressRecognizer when nearby street, postal, and location
    # components are merged into a single span.
    "STREET_ADDRESS",
    "POSTAL_CODE",
    "FULL_ADDRESS",
    # Letter-by-letter dictated PII (e.g. "L-O-R-R-A-I-N-E"). Its own entity so
    # it bypasses the PERSON all-caps/model-token filter (a spelled name looks
    # like a SKU) and is always masked.
    "SPELLED_PII",
)

# Version of the redaction LOGIC (recognizer set + anonymization behavior).
# The persistent redaction cache mixes this into its key, so a cached value
# only ever serves a run whose logic matches the one that produced it. BUMP
# this whenever the recognizers or masking output change (as when the broad
# email / spelled-PII recognizers were added), so already-cached — possibly
# under-redacted — fragments become cache misses and are re-redacted instead
# of being served stale. History: "1" = original Zoom primitives; "2" = broad
# email + spelled-PII (hyphen/dot) recognizers; "3" = last-resort residual
# scrub (a value a recognizer misses is masked with the same placeholder rather
# than failing the batch), which can change output for values cached under "2".
REDACTION_LOGIC_VERSION: Final = "3"

# Matches tokens that are all-uppercase letters/digits (e.g. NV681UKT40,
# ABC123, SKU9876).  Such tokens are product/model/serial references and
# must not be treated as person names.
_ALL_CAPS_TOKEN_RE: Final = re.compile(r"^[A-Z][A-Z0-9\-]{2,}$")

# Matches context words that indicate the following token is a model/part
# reference rather than a person name (e.g. "model NV681UKT40").
_MODEL_PREFIX_RE: Final = re.compile(
    r"(?:model|product|part|serial|item|ref|sku|no\.?|number|#)\s+$",
    re.IGNORECASE,
)

# Matches context words that explicitly introduce a postal code value
# (e.g. "postcode: B693NF", "zip: 10001", "postcode is B693NF").  When these
# words immediately precede a span, the span must be kept as a POSTAL_CODE
# even if it superficially resembles an all-uppercase model/SKU token.
_POSTCODE_LABEL_RE: Final = re.compile(
    r"(?:post\s*code|postal\s*code|postal|zip\s*code|zip)"
    r"\s*(?:is|was|:)?\s*$",
    re.IGNORECASE,
)

# Matches explicit "postcode: VALUE" / "postcode is VALUE" (and similar)
# patterns so that the value token is injected as a POSTAL_CODE result even
# when the postal-code pattern recognizers do not fire (e.g. unusual format
# without a space).
_EXPLICIT_POSTCODE_RE: Final = re.compile(
    r"(?:post\s*code|postal\s*code|postal|zip\s*code|zip)"
    r"\s*(?:is|was|:)\s*(\S+)",
    re.IGNORECASE,
)

# Company/brand names that must never be treated as person names regardless
# of which entity recognizer flagged them.  All comparisons are lower-cased.
_PERSON_EXCLUDE_NAMES: Final = frozenset(
    {
        "sharkninja",
        "shark ninja",
        "shark",
        "ninja",
    }
)

# Individual brand-name tokens that must not appear inside a PERSON span.
# When a detected PERSON span ends with one or more of these tokens (e.g.
# "John Shark", "Alice Ninja", "Bob Shark Ninja"), those trailing tokens are
# stripped from the span so that only the real person name is redacted.
_BRAND_TOKENS: Final = frozenset({"shark", "ninja"})
# Matches 'Name: action' assignee names at the start of next-step strings.
_NEXT_STEP_ASSIGNEE_RE: Final = re.compile(
    r"^\s*([A-Z][a-z'À-ž\-]{0,24}(?:\s+[A-Z][a-z'À-ž\-]{0,24}){0,3})\s*:"
)
_NEXT_STEP_NON_NAME_RE: Final = re.compile(
    r"^(?:action|follow|next|notes?|outcome|reply|response"
    r"|result|status|subject|summary|todo|update)$",
    re.IGNORECASE,
)


def _pii_hash(value: Any) -> Any:
    """A SHA-256 hex digest of the string value for PII pseudonymization."""
    if not isinstance(value, str) or not value:
        return value
    return hashlib.sha256(value.encode()).hexdigest()


def _redact_pii_text(
    value: Any, extra_names: frozenset[str] = frozenset()
) -> Any:
    """Text with PII entities replaced by placeholders.

    Returns value unchanged when it is not a non-empty string.
    """
    if not isinstance(value, str) or not value:
        return value
    try:
        engine = _analyzer_engine()
    except OSError as exc:
        _log.warning(
            "Presidio analyzer unavailable (%s); text not redacted. "
            "Ensure 'en_core_web_sm' is installed: "
            "python -m spacy download en_core_web_sm",
            exc,
        )
        return value
    return _redact_pii_text_with_engine(value, extra_names, engine)


def _analyze_distinct_texts(
    engine: Any, values: list[Any]
) -> dict[str, tuple[list[Any], list[Any]]]:
    """Analyzer results per DISTINCT non-empty text: ``{text: (filtered, postal)}``.

    Batches the NLP via nlp.pipe (process_batch), producing identical
    RecognizerResults to per-text analyze() but amortizing spaCy's dominant
    per-call overhead. ``values`` is typed ``list[Any]``, not ``list[str]``:
    non-string / empty entries are intentionally filtered out below rather
    than rejected, matching the pass-through behavior of ``redact_pii_text``
    (``value: Any``) that the batch path is required to stay byte-identical
    to (see ``test_redact_pii_text_batch_matches_single``).
    """
    entities = list(_PII_ENTITIES)
    distinct = list(
        dict.fromkeys(v for v in values if isinstance(v, str) and v)
    )
    base: dict[str, tuple[list[Any], list[Any]]] = {}
    for text, artifacts in engine.nlp_engine.process_batch(
        distinct, language="en"
    ):
        results = engine.analyze(
            text=text,
            language="en",
            entities=entities,
            nlp_artifacts=artifacts,
        )
        results = _filter_person_results(text, results)
        results = _filter_postal_code_results(text, results)
        extra_postal = [
            presidio_analyzer.RecognizerResult(
                entity_type="POSTAL_CODE",
                start=m.start(1),
                end=m.end(1),
                score=0.85,
            )
            for m in _EXPLICIT_POSTCODE_RE.finditer(text)
        ]
        base[text] = (list(results), extra_postal)
    return base


def _redact_pii_text_batch(
    values: list[Any], extra_names_by_value: list[frozenset[str]]
) -> list[Any]:
    """Texts with PII entities replaced by placeholders via one analyzer instance.

    Analyzes the distinct texts once (``_analyze_distinct_texts``), then
    anonymizes every value from its precomputed results, memoized per
    ``(value, extra_names)`` so repeats aren't re-anonymized. ``list[Any]``
    in and out, not ``list[str]``: a non-string / empty value passes through
    unchanged (parity with the single-value ``redact_pii_text``), so the
    stricter hint would be inaccurate rather than merely conservative.
    """
    if len(values) != len(extra_names_by_value):
        raise ValueError(
            "values and extra_names_by_value must be the same length "
            f"({len(values)} != {len(extra_names_by_value)})"
        )
    if not values:
        return values
    try:
        engine = _analyzer_engine()
    except OSError as exc:
        _log.warning(
            "Presidio analyzer unavailable (%s); batch text not redacted. "
            "Ensure 'en_core_web_sm' is installed: "
            "python -m spacy download en_core_web_sm",
            exc,
        )
        return values
    base = _analyze_distinct_texts(engine, values)
    return _assemble_batch_redactions(
        _anonymizer_engine(), base, values, extra_names_by_value
    )


def _assemble_batch_redactions(
    anonymizer: Any,
    base: dict[str, tuple[list[Any], list[Any]]],
    values: list[Any],
    extra_names_by_value: list[frozenset[str]],
) -> list[Any]:
    """Anonymizes each value from its precomputed results, memoized per key.

    ``list[Any]``, not ``list[str]``: a non-string / empty value is appended
    to the output unchanged below rather than rejected.
    """
    output_cache: dict[tuple[str, frozenset[str]], str] = {}
    outputs: list[str] = []
    for value, extra_names in zip(values, extra_names_by_value):
        if not isinstance(value, str) or not value:
            outputs.append(value)
            continue
        cache_key = (value, extra_names)
        if cache_key in output_cache:
            outputs.append(output_cache[cache_key])
            continue
        filtered, extra_postal = base[value]
        # Same assembly order as _redact_pii_text_with_engine:
        # filtered PERSON/postal, then extra_names PERSON, then extra_postal.
        extra = [
            presidio_analyzer.RecognizerResult(
                entity_type="PERSON", start=m.start(), end=m.end(), score=0.85
            )
            for n in extra_names
            for m in re.finditer(re.escape(n), value, re.IGNORECASE)
        ]
        analyzer_results = filtered + extra + extra_postal
        if not analyzer_results:
            redacted = value
        else:
            redacted = anonymizer.anonymize(
                text=value,
                analyzer_results=cast(list[Any], analyzer_results),
            ).text
        output_cache[cache_key] = redacted
        outputs.append(redacted)
    return outputs


def _redact_pii_text_with_engine(
    value: str, extra_names: frozenset[str], engine: Any
) -> str:
    """Text with PII entities replaced using a provided analyzer engine."""
    analyzer_results = engine.analyze(
        text=value,
        language="en",
        entities=list(_PII_ENTITIES),
    )
    analyzer_results = _filter_person_results(value, analyzer_results)
    analyzer_results = _filter_postal_code_results(value, analyzer_results)
    if extra_names:
        extra = [
            presidio_analyzer.RecognizerResult(
                entity_type="PERSON", start=m.start(), end=m.end(), score=0.85
            )
            for n in extra_names
            for m in re.finditer(re.escape(n), value, re.IGNORECASE)
        ]
        analyzer_results = list(analyzer_results) + extra
    extra_postal = [
        presidio_analyzer.RecognizerResult(
            entity_type="POSTAL_CODE",
            start=m.start(1),
            end=m.end(1),
            score=0.85,
        )
        for m in _EXPLICIT_POSTCODE_RE.finditer(value)
    ]
    if extra_postal:
        analyzer_results = list(analyzer_results) + extra_postal
    if not analyzer_results:
        return value
    return (
        _anonymizer_engine()
        .anonymize(
            text=value,
            analyzer_results=cast(list[Any], analyzer_results),
        )
        .text
    )


def _filter_postal_code_results(
    text: str,
    results: list[Any],
) -> list[Any]:
    """Analyzer results with false-positive POSTAL_CODE spans removed.

    A POSTAL_CODE span is suppressed when any of these conditions holds:
    - Every token in the span is an all-uppercase alphanumeric string
      (e.g. "NV681UKT40", "ABC123") — typical of model or serial numbers —
      AND the span is not immediately preceded by an explicit postal-code
      label such as "postcode:", "zip:", or "postal code:".
    - The span is immediately preceded (within 20 chars) by a model/part
      reference word such as "model", "serial", "sku", or "#".
    """
    filtered = []
    for result in results:
        if result.entity_type != "POSTAL_CODE":
            filtered.append(result)
            continue
        span_text = text[result.start : result.end]
        prefix = text[max(0, result.start - 20) : result.start]
        if _MODEL_PREFIX_RE.search(prefix):
            continue
        tokens = span_text.split()
        if tokens and all(_ALL_CAPS_TOKEN_RE.match(t) for t in tokens):
            if not _POSTCODE_LABEL_RE.search(prefix):
                continue
        filtered.append(result)
    return filtered


def _filter_person_results(
    text: str,
    results: list[Any],
) -> list[Any]:
    """Analyzer results with false-positive PERSON spans removed.

    A PERSON span is suppressed when any of these conditions holds:
    - Every token in the span is an all-uppercase alphanumeric string
      (e.g. "NV681UKT40", "ABC123") — typical of model or serial numbers.
    - The span is immediately preceded (within 20 chars) by a model/part
      reference word such as "model", "serial", "sku", or "#".
    - The span text (case-insensitive) matches a known brand or company
      name in _PERSON_EXCLUDE_NAMES (e.g. "Shark", "Ninja", "Shark Ninja",
      "SharkNinja").

    When a PERSON span ends with brand-name tokens (e.g. "John Shark" or
    "Alice Ninja"), the trailing brand tokens are stripped from the span so
    that only the real person name is redacted and the brand word is
    preserved.
    """
    filtered = []
    for result in results:
        if result.entity_type != "PERSON":
            filtered.append(result)
            continue
        span_text = text[result.start : result.end]
        if span_text.lower() in _PERSON_EXCLUDE_NAMES:
            continue
        tokens = span_text.split()
        # Only a SINGLE all-caps token (e.g. "NV681UKT40") is a model/SKU false
        # positive. A multi-token all-caps span (e.g. "JOHN SMITH") is a shouted
        # name and MUST stay redacted, so it is not suppressed here.
        if len(tokens) == 1 and _ALL_CAPS_TOKEN_RE.match(tokens[0]):
            continue
        prefix = text[max(0, result.start - 20) : result.start]
        if _MODEL_PREFIX_RE.search(prefix):
            continue
        result = _trim_brand_token_suffix(text, result)
        if result is None:
            continue
        filtered.append(result)
    return filtered


def _trim_brand_token_suffix(text: str, result: Any) -> Any:
    """A PERSON result with trailing brand-name tokens removed from the span.

    When a PERSON span ends with one or more tokens that are in
    _BRAND_TOKENS (e.g. "Shark" or "Ninja"), those trailing tokens are
    trimmed from the span so that the brand word is not redacted.  Returns
    None when all tokens in the span are brand-name tokens (the entire span
    should be suppressed).  Returns the original result unchanged when no
    brand tokens trail the span.
    """
    span_text = text[result.start : result.end]
    chars = span_text.rstrip()
    while chars:
        last_space = chars.rfind(" ")
        last_token = chars[last_space + 1 :] if last_space != -1 else chars
        if last_token.lower() not in _BRAND_TOKENS:
            break
        chars = chars[:last_space].rstrip() if last_space != -1 else ""
    if not chars:
        return None
    new_end = result.start + len(chars)
    if new_end == result.end:
        return result
    new_result = presidio_analyzer.RecognizerResult(
        entity_type=result.entity_type,
        start=result.start,
        end=new_end,
        score=result.score,
    )
    return new_result


@functools.cache
def _analyzer_engine() -> Any:
    """A cached Presidio analyzer engine configured with the en_core_web_sm spaCy model.

    Country-specific PatternRecognizers for STREET_ADDRESS and POSTAL_CODE are
    registered alongside a recognizers.FullAddressRecognizer that merges nearby street,
    postal-code, and city/region spans into a single FULL_ADDRESS entity.
    """
    _log.info(
        "Initializing Presidio analyzer engine with spaCy en_core_web_sm model."
    )
    init_start = time.monotonic()
    configuration = {
        "nlp_engine_name": "spacy",
        "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
    }
    provider = _nlp_engine.NlpEngineProvider(nlp_configuration=configuration)
    nlp_engine = provider.create_engine()
    # Presidio's spaCy engine stores language models under an `nlp` dict.
    nlp_registry = getattr(nlp_engine, "nlp", {})
    nlp = nlp_registry.get("en") if isinstance(nlp_registry, dict) else None
    if nlp:
        # NER (the only component Presidio needs here) depends on tok2vec,
        # not on the tagger/attribute_ruler/parser/lemmatizer — disabling
        # those speeds up nlp() without changing entity output (parity-tested).
        for component in (
            "parser",
            "lemmatizer",
            "tagger",
            "attribute_ruler",
        ):
            # disable_pipe (singular) permanently disables one component;
            # disable_pipes (plural) is deprecated in spaCy 3.x.
            if nlp.has_pipe(component):
                nlp.disable_pipe(component)
    engine = presidio_analyzer.AnalyzerEngine(nlp_engine=nlp_engine)
    for recognizer in (
        recognizers.spaced_email_recognizer(),
        recognizers.broad_email_recognizer(),
        recognizers.spelled_out_recognizer(),
        recognizers.us_street_recognizer(),
        recognizers.ca_street_recognizer(),
        recognizers.uk_street_recognizer(),
        recognizers.fr_street_recognizer(),
        recognizers.de_street_recognizer(),
        recognizers.es_street_recognizer(),
        recognizers.it_street_recognizer(),
        recognizers.nl_street_recognizer(),
        recognizers.us_postal_recognizer(),
        recognizers.ca_postal_recognizer(),
        recognizers.uk_postal_recognizer(),
        recognizers.nl_postal_recognizer(),
        recognizers.FullAddressRecognizer(),
    ):
        engine.registry.add_recognizer(recognizer)
    _log.info(
        "Presidio analyzer engine initialized in %.1fs.",
        time.monotonic() - init_start,
    )
    return engine


@functools.cache
def _anonymizer_engine() -> Any:
    """A cached Presidio anonymizer engine instance."""
    return presidio_anonymizer.AnonymizerEngine()


# Canonical residual-PII signatures (Python-regex source). SINGLE SOURCE of the
# residual patterns: the preventive gate below compiles these, and ``audit``
# imports them and derives its SQL form (doubling backslashes for Snowflake's
# string literal) — so the in-memory gate and the post-MERGE SQL scan can no
# longer drift. Keep each at least as permissive as its recognizer above (email
# local@domain start; letter-spelled name), or the audit would pass a leak the
# recognizer was supposed to catch.
RESIDUAL_PATTERN_SOURCES: "dict[str, str]" = {
    "email": r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+",
    # Plain CAPTURING group (not `(?:...)`): Snowflake's REGEXP_COUNT — which
    # the audit derives its SQL pattern from — rejects the non-capturing `(?:`
    # syntax; a capturing group is valid in both Snowflake and Python `re` and
    # matches identically here (we only use .search() truthiness, never groups).
    "spelled": r"\b([A-Za-z][-.]){2,}[A-Za-z]\b",
}
# re.ASCII, because Snowflake's REGEXP_* treats \b as an ASCII word boundary
# while Python's default is Unicode-aware: without the flag a letter-spelled
# match butting against an accented letter (German/French transcript text) is a
# boundary to the SQL audit but not to this preventive gate, so the scrub leaves
# it and the post-MERGE audit fails the batch on a value it was supposed to
# have masked. The patterns use only ASCII classes, so the flag changes nothing
# else.
_PY_RESIDUAL: "tuple[re.Pattern, ...]" = tuple(
    re.compile(pattern, re.ASCII)
    for pattern in RESIDUAL_PATTERN_SOURCES.values()
)
# Entity each residual signature is masked AS when the last-resort scrub below
# has to step in. Same entity names the registered recognizers emit, so the
# anonymizer writes the SAME placeholder and scrubbed output is
# indistinguishable from output the recognizer produced itself.
_RESIDUAL_ENTITY: "dict[str, str]" = {
    "email": "EMAIL_ADDRESS",
    "spelled": "SPELLED_PII",
}
_PY_RESIDUAL_BY_NAME: "dict[str, re.Pattern]" = {
    name: re.compile(pattern, re.ASCII)
    for name, pattern in RESIDUAL_PATTERN_SOURCES.items()
}


def residual_shape(text: str) -> str:
    """A PII-free character sketch of ``text`` (letters/digits classed).

    ``'Ann.42@corp.com'`` -> ``'Aaa.99@aaaa.aaa'``. Safe to log: it keeps the
    STRUCTURE that tells a reviewer whether a residual match is a real address
    or a false positive, while carrying none of the characters.
    """
    return "".join(
        (
            "A"
            if c.isupper()
            else "a" if c.islower() else "9" if c.isdigit() else c
        )
        for c in text
    )


def residual_hits(text: str) -> "list[tuple[str, int, int]]":
    """``(pattern_name, start, end)`` for every residual match in ``text``."""
    hits: list[tuple[str, int, int]] = []
    for name, pattern in _PY_RESIDUAL_BY_NAME.items():
        hits.extend((name, m.start(), m.end()) for m in pattern.finditer(text))
    return hits


def scrub_residual(text: str) -> "tuple[str, list[str]]":
    """``(text, pattern_names)`` with any residual match masked as an entity.

    LAST-RESORT control, not the primary one: the registered recognizers are
    expected to catch these spans during normal analysis. When one slips
    through, the match is turned into a synthetic ``RecognizerResult`` and run
    through the SAME anonymizer the normal path uses, so the replacement is the
    same ``<ENTITY>`` placeholder rather than a second, differently-shaped
    masking format. Returns the original text and an empty list when clean.
    """
    hits = residual_hits(text)
    if not hits:
        return (text, [])
    results = [
        presidio_analyzer.RecognizerResult(
            entity_type=_RESIDUAL_ENTITY[name], start=start, end=end, score=1.0
        )
        for name, start, end in hits
    ]
    scrubbed = (
        _anonymizer_engine()
        .anonymize(text=text, analyzer_results=cast(list[Any], results))
        .text
    )
    return (scrubbed, sorted({name for name, _s, _e in hits}))


def enforce_texts_clean(
    texts: list[Any], column_path: "str | None" = None
) -> list[Any]:
    """Texts guaranteed free of residual PII, scrubbing stragglers in place.

    Runs on a batch's redacted output BEFORE anything is cached or MERGEd. A
    value the recognizers left dirty is masked by ``scrub_residual`` (same
    anonymizer, same placeholder) instead of failing the whole batch, and the
    occurrence is logged with the match's SHAPE only — enough to classify it as
    a real miss or a false positive without logging the value.

    Still raises when a value is dirty AFTER scrubbing: that means the residual
    signature and the scrub disagree, which is a code defect rather than a
    recognizer gap, and it must never reach the cache or the target.
    """
    out = list(texts)
    for index, text in enumerate(out):
        if not isinstance(text, str):
            continue
        scrubbed, fired = scrub_residual(text)
        if not fired:
            continue
        hits = residual_hits(text)
        _log.warning(
            "Residual PII survived redaction and was masked by the "
            "last-resort scrub: patterns=%s column=%s match_shapes=%s. A "
            "recognizer needs tightening; the value was NOT written or "
            "cached unmasked.",
            ",".join(fired),
            column_path or "<unknown>",
            [residual_shape(text[start:end]) for _n, start, end in hits],
        )
        out[index] = scrubbed
        if residual_hits(scrubbed):
            raise ValueError(
                "Residual PII still present after the last-resort scrub "
                f"(patterns={','.join(fired)}, column={column_path}); "
                "refusing to cache or write this batch."
            )
    return out


def assert_texts_clean(texts: list[Any]) -> None:
    """Raises if any redacted string still contains residual PII.

    PREVENTIVE control: run on a batch's redacted free-text output BEFORE it is
    cached or MERGEd, so a recognizer miss fails the batch without persisting
    (or caching) the leak. The error carries NO matched content — the match
    would be the leaked PII itself.
    """
    for text in texts:
        if not isinstance(text, str):
            continue
        if any(pattern.search(text) for pattern in _PY_RESIDUAL):
            raise ValueError(
                "Residual PII detected in redacted output (a recognizer "
                "missed a value); refusing to cache or write this batch."
            )


# Public API — thin aliases over the verbatim-moved primitives.
pii_hash = _pii_hash
redact_pii_text = _redact_pii_text
redact_pii_text_batch = _redact_pii_text_batch


def ensure_ready() -> None:
    """Eagerly initializes the analyzer, raising if it is unavailable.

    ``_redact_pii_text*`` deliberately fall back to returning text
    UNREDACTED when the spaCy model is missing (verbatim Zoom behavior).
    That is unacceptable for a redaction job, so callers invoke this first
    to fail the run loudly rather than write unredacted PII to the target.
    """
    try:
        _analyzer_engine()
    except OSError as exc:  # missing en_core_web_sm, etc.
        raise RuntimeError(
            "Presidio analyzer unavailable; refusing to run redaction "
            "(text would pass through unredacted). Install the spaCy model: "
            "python -m spacy download en_core_web_sm"
        ) from exc


def extract_next_step_assignee(text: str) -> frozenset[str]:
    """Leading ``Name:`` assignee names in a next-step string (exact rules).

    Mirrors the extraction the Zoom pipeline applies before text redaction.
    """
    if not isinstance(text, str):
        return frozenset()
    match = _NEXT_STEP_ASSIGNEE_RE.match(text)
    name = match.group(1).strip() if match else ""
    if name and len(name) >= 2 and not _NEXT_STEP_NON_NAME_RE.match(name):
        return frozenset({name})
    return frozenset()
