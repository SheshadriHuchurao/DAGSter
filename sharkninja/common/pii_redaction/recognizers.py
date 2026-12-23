"""Custom Presidio recognizers registered by ``engine._analyzer_engine``.

Country-specific STREET_ADDRESS / POSTAL_CODE PatternRecognizers, broad and
letter-spaced email recognizers, a letter-spelled-PII recognizer, and a
FullAddressRecognizer that merges nearby street / postal / location spans into
a single FULL_ADDRESS span. Split out of ``engine`` to keep that module focused;
this module is self-contained (Presidio + regex only).
"""

from __future__ import annotations

import re
from typing import Any, Final

import presidio_analyzer


class FullAddressRecognizer(presidio_analyzer.EntityRecognizer):
    """A Presidio EntityRecognizer that merges street, city, and postal-code spans.

    For each cluster of street-address, postal-code, and LOCATION components
    that fall within _MAX_GAP characters of each other, a single FULL_ADDRESS
    span is emitted covering the entire cluster.  Only clusters that contain at
    least one street component are promoted to FULL_ADDRESS, preventing bare
    city or country mentions from being over-redacted.
    """

    _ENTITY: Final = "FULL_ADDRESS"
    # Maximum character gap between two address components that still allows
    # them to be merged into the same cluster.  80 chars accommodates typical
    # separators such as ", " between a street name, city, and postcode.
    _MAX_GAP: Final = 80
    # Component-type label used to identify street spans in a cluster.
    _STREET_COMPONENT: Final = "street"

    # Street patterns for all eight supported countries.
    _STREET_PATTERNS: Final = (
        # US/Canada: 123 Main Street / 45 Oak Avenue / 7 Crescent Blvd
        re.compile(
            r"\b\d{1,5}\s+[A-Za-z0-9\s]{2,40}?\s"
            r"(?:Street|St|Avenue|Ave|Boulevard|Blvd|Drive|Dr|Road|Rd"
            r"|Lane|Ln|Way|Court|Ct|Place|Pl|Circle|Cir"
            r"|Highway|Hwy|Parkway|Pkwy|Terrace|Ter|Trail|Trl|Loop"
            r"|Crescent|Cres)\.?\b",
            re.IGNORECASE,
        ),
        # UK: 12 Baker Street / 3 Victoria Close / 7 King's Road
        re.compile(
            r"\b\d{1,4}\s+[A-Za-z'\s]{2,40}?\s"
            r"(?:Street|St|Avenue|Ave|Road|Rd|Lane|Ln|Way"
            r"|Close|Crescent|Gardens|Grove|Mews|Rise|Row|Square|Walk"
            r"|Place|Pl|Court|Ct|Drive|Dr|Terrace|Ter"
            r"|Hill|Green|Park|End|Gate|Quay|Wharf|Circus)\.?\b",
            re.IGNORECASE,
        ),
        # France: 5 Rue de la Paix / 12 Avenue Victor Hugo
        re.compile(
            r"\b\d{1,4}\s+(?:Rue|Avenue|Boulevard|Blvd|Place|Impasse"
            r"|All[eé]e|Chemin|Route|Passage|Voie|Cit[eé]|Villa|Clos)\b"
            r"[^,\n]{0,40}",
            re.IGNORECASE,
        ),
        # Germany: Hauptstraße 12 / Berliner Str. 5 / Musterweg 3
        re.compile(
            r"\b[A-ZÄÖÜa-zäöüß][A-Za-zäöüßÄÖÜ\s\-]{1,30}"
            r"(?:stra[ßs]e|str\.|gasse|weg|allee|ring|platz|damm|berg|chaussee)"
            r"\s+\d{1,4}\b",
            re.IGNORECASE,
        ),
        # Spain: Calle Mayor 5 / Avenida de la Constitución 18 / C/ Gran Vía 28
        re.compile(
            r"\b(?:Calle|C/|Avenida|Avda|Paseo|Plaza|Carretera|Glorieta|Ronda)\b"
            r"[^,\n]{1,40}?\s+\d{1,4}\b",
            re.IGNORECASE,
        ),
        # Italy: Via Roma 10 / Viale Mazzini 3 / Corso Vittorio Emanuele 15
        re.compile(
            r"\b(?:Via|Viale|Corso|Piazza|Largo|Vicolo|Lungarno|Contrada)\b"
            r"[^,\n]{1,40}?\s+\d{1,4}\b",
            re.IGNORECASE,
        ),
        # Netherlands: Kerkstraat 12 / Prinsengracht 45 / Marktplein 1
        re.compile(
            r"\b[A-Z][A-Za-z\s\-]{2,30}"
            r"(?:straat|laan|weg|plein|gracht|kade|dijk|park|dreef|singel"
            r"|hof|steeg|dam)\s+\d{1,4}\b",
            re.IGNORECASE,
        ),
    )

    # Postal-code patterns for all eight supported countries.
    # EU five-digit codes (FR/DE/ES/IT) are included here only; they are NOT
    # registered as standalone recognizers to avoid false positives on arbitrary
    # five-digit numbers.
    _POSTAL_PATTERNS: Final = (
        # US: WA 98101 / TX 75201-1234
        re.compile(
            r"\b(?:A[KLRZ]|C[AOT]|D[CE]|FL|GA|HI|I[ADLN]|K[SY]|LA|M[ADEINOST]"
            r"|N[CDHEJMVY]|O[HKR]|P[AR]|RI|S[CD]|T[NX]|UT|V[AIT]|W[AIVY])"
            r"[,\s]+\d{5}(?:-\d{4})?\b",
        ),
        # Canada: M5X 1A9 / V6C 1S4
        re.compile(
            r"\b[A-CEGHJ-NPR-TV-Z]\d[A-CEGHJ-NPR-TV-Z]"
            r"\s?\d[A-CEGHJ-NPR-TV-Z]\d\b",
        ),
        # UK: NW1 6XE / SW1A 1AA / M1 2AB
        re.compile(r"\b[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2}\b"),
        # Netherlands: 1234 AB
        re.compile(r"\b\d{4}\s?[A-Z]{2}\b"),
        # European five-digit (FR/DE/ES/IT) — proximity to a street guards
        # against false positives here, so a broad match is acceptable.
        re.compile(r"\b\d{5}\b"),
    )

    def __init__(self) -> None:
        super().__init__(
            supported_entities=[self._ENTITY],
            name="FullAddressRecognizer",
            supported_language="en",
        )

    def load(self) -> None:
        pass

    def analyze(
        self,
        text: str,
        entities: list[str],
        nlp_artifacts: Any,
    ) -> list[Any]:
        """RecognizerResult objects representing merged street + city + postal clusters."""
        spans = self._collect_component_spans(text, nlp_artifacts)
        if not spans:
            return []
        results = []
        for start, end, kinds in _merge_nearby_spans(spans, self._MAX_GAP):
            if self._STREET_COMPONENT in kinds:
                results.append(
                    presidio_analyzer.RecognizerResult(
                        entity_type=self._ENTITY,
                        start=start,
                        end=end,
                        score=0.85,
                    )
                )
        return results

    def _collect_component_spans(
        self,
        text: str,
        nlp_artifacts: Any,
    ) -> list[tuple[int, int, str]]:
        """All address-component (start, end, component_type) tuples found in text."""
        spans: list[tuple[int, int, str]] = []
        for pattern in self._STREET_PATTERNS:
            for m in pattern.finditer(text):
                spans.append((m.start(), m.end(), self._STREET_COMPONENT))
        for pattern in self._POSTAL_PATTERNS:
            for m in pattern.finditer(text):
                spans.append((m.start(), m.end(), "postal"))
        for ent in getattr(nlp_artifacts, "entities", []):
            if getattr(ent, "label_", None) in ("GPE", "LOC", "FAC"):
                spans.append((ent.start_char, ent.end_char, "location"))
        return spans


def _merge_nearby_spans(
    spans: list[tuple[int, int, str]],
    max_gap: int,
) -> list[tuple[int, int, set[str]]]:
    """Address clusters formed by merging overlapping or nearby spans.

    Two spans are in the same cluster when the gap between their character
    positions is at most max_gap.  Each cluster is represented as a
    (start, end, component_kinds) tuple where component_kinds is the set of
    component type strings ("street", "postal", "location") present in the
    cluster.
    """
    if not spans:
        return []
    sorted_spans = sorted(spans, key=lambda s: s[0])
    c_start, c_end, first_kind = sorted_spans[0]
    c_kinds: set[str] = {first_kind}
    clusters: list[tuple[int, int, set[str]]] = []
    for start, end, kind in sorted_spans[1:]:
        if start <= c_end + max_gap:
            c_end = max(c_end, end)
            c_kinds.add(kind)
        else:
            clusters.append((c_start, c_end, c_kinds))
            c_start, c_end = start, end
            c_kinds = {kind}
    clusters.append((c_start, c_end, c_kinds))
    return clusters


def us_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for US street addresses (e.g. 123 Main Street)."""
    suffixes = (
        "Street|St|Avenue|Ave|Boulevard|Blvd|Drive|Dr|Road|Rd"
        "|Lane|Ln|Way|Court|Ct|Place|Pl|Circle|Cir"
        "|Highway|Hwy|Parkway|Pkwy|Terrace|Ter|Trail|Trl|Loop"
    )
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="us_street",
                regex=(
                    r"\b\d{1,5}\s+[A-Za-z0-9\s]{2,40}?"
                    r"\s(?:" + suffixes + r")\.?\b"
                ),
                score=0.7,
            )
        ],
    )


def ca_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Canadian street addresses (e.g. 200 Granville Street)."""
    suffixes = (
        "Street|St|Avenue|Ave|Boulevard|Blvd|Drive|Dr|Road|Rd"
        "|Lane|Ln|Way|Court|Ct|Crescent|Cres|Place|Pl|Circle|Cir"
        "|Parkway|Pkwy|Terrace|Ter|Trail|Trl"
    )
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="ca_street",
                regex=(
                    r"\b\d{1,5}\s+[A-Za-z0-9\s]{2,40}?"
                    r"\s(?:" + suffixes + r")\.?\b"
                ),
                score=0.7,
            )
        ],
    )


def uk_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for UK street addresses (e.g. 12 Baker Street)."""
    suffixes = (
        "Street|St|Avenue|Ave|Road|Rd|Lane|Ln|Way"
        "|Close|Crescent|Gardens|Grove|Mews|Rise|Row|Square|Walk"
        "|Place|Pl|Court|Ct|Drive|Dr|Terrace|Ter"
        "|Hill|Green|Park|End|Gate|Quay|Wharf|Circus"
    )
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="uk_street",
                regex=(
                    r"\b\d{1,4}\s+[A-Za-z'\s]{2,40}?"
                    r"\s(?:" + suffixes + r")\.?\b"
                ),
                score=0.7,
            )
        ],
    )


def fr_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for French street addresses (e.g. 5 Rue de la Paix)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="fr_street",
                regex=(
                    r"\b\d{1,4}\s+"
                    r"(?:Rue|Avenue|Boulevard|Blvd|Place|Impasse"
                    r"|All[eé]e|Chemin|Route|Passage|Voie|Cit[eé]|Villa|Clos)\b"
                    r"[^,\n]{0,40}"
                ),
                score=0.7,
            )
        ],
    )


def de_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for German street addresses (e.g. Hauptstraße 12)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="de_street",
                regex=(
                    r"\b[A-ZÄÖÜa-zäöüß][A-Za-zäöüßÄÖÜ\s\-]{1,30}"
                    r"(?:stra[ßs]e|str\.|gasse|weg|allee|ring|platz|damm|berg|chaussee)"
                    r"\s+\d{1,4}\b"
                ),
                score=0.7,
            )
        ],
    )


def es_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Spanish street addresses (e.g. Calle Mayor 5)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="es_street",
                regex=(
                    r"\b(?:Calle|C/|Avenida|Avda|Paseo|Plaza"
                    r"|Carretera|Glorieta|Ronda)\b"
                    r"[^,\n]{1,40}?\s+\d{1,4}\b"
                ),
                score=0.7,
            )
        ],
    )


def it_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Italian street addresses (e.g. Via Roma 10)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="it_street",
                regex=(
                    r"\b(?:Via|Viale|Corso|Piazza|Largo|Vicolo"
                    r"|Lungarno|Contrada)\b"
                    r"[^,\n]{1,40}?\s+\d{1,4}\b"
                ),
                score=0.7,
            )
        ],
    )


def nl_street_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Dutch street addresses (e.g. Kerkstraat 12)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="STREET_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="nl_street",
                regex=(
                    r"\b[A-Z][A-Za-z\s\-]{2,30}"
                    r"(?:straat|laan|weg|plein|gracht|kade|dijk|park"
                    r"|dreef|singel|hof|steeg|dam)\s+\d{1,4}\b"
                ),
                score=0.7,
            )
        ],
    )


def us_postal_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for US ZIP codes (e.g. WA 98101, TX 75201-1234).

    Requiring the state-abbreviation prefix avoids false positives on arbitrary
    five-digit numbers.
    """
    return presidio_analyzer.PatternRecognizer(
        supported_entity="POSTAL_CODE",
        patterns=[
            presidio_analyzer.Pattern(
                name="us_zip",
                regex=(
                    r"\b(?:A[KLRZ]|C[AOT]|D[CE]|FL|GA|HI|I[ADLN]|K[SY]|LA"
                    r"|M[ADEINOST]|N[CDHEJMVY]|O[HKR]|P[AR]|RI|S[CD]|T[NX]"
                    r"|UT|V[AIT]|W[AIVY])[,\s]+\d{5}(?:-\d{4})?\b"
                ),
                score=0.75,
            )
        ],
    )


def ca_postal_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Canadian postal codes (e.g. M5X 1A9, V6C 1S4)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="POSTAL_CODE",
        patterns=[
            presidio_analyzer.Pattern(
                name="ca_postal",
                regex=(
                    r"\b[A-CEGHJ-NPR-TV-Z]\d[A-CEGHJ-NPR-TV-Z]"
                    r"\s?\d[A-CEGHJ-NPR-TV-Z]\d\b"
                ),
                score=0.75,
            )
        ],
    )


def uk_postal_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for UK postcodes (e.g. NW1 6XE, SW1A 1AA, M1 2AB)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="POSTAL_CODE",
        patterns=[
            presidio_analyzer.Pattern(
                name="uk_postcode",
                regex=r"\b[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2}\b",
                score=0.75,
            )
        ],
    )


def nl_postal_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for Dutch postal codes (e.g. 1234 AB, 2500 GH)."""
    return presidio_analyzer.PatternRecognizer(
        supported_entity="POSTAL_CODE",
        patterns=[
            presidio_analyzer.Pattern(
                name="nl_postcode",
                regex=r"\b\d{4}\s?[A-Z]{2}\b",
                score=0.75,
            )
        ],
    )


def spaced_email_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for EMAIL_ADDRESS variants with a space before the TLD.

    Covers malformed addresses such as '123@example .com' or 'user@host .de'
    where a single space appears between the domain body and the dot-TLD suffix.
    Presidio's built-in EMAIL_ADDRESS recognizer handles well-formed addresses;
    this recognizer supplements it for the spaced variant.
    """
    return presidio_analyzer.PatternRecognizer(
        supported_entity="EMAIL_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="spaced_tld_email",
                regex=r"\b[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+ \.[a-zA-Z]{2,}\b",
                score=0.85,
            )
        ],
    )


def broad_email_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for malformed / ASR-mangled email addresses.

    Presidio's built-in EMAIL_ADDRESS recognizer requires a well-formed
    domain, so transcribed variants leak the local part: 'x@gmail.ccom'
    (typo TLD), 'x@web..de' (double dot), 'x@gmailundhotmail..com' (spoken
    "und"). This matches any ``local@domain`` where the domain starts with an
    alphanumeric character — deliberately broad, because for PII an occasional
    over-mask (e.g. a stray ``handle@host``) is far cheaper than a leak. The
    ``local@`` prefix is required, so a lone ``@mention`` is not matched.
    """
    return presidio_analyzer.PatternRecognizer(
        supported_entity="EMAIL_ADDRESS",
        patterns=[
            presidio_analyzer.Pattern(
                name="broad_email",
                regex=r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9][a-zA-Z0-9._%+\-]*",
                score=0.85,
            )
        ],
    )


def spelled_out_recognizer() -> presidio_analyzer.PatternRecognizer:
    """A PatternRecognizer for letter-by-letter dictated PII.

    Callers routinely spell names/emails out ('L-O-R-R-A-I-N-E'), which the NER
    model does not recognize as a name, so it leaks. This matches a run of at
    least three single letters joined by hyphen or dot and masks it (as
    SPELLED_PII — a dedicated entity so the PERSON all-caps/model-token filter
    never strips it).

    The separator is deliberately hyphen/dot ONLY, NOT space: dictated PII in
    these transcripts is rendered with dashes ('L-O-R-R-A-I-N-E'), whereas a
    space-separated run of single letters is overwhelmingly benign text
    ('grades A B C', 'sizes S M L') — including it masked such lists wholesale.
    Hyphen/dot boundaries are self-delimiting, so this fires only on genuine
    letter-by-letter spelling.
    """
    return presidio_analyzer.PatternRecognizer(
        supported_entity="SPELLED_PII",
        patterns=[
            presidio_analyzer.Pattern(
                name="spelled_out",
                regex=r"\b(?:[A-Za-z][-.]){2,}[A-Za-z]\b",
                score=0.75,
            )
        ],
    )
