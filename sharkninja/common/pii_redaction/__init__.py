"""Reusable, source-agnostic PII redaction library.

The core hashing and Presidio-anonymization primitives in ``engine`` are
moved verbatim from the Zoom ``interaction_detail`` asset; their behavior on
that shared core is intentionally unchanged. This package then adds masking
coverage the legacy asset never had — broader email/spelled-PII recognizers
and a residual-PII scrub — so overall output is a strict superset, not a
byte-for-byte match, of the legacy asset's.
"""
