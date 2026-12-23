"""Config-driven redaction of Snowflake row dicts (scalar + VARIANT)."""

from __future__ import annotations

import dataclasses
from typing import Any

from sharkninja.common.pii_redaction import (
    _variant_json,
    cache,
    config,
    engine,
    strategies,
)

# (container, key, original string) for each JSON-encoded object decoded in
# place so its fields can be redacted, in the order they were decoded.
_Decoded = list[tuple[dict[str, Any], str, str]]


def _leaf_targets(
    row: dict[str, Any], path: str, leaf: str, decoded: _Decoded
) -> list[dict[str, Any]]:
    """Dict containers that hold the last field of ``leaf``.

    An object path decodes JSON-encoded objects. It fails on a value that it
    cannot redact.
    """
    column = config.parse_column_path(path)[0]
    *parents, key = leaf.split(".")
    is_array = config.is_array_path(path)
    if is_array:
        value = row.get(column)
        items = value if isinstance(value, list) else [value]
    else:
        items, parents = [row], [column, *parents]
    targets = []
    for item in items:
        container = item
        for parent in parents:
            try:
                container = _descend(container, parent, decoded)
            except ValueError as exc:
                raise ValueError(f"{path}: {exc}") from exc
        if isinstance(container, dict) and key in container:
            if not is_array and isinstance(container[key], (dict, list)):
                raise ValueError(f"{path}: {key!r} holds an object or array")
            targets.append(container)
    return targets


def _descend(container: Any, key: str, decoded: _Decoded) -> Any:
    """``container[key]``, decoded in place if it is a JSON-encoded object.

    Other shapes raise, because the redactor cannot read inside them.
    """
    if container is None:
        return None
    if not isinstance(container, dict):
        raise ValueError(f"expected an object above {key!r}")
    value = container.get(key)
    if value is None or isinstance(value, dict):
        return value
    parsed = _decode_object(value) if isinstance(value, str) else None
    if parsed is None:
        raise ValueError(f"{key!r} is neither an object nor a JSON object")
    container[key] = parsed
    decoded.append((container, key, value))
    return parsed


def _decode_object(value: str) -> "dict[str, Any] | None":
    """The object ``value`` encodes, or None if it encodes anything else."""
    try:
        parsed = _variant_json.loads_strict(value)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _reencode(decoded: _Decoded) -> None:
    """Re-encodes decoded objects to JSON strings, innermost first.

    An unchanged object gets its original string back.
    """
    for container, key, original in reversed(decoded):
        if container[key] == _variant_json.loads(original):
            container[key] = original
        else:
            container[key] = _variant_json.dumps(
                container[key], ensure_ascii=False
            )


def _row_extra_names(
    rows: list[dict[str, Any]],
    cfg: config.TableRedactionConfig,
    decoded: _Decoded,
) -> list[frozenset[str]]:
    """Per-row assignee names extracted from every TEXT_ASSIGNEE path.

    These names are force-redacted across all of the row's text columns so a
    name Presidio's NER misses in one field is still masked in the others
    (parity with the original cross-field ``extra_names`` behavior).
    """
    extras: list[set[str]] = [set() for _ in rows]
    for path, strategy in cfg.columns.items():
        if strategy is not strategies.Strategy.TEXT_ASSIGNEE:
            continue
        column, leaf = config.parse_column_path(path)
        for index, row in enumerate(rows):
            if leaf is None:
                value = row.get(column)
                if isinstance(value, str):
                    extras[index] |= engine.extract_next_step_assignee(value)
            else:
                key = leaf.rsplit(".", 1)[-1]
                for target in _leaf_targets(row, path, leaf, decoded):
                    value = target.get(key)
                    if isinstance(value, str):
                        extras[index] |= engine.extract_next_step_assignee(
                            value
                        )
    return [frozenset(names) for names in extras]


@dataclasses.dataclass
class _PathValues:
    """Redactable values for one column path plus where to write them back.

    ``values[i]`` belongs to row ``value_rows[i]``. ``scalar_targets`` (row
    indices) and ``leaf_refs`` (container + key) record the write-back target —
    a scalar column vs a VARIANT leaf; exactly one is populated (per
    ``leaf is None``).
    """

    scalar_targets: list[int]
    leaf_refs: list[tuple[dict[str, Any], str]]
    value_rows: list[int]
    values: list[Any]


def _collect_path_values(
    rows: list[dict[str, Any]],
    path: str,
    decoded: _Decoded,
) -> _PathValues:
    """Gathers the redactable values for one column path across all rows."""
    column, leaf = config.parse_column_path(path)
    collected = _PathValues([], [], [], [])
    for index, row in enumerate(rows):
        if leaf is None:
            if column not in row:
                continue
            collected.scalar_targets.append(index)
            collected.value_rows.append(index)
            collected.values.append(row.get(column))
        else:
            key = leaf.rsplit(".", 1)[-1]
            for target in _leaf_targets(row, path, leaf, decoded):
                collected.leaf_refs.append((target, key))
                collected.value_rows.append(index)
                collected.values.append(target.get(key))
    return collected


def _extras_for_path(
    strategy: strategies.Strategy,
    values: list[Any],
    value_rows: list[int],
    row_extras: list[frozenset[str]],
) -> list[frozenset[str]]:
    """Force-redacts extra-name set aligned 1:1 with ``values`` for one path."""
    if strategy is strategies.Strategy.TEXT_ASSIGNEE:
        # A TEXT_ASSIGNEE value is force-redacted with ONLY its own extracted
        # assignee (per-item), never sibling items' names — matches the
        # original per-item scoping.
        return [
            (
                engine.extract_next_step_assignee(v)
                if isinstance(v, str)
                else frozenset()
            )
            for v in values
        ]
    # Plain TEXT columns (summary, transcript items) get the row's
    # record-level union of assignee names as a cross-field backstop.
    return [row_extras[i] for i in value_rows]


def _write_back(
    rows: list[dict[str, Any]],
    column: str,
    leaf: "str | None",
    collected: _PathValues,
    new_values: list[Any],
) -> None:
    """Writes ``new_values`` back into their scalar column / VARIANT leaf."""
    if leaf is None:
        for cursor, index in enumerate(collected.scalar_targets):
            rows[index][column] = new_values[cursor]
    else:
        for cursor, (target, key) in enumerate(collected.leaf_refs):
            target[key] = new_values[cursor]


def redact_rows(
    rows: list[dict[str, Any]],
    cfg: config.TableRedactionConfig,
    cache_conn: "Any | None" = None,
    refresh_cache: bool = False,
) -> list[dict[str, Any]]:
    """Redacts ``rows`` in place per ``cfg`` and return them.

    Mutates the given rows (the caller reads them straight from the source
    batch and discards them afterward, so the previous defensive deepcopy of
    entire transcript arrays was pure overhead). Text columns are redacted
    with the row's record-level assignee names as extras; values for each
    path are collected across all rows and redacted in one batched call.

    When ``cache_conn`` (a Snowflake connection) is supplied, free-text
    redaction is served from the persistent ``(text, extras)``-keyed cache;
    when it is ``None`` behavior is byte-for-byte identical to the non-cached
    path (unit tests and dry runs pass ``None``).
    """
    redacted = rows
    # Cache lives in this source's redacted schema; derive it once per call.
    cache_target = (
        cache.CacheTarget(cache_conn, cache.cache_table(cfg.target_table))
        if cache_conn is not None
        else None
    )
    decoded: _Decoded = []
    row_extras = _row_extra_names(redacted, cfg, decoded)
    for path, strategy in cfg.columns.items():
        column, leaf = config.parse_column_path(path)
        collected = _collect_path_values(redacted, path, decoded)
        if not collected.values:
            continue
        extras = _extras_for_path(
            strategy, collected.values, collected.value_rows, row_extras
        )
        # HASH is cheap + deterministic (never cached); only the expensive
        # free-text strategies route through the per-schema cache when enabled.
        if strategy is strategies.Strategy.HASH:
            new_values = strategies.apply_hash(collected.values)
        else:
            new_values = strategies.apply_text(
                collected.values,
                extras,
                cache_target=cache_target,
                refresh_cache=refresh_cache,
                column_path=path,
            )
        _write_back(redacted, column, leaf, collected, new_values)
    _reencode(decoded)
    return redacted
