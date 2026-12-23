"""Full-snapshot extraction of TEEXMA metadata, objects, and values."""

import collections
import gzip
import json
import logging
import pathlib
from collections.abc import Iterable, Mapping
from typing import Any

import dagster

from . import _api, _constants

Record = dict[str, Any]


def extract_all(
    client: _api.Client,
    output_dir: pathlib.Path,
    logger: logging.Logger | dagster.DagsterLogManager,
) -> dict[str, int]:
    """Writes every data set as gzipped JSON lines. Returns the row counts.

    The function writes no file until every API call and check passes.
    """
    data_sets = _metadata_data_sets(client)
    attributes = data_sets[_constants.ATTRIBUTES]
    objects, values, hidden_ids = _objects_and_values(
        client, attributes, logger
    )

    excluded = confidential_object_ids(
        attributes, data_sets[_constants.ENUM_VALUES], objects, values
    )
    logger.info("Confidential filter dropped %d records", len(excluded))
    data_sets[_constants.OBJECTS] = [
        o for o in objects if o["id"] not in excluded
    ]
    # The filter reads the raw link lists, so it still sees a child of a hidden
    # parent. The hidden ids leave the link lists only after the filter ran.
    if hidden_ids:
        logger.info(
            "Removing the hidden object ids %s from link lists",
            sorted(hidden_ids)[:10],
        )
    data_sets[_constants.ATTRIBUTE_VALUES] = remove_excluded_values(
        values, excluded | hidden_ids
    )

    counts = {}
    for data_set, records in data_sets.items():
        write_json_lines(output_dir / data_set, records)
        counts[data_set] = len(records)
    (output_dir / _constants.MANIFEST_FILE).write_text(
        json.dumps(counts), encoding="utf-8"
    )
    return counts


def data_attribute_ids(
    attributes: Iterable[Record], object_type_id: int
) -> list[int]:
    """Ids of the attributes of an object type that hold data to extract."""
    skipped_types = (
        _constants.SKIPPED_DATA_TYPES | _constants.SKIPPED_DATA_TYPES_PERSONAL
    )
    return [
        a["id"]
        for a in attributes
        if a.get("idObjectType") == object_type_id
        and a.get("dataType") not in skipped_types
        and not any(
            fragment in str(a.get("name", "")).lower()
            for fragment in _constants.SKIPPED_NAME_FRAGMENTS
        )
        and a.get("name") not in _constants.SKIPPED_FIELD_NAMES
        and a.get("idTableType") not in _constants.SKIPPED_TABLE_TYPE_IDS
        and (object_type_id, a.get("name"))
        not in _constants.SKIPPED_TYPE_FIELDS
    ]


def merge_values(values: Iterable[Record]) -> list[Record]:
    """One value per object and attribute.

    An association can return twice with part of the linked ids each time.
    """
    merged: dict[tuple[Any, Any], Record] = {}
    for value in values:
        key = (value.get("idObject"), value.get("idAttribute"))
        if key not in merged:
            merged[key] = dict(value)
        elif "linkedIds" in value:
            combined = set(merged[key].get("linkedIds") or [])
            combined.update(value.get("linkedIds") or [])
            merged[key]["linkedIds"] = sorted(combined)
    return list(merged.values())


def drop_values_of_unlisted_objects(
    values: Iterable[Record],
    objects: Iterable[Record],
    logger: logging.Logger | dagster.DagsterLogManager,
) -> tuple[list[Record], set[int]]:
    """The values of listed objects, and the ids of the unlisted objects.

    The filter would miss values of objects that the API does not list.
    """
    listed = {o["id"] for o in objects}
    kept = []
    dropped: collections.Counter[Any] = collections.Counter()
    for value in values:
        if value.get("idObject") in listed:
            kept.append(value)
        else:
            dropped[value.get("idObject")] += 1
    if dropped:
        logger.warning(
            "Dropped %d values of %d objects that the API did not list: %s",
            sum(dropped.values()),
            len(dropped),
            sorted(dropped, key=str)[:10],
        )
    return kept, {i for i in dropped if i is not None}


def confidential_object_ids(
    attributes: Iterable[Record],
    enum_values: Iterable[Record],
    objects: Iterable[Record],
    values: Iterable[Record],
) -> set[int]:
    """Ids of confidential records and the records below them.

    A record whose parent the account cannot read counts as confidential.
    """
    attributes = list(attributes)
    tag_to_attribute = _tag_to_attribute(attributes)
    parent_fields = _parent_link_fields(attributes, tag_to_attribute)
    confidential_values = confidential_value_ids(enum_values)
    links = _linked_ids_by_attribute(values)
    type_of = {o["id"]: o.get("idObjectType") for o in objects}

    excluded = _children_of_unreadable_parents(links, parent_fields, type_of)
    for tag, owner in _constants.CONFIDENTIALITY_TAGS.items():
        for object_id, linked in links[tag_to_attribute[tag]].items():
            if (
                type_of.get(object_id) == owner
                and set(linked) & confidential_values
            ):
                excluded.add(object_id)

    while _exclude_children(
        excluded, links, parent_fields, tag_to_attribute, type_of
    ):
        pass
    return excluded


def confidential_value_ids(enum_values: Iterable[Record]) -> set[int]:
    """Ids of the "Confidential" values of the confidentiality pick-lists."""
    found = {
        int(v["id"])
        for v in enum_values
        if v.get("name") == _constants.CONFIDENTIAL_LABEL
        and str(v.get("idObjectTypeName", "")).endswith(
            _constants.CONFIDENTIALITY_ENUM_SUFFIX
        )
    }
    if not _constants.CONFIDENTIAL_VALUE_IDS <= found:
        raise _api.TeexmaError(
            "The Confidential pick-list values changed; the run stops"
        )
    return found


def remove_excluded_values(
    values: Iterable[Record], excluded: set[int]
) -> list[Record]:
    """Values of kept records, without links to excluded records."""
    kept = []
    for value in values:
        if value.get("idObject") in excluded:
            continue
        if "linkedIds" in value:
            linked = [
                i for i in value.get("linkedIds") or [] if i not in excluded
            ]
            if not linked:
                continue
            value = {**value, "linkedIds": linked}
        kept.append(value)
    return kept


def write_json_lines(dir_: pathlib.Path, records: list[Record]) -> None:
    """Writes records as gzipped JSON lines, split across files."""
    dir_.mkdir(parents=True, exist_ok=True)
    for index, start in enumerate(
        range(0, len(records), _constants.RECORDS_PER_FILE)
    ):
        path = dir_ / f"part_{index:04d}.json.gz"
        with gzip.open(path, "wt", encoding="utf-8") as file:
            for record in records[start : start + _constants.RECORDS_PER_FILE]:
                file.write(json.dumps(record, ensure_ascii=False))
                file.write("\n")


def _parent_link_fields(
    attributes: list[Record], tag_to_attribute: Mapping[str, Any]
) -> list[tuple[int, Any]]:
    """(child type, attribute id) of every parent link, with or without a tag.

    A missing untagged link attribute stops the run.
    """
    by_id = {a["id"]: a for a in attributes}
    for child_type, attribute_id, _ in _constants.UNTAGGED_PARENT_LINKS:
        attribute = by_id.get(attribute_id, {})
        if attribute.get("dataType") not in _constants.LINK_DATA_TYPES or (
            attribute_id not in data_attribute_ids(attributes, child_type)
        ):
            raise _api.TeexmaError(
                f"Link attribute {attribute_id} of object type {child_type} "
                "is missing; the run stops"
            )
    return [
        (child_type, tag_to_attribute[tag])
        for child_type, tag, _ in _constants.PARENT_LINKS
    ] + [
        (child_type, attribute_id)
        for child_type, attribute_id, _ in _constants.UNTAGGED_PARENT_LINKS
    ]


def _children_of_unreadable_parents(
    links: Mapping[Any, dict[Any, list[int]]],
    parent_fields: Iterable[tuple[int, Any]],
    type_of: Mapping[int, Any],
) -> set[int]:
    """Records that link to a parent the account cannot read.

    The integration account cannot read all confidential projects.
    """
    return {
        object_id
        for child_type, attribute_id in parent_fields
        for object_id, linked in links[attribute_id].items()
        if type_of.get(object_id) == child_type
        and any(i not in type_of for i in linked)
    }


def _exclude_children(
    excluded: set[int],
    links: Mapping[Any, dict[Any, list[int]]],
    parent_fields: Iterable[tuple[int, Any]],
    tag_to_attribute: Mapping[str, Any],
    type_of: Mapping[int, Any],
) -> bool:
    """Adds the children of excluded records.

    Returns True when it adds any child.
    """
    added: set[int] = set()
    for child_type, attribute_id in parent_fields:
        for object_id, linked in links[attribute_id].items():
            if type_of.get(object_id) == child_type and set(linked) & excluded:
                added.add(object_id)
    for parent_type, tag, child_type in _constants.CHILD_LIST_LINKS:
        for parent_id, linked in links[tag_to_attribute[tag]].items():
            if parent_id in excluded and type_of.get(parent_id) == parent_type:
                added.update(i for i in linked if type_of.get(i) == child_type)
    added -= excluded
    excluded |= added
    return bool(added)


def _metadata_data_sets(client: _api.Client) -> dict[str, list[Record]]:
    """The structure metadata and pick-list values, by data set."""
    object_types = client.get_list(_constants.OBJECT_TYPES_ENDPOINT)
    data_sets = {
        _constants.OBJECT_TYPES: object_types,
        _constants.ATTRIBUTES: client.get_list(_constants.ATTRIBUTES_ENDPOINT),
        _constants.TABLE_TYPES: client.get_list(
            _constants.TABLE_TYPES_ENDPOINT
        ),
        _constants.UNITS: client.get_list(_constants.UNITS_ENDPOINT),
        _constants.LINK_TYPES: client.get_list(_constants.LINK_TYPES_ENDPOINT),
        _constants.ENUM_VALUES: _enum_values(client, object_types),
    }
    for data_set, records in data_sets.items():
        if not records:
            raise _api.TeexmaError(
                f"TEEXMA returned no {data_set}; the run stops so that "
                "the tables are not emptied"
            )
    return data_sets


def _objects_and_values(
    client: _api.Client,
    attributes: list[Record],
    logger: logging.Logger | dagster.DagsterLogManager,
) -> tuple[list[Record], list[Record], set[int]]:
    """The records (no folders), their values, and the hidden object ids.

    A hidden object has values in the API response but is in no object list.
    """
    objects: list[Record] = []
    values: list[Record] = []
    unlisted: set[int] = set()
    for object_type_id, name in _constants.OBJECT_TYPE_IDS.items():
        records = [
            o
            for o in client.list_objects(object_type_id)
            if not o.get("isFolder")
        ]
        if any(o.get("idObjectType") != object_type_id for o in records):
            raise _api.TeexmaError(
                f"TEEXMA returned records without the type {name} "
                f"({object_type_id}); the run stops"
            )
        type_values = merge_values(
            client.read_values(
                [o["id"] for o in records],
                data_attribute_ids(attributes, object_type_id),
            )
        )
        type_values, type_unlisted = drop_values_of_unlisted_objects(
            type_values, records, logger
        )
        unlisted |= type_unlisted
        if not records and object_type_id in _constants.ALLOW_EMPTY_TYPE_IDS:
            logger.warning("No records for %s; loading it as empty", name)
            continue
        if not records or not type_values:
            raise _api.TeexmaError(
                f"TEEXMA returned no records or values for {name} "
                f"({object_type_id}); the run stops"
            )
        logger.info(
            "Read %d records and %d values for %s",
            len(records),
            len(type_values),
            name,
        )
        objects.extend(records)
        values.extend(type_values)
    # An object that another type lists is not hidden.
    return objects, values, unlisted - {o["id"] for o in objects}


def _enum_values(
    client: _api.Client, object_types: Iterable[Record]
) -> list[Record]:
    """The values of every pick-list, with the name of their pick-list."""
    enum_types = [
        t for t in object_types if t.get("type") == _constants.ENUMERATION_TYPE
    ]
    lists = client.list_objects_many([t["id"] for t in enum_types])
    return [
        {**value, "idObjectTypeName": enum_type.get("name")}
        for enum_type, values in zip(enum_types, lists)
        for value in values
        if not value.get("isFolder")
    ]


def _tag_to_attribute(attributes: Iterable[Record]) -> dict[str, Any]:
    """Attribute ids by tag, for the link attributes that the run extracts.

    Every tag that the filter uses must be on exactly one such attribute.
    """
    attributes = list(attributes)
    extracted = {
        attribute_id
        for type_id in _constants.OBJECT_TYPE_IDS
        for attribute_id in data_attribute_ids(attributes, type_id)
    }
    owners: dict[str, list[Any]] = collections.defaultdict(list)
    for a in attributes:
        if (
            a["id"] in extracted
            and a.get("dataType") in _constants.LINK_DATA_TYPES
        ):
            for tag in a.get("tags") or []:
                owners[tag].append(a["id"])
    needed = (
        set(_constants.CONFIDENTIALITY_TAGS)
        | {tag for _, tag, _ in _constants.PARENT_LINKS}
        | {tag for _, tag, _ in _constants.CHILD_LIST_LINKS}
    )
    missing = sorted(needed - owners.keys())
    if missing:
        raise _api.TeexmaError(
            f"No extracted link attribute has the tags {missing}; the run stops"
        )
    shared = sorted(tag for tag in needed if len(owners[tag]) > 1)
    if shared:
        raise _api.TeexmaError(
            f"More than one link attribute has the tags {shared}; the run stops"
        )
    tag_to_attribute = {tag: ids[0] for tag, ids in owners.items()}
    _check_link_tag_owners(attributes, tag_to_attribute)
    return tag_to_attribute


def _check_link_tag_owners(
    attributes: Iterable[Record], tag_to_attribute: Mapping[str, Any]
) -> None:
    """Stops the run if a filter tag sits on a field of another object type.

    The filter checks the record type, so it would skip those fields silently.
    """
    expected = (
        dict(_constants.CONFIDENTIALITY_TAGS)
        | {tag: child for child, tag, _ in _constants.PARENT_LINKS}
        | {tag: parent for parent, tag, _ in _constants.CHILD_LIST_LINKS}
    )
    type_of = {a["id"]: a.get("idObjectType") for a in attributes}
    moved = sorted(
        tag
        for tag, owner in expected.items()
        if type_of.get(tag_to_attribute[tag]) != owner
    )
    if moved:
        raise _api.TeexmaError(
            f"The tags {moved} are on fields of another object type; the run stops"
        )


def _linked_ids_by_attribute(
    values: Iterable[Record],
) -> Mapping[Any, dict[Any, list[int]]]:
    """Linked ids per attribute id and object id."""
    links: dict[Any, dict[Any, list[int]]] = collections.defaultdict(dict)
    for value in values:
        if "linkedIds" in value:
            links[value.get("idAttribute")][value.get("idObject")] = [
                int(i) for i in value.get("linkedIds") or []
            ]
    return links
