"""Every live vendor feed, validated at import: a bad record stops the
code location from loading, not a delivery from loading."""

import pathlib
from collections.abc import Mapping
from typing import Final

import yaml

from sharkninja.vendor_email import _feeds
from sharkninja.vendor_email.records import (
    athena,
    barrett,
    delmar,
    dhl_mexico,
    drayage,
    dsv_europe,
    dsv_inventory,
    dsv_ontario_pickslips,
    great_bear,
    gxo,
    kuehne_nagel,
    metro,
    motivational,
    motivational_parcel,
    mx1,
    nfi_inventory,
    unis,
    universal,
    whistl,
    xpo,
)

_FEEDS: Final[tuple[_feeds.Feed, ...]] = (
    *unis.FEEDS,
    *motivational.FEEDS,
    *gxo.FEEDS,
    *universal.FEEDS,
    *barrett.FEEDS,
    *metro.FEEDS,
    *dhl_mexico.FEEDS,
    *great_bear.FEEDS,
    *kuehne_nagel.FEEDS,
    *dsv_europe.FEEDS,
    *dsv_ontario_pickslips.FEEDS,
    *whistl.FEEDS,
    *dsv_inventory.FEEDS,
    *nfi_inventory.FEEDS,
    *mx1.FEEDS,
    *delmar.FEEDS,
    *athena.FEEDS,
    *motivational_parcel.FEEDS,
    *drayage.FEEDS,
    *xpo.FEEDS,
)

_HEADER_MAPS: Final = pathlib.Path(__file__).with_name("header_maps.yml")


def load_header_maps(path: pathlib.Path) -> Mapping[str, Mapping[str, str]]:
    """The map of each feed in a YAML file. An empty file has none.

    Raises:
        ValueError: The file is not valid YAML, repeats a key, or is not a
            mapping of feed ids.
    """
    try:
        text = path.read_text(encoding="utf-8")
        root = yaml.compose(text, Loader=yaml.SafeLoader)
        if root is not None:
            _reject_repeated_keys(root)
        maps = yaml.safe_load(text)
    except (yaml.YAMLError, ValueError) as error:
        raise ValueError(f"{path.name} is not valid: {error}") from error
    if maps is None:
        return {}
    if not isinstance(maps, dict):
        raise ValueError(f"{path.name} must map feed ids to header maps")
    return maps


def with_header_maps(
    feeds: tuple[_feeds.Feed, ...], maps: Mapping[str, Mapping[str, str]]
) -> tuple[_feeds.Feed, ...]:
    """The feeds, each with its map of source header to declared header.

    Raises:
        ValueError: A record sets its own map, a map names an unknown feed
            or an undeclared column, or a header or column is not a string.
    """
    unknown_feeds = set(maps) - {feed.feed_id for feed in feeds}
    if unknown_feeds:
        raise ValueError(
            "header_maps.yml names unknown feeds "
            f"{sorted(unknown_feeds, key=str)}"
        )
    mapped = []
    for feed in feeds:
        if feed.header_map:
            raise ValueError(f"{feed.feed_id} sets header_map in its record")
        entries = maps.get(feed.feed_id, {})
        if not isinstance(entries, Mapping):
            raise ValueError(f"{feed.feed_id} must map headers to columns")
        headers = {column.name: column.header for column in feed.columns}
        pairs: dict[str, str] = {}
        for source, name in entries.items():
            # YAML reads a bare `no`, `007` or empty value as a bool, int
            # or None, which would quietly change the header.
            if not isinstance(source, str) or not isinstance(name, str):
                raise ValueError(
                    f"{feed.feed_id} maps {source!r} onto {name!r}: quote "
                    'both as strings, and use "" to drop a column'
                )
            name = name.strip().lower()
            if name and name not in headers:
                raise ValueError(
                    f"{feed.feed_id} maps {source!r} onto {name!r}, which the "
                    "feed does not declare"
                )
            key = _feeds.header_key(source)
            if key in pairs:
                raise ValueError(f"{feed.feed_id} maps {source!r} twice")
            pairs[key] = headers.get(name, "")
        mapped.append(feed._replace(header_map=tuple(pairs.items())))
    return tuple(mapped)


def _reject_repeated_keys(node: yaml.Node) -> None:
    """Raises ValueError if a mapping in the YAML tree repeats a key."""
    if isinstance(node, yaml.MappingNode):
        keys = [str(key.value) for key, _ in node.value]
        repeated = sorted({key for key in keys if keys.count(key) > 1})
        if repeated:
            raise ValueError(f"repeats the keys {repeated}")
        children = [child for pair in node.value for child in pair]
    elif isinstance(node, yaml.SequenceNode):
        children = node.value
    else:
        return
    for child in children:
        _reject_repeated_keys(child)


FEEDS: Final = with_header_maps(_FEEDS, load_header_maps(_HEADER_MAPS))

_feeds.validate(FEEDS)
