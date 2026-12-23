"""Helpers for building price book XML files."""

import csv
import datetime
import pathlib
import xml.etree.ElementTree as element_tree
import zoneinfo
from typing import Any, Final
from xml.dom import minidom

from sharkninja.common import timestamp_utils
from sharkninja.dtc_pricing import _geography

_ENCODING: Final = "UTF-8"
_NAME_SPACE: Final = "http://www.demandware.com/xml/impex/pricebook/2006-10-31"


def build(
    target_dir: pathlib.Path,
    file_path_mapping: dict[_geography.Country, list[pathlib.Path]],
) -> pathlib.Path:
    """Builds a price book XML file from CSV price spans."""
    price_books = element_tree.Element("pricebooks")
    price_books.set("xmlns", _NAME_SPACE)
    for country, file_paths in file_path_mapping.items():
        price_book = element_tree.SubElement(price_books, "pricebook")
        _add_header(country, price_book)
        price_table_adder = _PriceTableAdder(country.time_zone, price_book)
        for file_path in file_paths:
            with file_path.open() as csv_file:
                csv_reader = csv.DictReader(csv_file)
                rows = list(csv_reader)
                for row in rows:
                    price_table_adder.conditionally_add_price_table(row)
    return _form_xml_file(target_dir, price_books)


def _add_header(
    country: _geography.Country, price_book: element_tree.Element
) -> None:
    header = element_tree.SubElement(price_book, "header")
    price_book_id = f"{country.code}_{country.currency}_SharkNinja_Sale"
    header.set("pricebook-id", price_book_id)
    currency = element_tree.SubElement(header, "currency")
    currency.text = country.currency
    display_name = element_tree.SubElement(header, "display-name")
    display_name.set("xml:lang", "x-default")
    display_name.text = price_book_id.replace("_", " ")
    online_flag = element_tree.SubElement(header, "online-flag")
    online_flag.text = "true"
    parent = element_tree.SubElement(header, "parent")
    parent.text = f"{country.code}_{country.currency}_SharkNinja_List"


class _PriceTableAdder:

    def __init__(
        self, time_zone: zoneinfo.ZoneInfo, price_book: element_tree.Element
    ) -> None:
        self._time_zone = time_zone
        self._price_tables = element_tree.SubElement(
            price_book, "price-tables"
        )
        self._latest_end_date: dict[str, datetime.date] = {}

    def conditionally_add_price_table(self, row: dict[str, Any]) -> None:
        """Adds a price table if the sale is current or upcoming."""
        start_date = _to_date(row["ONLINE_FROM"])
        end_date = _to_date(row["ONLINE_TO"])
        start_date_time = datetime.datetime.combine(
            start_date, datetime.time.min, tzinfo=self._time_zone
        )
        end_date_time = datetime.datetime.combine(
            end_date, datetime.time.max, tzinfo=self._time_zone
        )
        now_utc = timestamp_utils.get_current_time_utc()
        now_country_time_zone = now_utc.astimezone(self._time_zone)
        if end_date_time < now_country_time_zone:
            # Filter out sales which have ended.
            return

        product_id = row["SITE_SKU"]
        if end_date < start_date:
            raise ValueError(
                f"The end date {end_date} is "
                f"before the start date {start_date} "
                f"for the product ID `{product_id}`"
            )
        if product_id in self._latest_end_date:
            if self._latest_end_date[product_id] >= start_date:
                raise ValueError(
                    f"Overlapping price spans for the product ID "
                    f"`{product_id}`. "
                    f"Previous end date: "
                    f"{self._latest_end_date[product_id]}, "
                    f"Current start date: {start_date}"
                )
        self._latest_end_date[product_id] = end_date

        price_table = element_tree.SubElement(
            self._price_tables, "price-table"
        )
        price_table.set("product-id", product_id)
        from_ = element_tree.SubElement(price_table, "online-from")
        from_.text = _to_zulu_format(start_date_time)
        to = element_tree.SubElement(price_table, "online-to")
        to.text = _to_zulu_format(end_date_time)
        amount = element_tree.SubElement(price_table, "amount")
        amount.set("quantity", "1")
        amount.text = row["NEW_PRICE_USD"]


def _form_xml_file(
    target_dir: pathlib.Path, price_books: element_tree.Element
) -> pathlib.Path:
    rough = element_tree.tostring(price_books)
    parsed = minidom.parseString(rough)
    prettified = parsed.toprettyxml(indent="\t", encoding=_ENCODING)
    current_time_utc = timestamp_utils.get_current_time_utc()
    timestamp_str = current_time_utc.strftime("%Y-%m-%d_%H-%M-%S")
    local_file_path = target_dir / f"NA_Sale_Pricebooks_{timestamp_str}.xml"
    local_file_path.write_bytes(prettified)
    return local_file_path


def _to_date(date_str: str) -> datetime.date:
    return datetime.datetime.strptime(date_str, "%Y-%m-%d").date()


def _to_zulu_format(date_time: datetime.datetime) -> str:
    return date_time.astimezone(datetime.timezone.utc).strftime(
        timestamp_utils.ZULU_FORMAT
    )
