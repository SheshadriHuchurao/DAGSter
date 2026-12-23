"""This module supplements `enum` of Python's standard library."""

import enum


class NameEnum(enum.StrEnum):
    """Using `auto` results in the member name as the value."""

    @staticmethod
    def _generate_next_value_(name, start, count, last_values):
        return name.upper()
