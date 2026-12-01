# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

"""FIELD-column value filters for table-model queries.

A ``FieldFilter`` selects table rows by the values of FIELD columns. Pass it as
``field_filter=`` to ``TsFileReader.query_table`` or
``query_table_by_row``; the predicate is pushed down into the native table
query executor. Comparison filters never match NULL cells -- use
:func:`field_is_null` / :func:`field_is_not_null` for NULL checks.

Values may be ``bool``, ``int`` (64-bit range), ``float`` or ``str``. A bool
literal binds only to a BOOLEAN column; a string literal needs a string-like
FIELD column. INT64 and DOUBLE literals are compared in the column's declared
numeric type: on integral columns (INT32/INT64/DATE/TIMESTAMP), literals the
column type cannot represent exactly -- a fractional, NaN/inf or out-of-range
value -- raise ``TypeMismatchError`` instead of being silently narrowed; on
FLOAT/DOUBLE columns the literal is converted to the column type. Column-aware
validation (types and exactness) happens when the filter is used in
``query_table`` / ``query_table_by_row``, not when the filter object is built.
Filter trees may be at most 512 levels of AND/OR/BETWEEN height; NOT does not
add a level because negation preserves height. Deeper trees raise
``ValueError`` at query time.
"""

from numbers import Integral, Real

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

# Literal type tags matching FieldFilterValueType in the C wrapper.
BOOL = 0
INT64 = 1
DOUBLE = 2
STRING = 3

_NUMERIC_VALUE_TYPES = (INT64, DOUBLE)


def _normalize_literal(value, column_name: str, role: str = "comparison value"):
    """Convert a Python value into ``(value, value_type)`` for the native layer.

    numpy scalars are accepted through their ``item()`` conversion. ``None``
    is rejected because a comparison with NULL is never true; use the IS NULL
    predicates instead.
    """
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        value = value.item()
    if isinstance(value, bool):
        return value, BOOL
    if isinstance(value, Integral):
        value = int(value)
        if value < INT64_MIN or value > INT64_MAX:
            raise OverflowError(
                f"{role} for FIELD column {column_name!r} is outside the "
                f"64-bit integer range"
            )
        return value, INT64
    if isinstance(value, Real):
        return float(value), DOUBLE
    if isinstance(value, str):
        return value, STRING
    if value is None:
        raise ValueError(
            f"{role} for FIELD column {column_name!r} cannot be None; "
            f"use field_is_null() or field_is_not_null()"
        )
    raise TypeError(
        f"Unsupported {role} type for FIELD column {column_name!r}: "
        f"{type(value).__name__}; expected bool, int, float or str"
    )


class FieldFilter:
    """Base class for FIELD filters used in table queries."""

    def __and__(self, other):
        return AndFieldFilter(self, other)

    def __or__(self, other):
        return OrFieldFilter(self, other)

    def __invert__(self):
        return NotFieldFilter(self)


class ComparisonFieldFilter(FieldFilter):
    """A FIELD filter comparing a column to a value with a given operator."""

    # Operator constants matching FieldFilterOp in C
    EQ = 0
    NEQ = 1
    LT = 2
    LTEQ = 3
    GT = 4
    GTEQ = 5
    IS_NULL = 6
    IS_NOT_NULL = 7

    # Literal type tags matching FieldFilterValueType in C
    BOOL = BOOL
    INT64 = INT64
    DOUBLE = DOUBLE
    STRING = STRING

    # Operators that take no comparison value.
    _NO_VALUE_OPS = (IS_NULL, IS_NOT_NULL)

    def __init__(self, column_name: str, value, op: int):
        self.column_name = column_name
        self.op = op
        if op in self._NO_VALUE_OPS:
            self.value = None
            self.value_type = None
        else:
            self.value, self.value_type = _normalize_literal(value, column_name)

    def __repr__(self):
        op_names = {
            0: "==",
            1: "!=",
            2: "<",
            3: "<=",
            4: ">",
            5: ">=",
            6: "IS NULL",
            7: "IS NOT NULL",
        }
        if self.op in self._NO_VALUE_OPS:
            return f"FieldFilter({self.column_name} {op_names.get(self.op, '?')})"
        return (
            f"FieldFilter({self.column_name} {op_names.get(self.op, '?')} "
            f"{self.value!r})"
        )


class BetweenFieldFilter(FieldFilter):
    """A FIELD filter for range queries."""

    def __init__(self, column_name: str, lower, upper, is_not: bool = False):
        self.column_name = column_name
        self.lower, lower_type = _normalize_literal(
            lower, column_name, "BETWEEN lower bound"
        )
        self.upper, upper_type = _normalize_literal(
            upper, column_name, "BETWEEN upper bound"
        )
        self.lower_type = lower_type
        self.upper_type = upper_type
        both_numeric = (
            lower_type in _NUMERIC_VALUE_TYPES and upper_type in _NUMERIC_VALUE_TYPES
        )
        if not both_numeric and not (lower_type == upper_type == STRING):
            raise TypeError(
                f"BETWEEN bounds for FIELD column {column_name!r} must both be "
                f"numeric or both be strings"
            )
        self.is_not = is_not

    def __repr__(self):
        op = "NOT BETWEEN" if self.is_not else "BETWEEN"
        return (
            f"FieldFilter({self.column_name} {op} {self.lower!r} "
            f"AND {self.upper!r})"
        )


class AndFieldFilter(FieldFilter):
    """Logical AND of two FIELD filters."""

    def __init__(self, left: FieldFilter, right: FieldFilter):
        self.left = left
        self.right = right

    def __repr__(self):
        return f"({self.left} AND {self.right})"


class OrFieldFilter(FieldFilter):
    """Logical OR of two FIELD filters."""

    def __init__(self, left: FieldFilter, right: FieldFilter):
        self.left = left
        self.right = right

    def __repr__(self):
        return f"({self.left} OR {self.right})"


class NotFieldFilter(FieldFilter):
    """Logical NOT of a FIELD filter.

    A negated comparison never matches NULL cells; NOT(IS NOT NULL) becomes
    IS NULL and does match them.
    """

    def __init__(self, filter: FieldFilter):
        self.filter = filter

    def __repr__(self):
        return f"NOT({self.filter})"


# Convenience factory functions
def field_eq(column_name: str, value) -> FieldFilter:
    """Create a FIELD equality filter: column == value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.EQ)


def field_neq(column_name: str, value) -> FieldFilter:
    """Create a FIELD inequality filter: column != value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.NEQ)


def field_lt(column_name: str, value) -> FieldFilter:
    """Create a FIELD less-than filter: column < value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.LT)


def field_lteq(column_name: str, value) -> FieldFilter:
    """Create a FIELD less-than-or-equal filter: column <= value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.LTEQ)


def field_gt(column_name: str, value) -> FieldFilter:
    """Create a FIELD greater-than filter: column > value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.GT)


def field_gteq(column_name: str, value) -> FieldFilter:
    """Create a FIELD greater-than-or-equal filter: column >= value."""
    return ComparisonFieldFilter(column_name, value, ComparisonFieldFilter.GTEQ)


def field_is_null(column_name: str) -> FieldFilter:
    """Create a FIELD IS NULL filter: the cell has no value."""
    return ComparisonFieldFilter(column_name, None, ComparisonFieldFilter.IS_NULL)


def field_is_not_null(column_name: str) -> FieldFilter:
    """Create a FIELD IS NOT NULL filter: the cell has a value."""
    return ComparisonFieldFilter(column_name, None, ComparisonFieldFilter.IS_NOT_NULL)


def field_between(column_name: str, lower, upper) -> FieldFilter:
    """Create a FIELD BETWEEN filter: lower <= column <= upper."""
    return BetweenFieldFilter(column_name, lower, upper, is_not=False)


def field_not_between(column_name: str, lower, upper) -> FieldFilter:
    """Create a FIELD NOT BETWEEN filter. NULL cells never match."""
    return BetweenFieldFilter(column_name, lower, upper, is_not=True)
