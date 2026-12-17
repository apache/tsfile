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


"""Compatibility names for TAG expressions and prepared query cache keys."""

from .expression import (
    Comparison as ComparisonTagFilter,
    Between as BetweenTagFilter,
    And as AndTagFilter,
    Or as OrTagFilter,
    Not as NotTagFilter,
    Expression as TagFilter,
    _MAX_EXPRESSION_DEPTH,
    col,
)


def cache_key(tag_filter, depth=0):
    """Return a hashable structural key for a tag filter.

    ``None`` means the filter is absent or contains an unknown node, in which
    case callers must not cache a resolved device for it.
    """
    if depth >= _MAX_EXPRESSION_DEPTH:
        raise ValueError(
            f"Expression exceeds the maximum depth of {_MAX_EXPRESSION_DEPTH}"
        )
    if tag_filter is None:
        return None
    if isinstance(tag_filter, ComparisonTagFilter):
        return ("cmp", tag_filter.column_name.lower(), tag_filter.op, tag_filter.value)
    if isinstance(tag_filter, BetweenTagFilter):
        return (
            "between",
            tag_filter.column_name.lower(),
            tag_filter.lower,
            tag_filter.upper,
            tag_filter.is_not,
        )
    if isinstance(tag_filter, AndTagFilter):
        left = cache_key(tag_filter.left, depth + 1)
        right = cache_key(tag_filter.right, depth + 1)
        if left is None or right is None:
            return None
        return ("and", left, right)
    if isinstance(tag_filter, OrTagFilter):
        left = cache_key(tag_filter.left, depth + 1)
        right = cache_key(tag_filter.right, depth + 1)
        if left is None or right is None:
            return None
        return ("or", left, right)
    if isinstance(tag_filter, NotTagFilter):
        inner = cache_key(tag_filter.filter, depth + 1)
        if inner is None:
            return None
        return ("not", inner)
    return None


# Convenience factory functions
def tag_eq(column_name: str, value: str) -> TagFilter:
    """Create a tag equality filter: column == value."""
    return col(column_name) == value


def tag_neq(column_name: str, value: str) -> TagFilter:
    """Create a tag inequality filter: column != value."""
    return col(column_name) != value


def tag_lt(column_name: str, value: str) -> TagFilter:
    """Create a tag less-than filter: column < value."""
    return col(column_name) < value


def tag_lteq(column_name: str, value: str) -> TagFilter:
    """Create a tag less-than-or-equal filter: column <= value."""
    return col(column_name) <= value


def tag_gt(column_name: str, value: str) -> TagFilter:
    """Create a tag greater-than filter: column > value."""
    return col(column_name) > value


def tag_gteq(column_name: str, value: str) -> TagFilter:
    """Create a tag greater-than-or-equal filter: column >= value."""
    return col(column_name) >= value


def tag_regexp(column_name: str, pattern: str) -> TagFilter:
    """Create a tag regex match filter."""
    return col(column_name).regexp(pattern)


def tag_not_regexp(column_name: str, pattern: str) -> TagFilter:
    """Create a tag regex not-match filter."""
    return col(column_name).not_regexp(pattern)


def tag_is_null(column_name: str) -> TagFilter:
    """Create a tag IS NULL filter: the device has no value for this tag column."""
    return col(column_name).is_null()


def tag_is_not_null(column_name: str) -> TagFilter:
    """Create a tag IS NOT NULL filter: the device has a value for this tag column."""
    return col(column_name).is_not_null()


def tag_between(column_name: str, lower: str, upper: str) -> TagFilter:
    """Create a tag BETWEEN filter: lower <= column <= upper."""
    return col(column_name).between(lower, upper)


def tag_not_between(column_name: str, lower: str, upper: str) -> TagFilter:
    """Create a tag NOT BETWEEN filter."""
    return col(column_name).not_between(lower, upper)
