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

"""Unit tests for the pure-Python FieldFilter DSL (no native calls)."""

import pytest

from tsfile import (
    FieldFilter,
    field_eq,
    field_neq,
    field_lt,
    field_lteq,
    field_gt,
    field_gteq,
    field_is_null,
    field_is_not_null,
    field_between,
    field_not_between,
)
from tsfile.field_filter import (
    AndFieldFilter,
    BetweenFieldFilter,
    ComparisonFieldFilter,
    NotFieldFilter,
    OrFieldFilter,
)


def test_factories_build_comparison_filters():
    cases = [
        (field_eq("value", 1.5), ComparisonFieldFilter.EQ),
        (field_neq("value", 1.5), ComparisonFieldFilter.NEQ),
        (field_lt("value", 1.5), ComparisonFieldFilter.LT),
        (field_lteq("value", 1.5), ComparisonFieldFilter.LTEQ),
        (field_gt("value", 1.5), ComparisonFieldFilter.GT),
        (field_gteq("value", 1.5), ComparisonFieldFilter.GTEQ),
        (field_is_null("value"), ComparisonFieldFilter.IS_NULL),
        (field_is_not_null("value"), ComparisonFieldFilter.IS_NOT_NULL),
    ]
    for field_filter, op in cases:
        assert isinstance(field_filter, ComparisonFieldFilter)
        assert isinstance(field_filter, FieldFilter)
        assert field_filter.column_name == "value"
        assert field_filter.op == op


def test_repr_matches_tag_filter_style():
    assert repr(field_eq("value", 3.0)) == "FieldFilter(value == 3.0)"
    assert repr(field_is_null("value")) == "FieldFilter(value IS NULL)"
    assert repr(field_between("value", 1, 2)) == ("FieldFilter(value BETWEEN 1 AND 2)")
    assert repr(field_not_between("value", 1, 2)) == (
        "FieldFilter(value NOT BETWEEN 1 AND 2)"
    )
    combined = field_eq("a", 1) & field_gt("b", 2.0)
    assert repr(combined) == "(FieldFilter(a == 1) AND FieldFilter(b > 2.0))"
    assert repr(~field_eq("a", 1)) == "NOT(FieldFilter(a == 1))"


def test_logical_composition():
    left = field_eq("a", 1)
    right = field_gt("b", 2.0)
    assert isinstance(left & right, AndFieldFilter)
    assert isinstance(left | right, OrFieldFilter)
    assert isinstance(~left, NotFieldFilter)
    assert (left & right).left is left
    assert (left | right).right is right
    assert (~left).filter is left


def test_between_bounds_are_normalized():
    between = field_between("value", 1, 2.5)
    assert isinstance(between, BetweenFieldFilter)
    assert between.lower == 1
    assert between.lower_type == ComparisonFieldFilter.INT64
    assert between.upper == 2.5
    assert between.upper_type == ComparisonFieldFilter.DOUBLE
    assert between.is_not is False
    assert field_not_between("value", 1, 2).is_not is True


def test_literal_types_follow_python_value_types():
    assert field_eq("c", True).value_type == ComparisonFieldFilter.BOOL
    # bool is a subclass of int but must not be treated as INT64.
    assert field_eq("c", False).value_type == ComparisonFieldFilter.BOOL
    assert field_eq("c", 7).value_type == ComparisonFieldFilter.INT64
    assert field_eq("c", 7.5).value_type == ComparisonFieldFilter.DOUBLE
    assert field_eq("c", "x").value_type == ComparisonFieldFilter.STRING


def test_numpy_scalars_are_accepted():
    np = pytest.importorskip("numpy")
    int_filter = field_eq("c", np.int64(7))
    assert int_filter.value == 7
    assert int_filter.value_type == ComparisonFieldFilter.INT64
    float_filter = field_eq("c", np.float64(7.5))
    assert float_filter.value == 7.5
    assert float_filter.value_type == ComparisonFieldFilter.DOUBLE
    bool_filter = field_eq("c", np.bool_(True))
    assert bool_filter.value is True
    assert bool_filter.value_type == ComparisonFieldFilter.BOOL


def test_none_value_is_rejected_with_null_hint():
    with pytest.raises(ValueError, match="field_is_null"):
        field_eq("value", None)
    with pytest.raises(ValueError, match="BETWEEN upper bound"):
        field_between("value", 1.0, None)


def test_unsupported_value_types_are_rejected():
    with pytest.raises(TypeError):
        field_eq("value", [1, 2])
    with pytest.raises(TypeError):
        field_eq("value", object())


def test_int_outside_int64_is_rejected():
    with pytest.raises(OverflowError):
        field_eq("value", 2**63)
    with pytest.raises(OverflowError):
        field_eq("value", -(2**63) - 1)


def test_between_bounds_must_be_compatible():
    with pytest.raises(TypeError):
        field_between("value", "low", 1.0)
    with pytest.raises(TypeError):
        field_between("value", True, False)
