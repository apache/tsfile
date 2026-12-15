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

"""Table expressions through both Python reader entry points."""

import sys
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pytest

from tsfile import (
    ColumnCategory,
    ColumnSchema,
    Expression,
    TableSchema,
    Tablet,
    TagFilter,
    TSDataType,
    TsFileReader,
    TsFileTableWriter,
    col,
    tag_eq,
)
from tsfile.exceptions import (
    ColumnNotExistError,
    InvalidArgumentError,
    NotSupportedError,
    TypeMismatchError,
)


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("expressions") / "readings.tsfile")
    columns = [
        ColumnSchema("site", TSDataType.STRING, ColumnCategory.TAG),
        ColumnSchema("n", TSDataType.INT32, ColumnCategory.FIELD),
        ColumnSchema("temp", TSDataType.DOUBLE, ColumnCategory.FIELD),
        ColumnSchema("ratio", TSDataType.FLOAT, ColumnCategory.FIELD),
        ColumnSchema("active", TSDataType.BOOLEAN, ColumnCategory.FIELD),
        ColumnSchema("name", TSDataType.STRING, ColumnCategory.FIELD),
    ]
    with TsFileTableWriter(path, TableSchema("readings", columns)) as writer:
        for site, start in [("east", 0), ("west", 5)]:
            tablet = Tablet(
                [c.column_name for c in columns], [c.data_type for c in columns], 5
            )
            for i, value in enumerate([None, float("nan"), 2.0, 3.0, 4.0]):
                tablet.add_timestamp(i, start + i)
                tablet.add_value_by_name("site", i, site)
                tablet.add_value_by_name("n", i, start + i)
                if value is not None:
                    tablet.add_value_by_name("temp", i, value)
                tablet.add_value_by_name("ratio", i, i / 10)
                tablet.add_value_by_name("active", i, i % 2 == 0)
                tablet.add_value_by_name("name", i, f"读数{i}")
            writer.write_table(tablet)
    return path


def times(result, batch_size):
    with result:
        values = []
        if batch_size > 0:
            while (batch := result.read_arrow_batch()) is not None:
                values.extend(batch.column(0).to_pylist())
        else:
            while result.next():
                values.append(result.get_value_by_index(1))
        return values


def test_unicode_expression_column_names(tmp_path):
    # The Kelvin sign lowercases to ASCII k, independent of the native locale.
    path = str(tmp_path / "names.tsfile")
    columns = [
        ColumnSchema("Key", TSDataType.STRING, ColumnCategory.TAG),
        ColumnSchema("KW", TSDataType.INT32, ColumnCategory.FIELD),
    ]
    with TsFileTableWriter(path, TableSchema("t", columns)) as writer:
        tablet = Tablet(["Key", "KW"], [TSDataType.STRING, TSDataType.INT32], 1)
        tablet.add_timestamp(0, 17)
        tablet.add_value_by_name("Key", 0, "A")
        tablet.add_value_by_name("KW", 0, 5)
        writer.write_table(tablet)
    with TsFileReader(path) as reader:
        for query in (reader.query_table, reader.query_table_by_row):
            result = query(
                "t",
                ["KW"],
                tag_filter=col("Key") == "A",
                field_filter=col("KW").between(4, 6),
            )
            assert times(result, 0) == [17]
        assert times(
            reader.query_table(
                "t", ["KW"], tag_filter=tag_eq("Key", "A"), batch_size=2
            ),
            2,
        ) == [17]


@pytest.mark.parametrize("batch_size", [-1, 0, 2])
@pytest.mark.parametrize("by_row", [False, True])
@pytest.mark.parametrize(
    "expr,expected",
    [
        (col("N") == np.int64(7), [7]),
        (col("n") == 7.0, [7]),
        (col("ratio") == 0.1, [6]),
        (col("n") != 7, [5, 6, 8, 9]),
        (col("n") < 7, [5, 6]),
        (col("n") <= 7, [5, 6, 7]),
        (col("n") > 7, [8, 9]),
        (col("n") >= 7, [7, 8, 9]),
        (col("temp").between(2, np.float32(3)), [7, 8]),
        (col("temp").not_between(2, 3), [9]),
        (~col("temp").between(2, 3), [6, 9]),
        (col("temp").is_null(), [5]),
        (col("temp").is_not_null(), [6, 7, 8, 9]),
        (~(col("temp") == 2), [6, 8, 9]),
        ((col("active") == True) & ((col("name") == "读数2") | (col("n") > 7)), [7, 9]),
        (col("name").regexp("读数[13]"), [6, 8]),
        (col("name").not_regexp("读数[13]"), [5, 7, 9]),
        (~col("name").regexp("读数[13]"), [5, 7, 9]),
    ],
)
def test_table_expressions(table, expr, expected, batch_size, by_row):
    with TsFileReader(table) as reader:
        query = reader.query_table_by_row if by_row else reader.query_table
        result = query(
            "readings",
            ["name"],
            tag_filter=col("site") == "west",
            field_filter=expr,
            batch_size=batch_size,
        )
        assert times(result, batch_size) == expected


def test_reuse_tag_cache_and_window(table):
    tag = tag_eq("site", "west")
    assert isinstance(tag, TagFilter)
    expr = col("n").between(6, 9)
    with TsFileReader(table) as reader:
        # Warm the TAG-only prepared cache using the old positional arguments.
        assert times(reader.query_table("readings", ["n"], 0, 10, tag, 2), 2) == list(
            range(5, 10)
        )
        batched = reader.query_table(
            "readings", ("n",), 0, 8, tag, 2, field_filter=expr
        )
        rows = reader.query_table_by_row(
            "readings",
            ["n"],
            1,
            2,
            tag_filter=tag & col("site").regexp("^w"),
            field_filter=expr,
        )
        assert times(rows, 0) == [7, 8]
        assert times(batched, 2) == [6, 7, 8]
        assert times(reader.query_table("readings", [], field_filter=expr), 0) == [
            6,
            7,
            8,
            9,
        ]


@pytest.mark.parametrize(
    "expr,expected", [(None, [5, 6, 7, 8, 9]), (col("n") > 7, [8, 9])]
)
def test_projection_iterators_and_validation(table, expr, expected):
    with TsFileReader(table) as reader:
        for query in (reader.query_table, reader.query_table_by_row):
            for columns in (iter(()), iter(["n"]), np.array(["n"])):
                result = query(
                    "readings",
                    columns,
                    tag_filter=tag_eq("site", "west"),
                    field_filter=expr,
                    batch_size=2,
                )
                assert times(result, 2) == expected
        with pytest.raises(InvalidArgumentError):
            reader.query_table_by_row("readings", ["n"], offset=-1, field_filter=expr)


def test_bind_errors_and_recovery(table):
    with TsFileReader(table) as reader:
        for expr, error in [
            (col("missing") > 0, ColumnNotExistError),
            (col("site") == "west", InvalidArgumentError),
            (col("name") > 0, NotSupportedError),
            (col("n").regexp(".*"), NotSupportedError),
            (col("n").not_regexp(".*"), NotSupportedError),
            ((col("n") > 0) & object(), TypeError),
        ]:
            with pytest.raises(error):
                reader.query_table(
                    "readings",
                    ["n"],
                    tag_filter=tag_eq("site", "east"),
                    field_filter=expr,
                )
            assert not reader.get_active_query_result()
        for query in (reader.query_table, reader.query_table_by_row):
            for bad in (col("site").regexp("["), col("site").not_regexp("[")):
                with pytest.raises(InvalidArgumentError):
                    query("readings", ["n"], tag_filter=tag_eq("site", "east") | bad)
                assert not reader.get_active_query_result()
            for bad in (col("name").regexp("["), col("name").not_regexp("[")):
                with pytest.raises(InvalidArgumentError):
                    query("readings", ["n"], field_filter=bad)
                assert not reader.get_active_query_result()
        deep = col("n") > 0
        for _ in range(512):
            deep = ~deep
        with pytest.raises(ValueError, match="depth"):
            reader.query_table("readings", ["n"], field_filter=deep)
        with pytest.raises(ValueError, match="depth"):
            reader.query_table("readings", ["n"], tag_filter=deep, batch_size=2)
        assert times(
            reader.query_table("readings", ["n"], field_filter=col("n") == 1.0), 0
        ) == [1]


@pytest.mark.parametrize("batch_size", [0, 2])
@pytest.mark.parametrize(
    "expr",
    [
        col("n") == 1.5,
        col("n") > 2**31,
        col("n") == 2**32 + 1,
        col("n") == float("nan"),
        col("n") != float("inf"),
        col("n").between(0.5, 2),
        col("n").not_between(0, 2.5),
        (col("n") >= 0) | (col("n") < -0.5),
        col("temp") == 2**53 + 1,
        col("ratio") == 2**24 + 1,
        col("ratio") == 1e100,
    ],
)
def test_lossy_literals_fail_at_binding(table, expr, batch_size):
    with TsFileReader(table) as reader:
        for query in (reader.query_table, reader.query_table_by_row):
            with pytest.raises(TypeMismatchError):
                query("readings", ["name"], field_filter=expr, batch_size=batch_size)
            assert not reader.get_active_query_result()


@pytest.mark.parametrize(
    "value",
    [
        Fraction(1),
        Fraction(1, 2),
        Fraction(1) + Fraction(1, 10**18),
        Decimal("1"),
        np.datetime64(1, "ns"),
        np.timedelta64(1, "ns"),
        np.complex128(1),
        np.array(1),
    ],
)
def test_unsupported_literal_types(value):
    with pytest.raises(TypeError):
        col("n") == value
    with pytest.raises(TypeError):
        col("n").between(0, value)


@pytest.mark.parametrize(
    "value,expected",
    [
        (np.int64(-(2**63)), -(2**63)),
        (np.uint64(2**63 - 1), 2**63 - 1),
        (np.float16(0.5), 0.5),
        (np.float32(1.25), 1.25),
        (np.float64(1.5), 1.5),
        (np.longdouble(1.5), 1.5),
        (np.bool_(True), True),
        (np.str_("north"), "north"),
    ],
)
def test_numpy_scalar_literals(value, expected):
    literal = (col("x") == value).value
    assert type(literal) is type(expected)
    assert literal == expected


def test_numpy_numeric_literal_limits():
    with pytest.raises(OverflowError):
        col("n") == np.uint64(2**63)
    value = np.nextafter(np.longdouble(1), np.longdouble(2))
    if np.finfo(np.longdouble).nmant > np.finfo(np.float64).nmant:
        with pytest.raises(ValueError, match="precision"):
            col("temp") == value
    else:
        assert (col("temp") == value).value == float(value)


def test_depth_limit_includes_leaf(table):
    expr = col("n") == 1
    for _ in range(511):
        expr = ~expr
    with TsFileReader(table) as reader:
        assert times(reader.query_table("readings", ["n"], field_filter=expr), 0) == [
            0,
            *range(2, 10),
        ]
        with pytest.raises(ValueError, match="depth"):
            reader.query_table("readings", ["n"], field_filter=~expr)


def test_bare_column_has_no_truth_value():
    with pytest.raises(TypeError, match="explicitly"):
        col("active") and (col("n") > 4)
    with pytest.raises(TypeError, match="explicitly"):
        col("active") or (col("n") > 4)
    with pytest.raises(TypeError, match="explicitly"):
        not col("active")


def test_expression_construction():
    assert isinstance(tag_eq("site", "east"), Expression)
    assert isinstance(col("n") < 3, Expression)
    with pytest.raises(TypeError, match="combine"):
        bool(col("n") > 0)
    with pytest.raises(ValueError, match="is_null"):
        col("n") == None
    with pytest.raises(OverflowError):
        col("n") == 2**63
    with pytest.raises(TypeError):
        col("n") == col("other")


# REGEXP and NOT_REGEXP on string-valued FIELD columns (STRING, TEXT, BLOB)
# across time-range and row-window queries, excluding NULL rows and supporting
# unprojected filter columns.
@pytest.mark.parametrize("batch_size", [0, 2])
@pytest.mark.parametrize("by_row", [False, True])
def test_field_regexp_with_nulls_and_unprojected_filter(tmp_path, batch_size, by_row):
    path = str(tmp_path / "field_regexp.tsfile")
    columns = [
        ColumnSchema("site", TSDataType.STRING, ColumnCategory.TAG),
        ColumnSchema("v", TSDataType.INT32, ColumnCategory.FIELD),
        ColumnSchema("status", TSDataType.STRING, ColumnCategory.FIELD),
        ColumnSchema("note", TSDataType.TEXT, ColumnCategory.FIELD),
        ColumnSchema("raw", TSDataType.BLOB, ColumnCategory.FIELD),
    ]
    with TsFileTableWriter(path, TableSchema("readings", columns)) as writer:
        tablet = Tablet(
            [c.column_name for c in columns], [c.data_type for c in columns], 3
        )
        for i, status in enumerate(["sensor-42", "offline", None]):
            tablet.add_timestamp(i, i)
            tablet.add_value_by_name("site", i, "west")
            tablet.add_value_by_name("v", i, i * 10)
            if status is not None:
                tablet.add_value_by_name("status", i, status)
                tablet.add_value_by_name("note", i, status)
                tablet.add_value_by_name("raw", i, status.encode("utf-8"))
        writer.write_table(tablet)

    with TsFileReader(path) as reader:
        query = reader.query_table_by_row if by_row else reader.query_table
        for projected in (["status"], ["v"]):
            for field_name in ("status", "note", "raw"):
                assert times(
                    query(
                        "readings",
                        projected,
                        field_filter=col(field_name).regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                ) == [0]
                assert times(
                    query(
                        "readings",
                        projected,
                        field_filter=col(field_name).not_regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                ) == [1]
                assert times(
                    query(
                        "readings",
                        projected,
                        field_filter=~col(field_name).regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                ) == [1]
                assert times(
                    query(
                        "readings",
                        projected,
                        field_filter=~col(field_name).not_regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                ) == [0]
        if by_row:
            assert times(
                reader.query_table_by_row(
                    "readings",
                    ["v"],
                    offset=1,
                    limit=1,
                    field_filter=col("status").not_regexp("missing"),
                    batch_size=batch_size,
                ),
                batch_size,
            ) == [1]
            assert (
                times(
                    reader.query_table_by_row(
                        "readings",
                        ["v"],
                        offset=1,
                        limit=1,
                        field_filter=col("status").regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                )
                == []
            )
        else:
            assert times(
                reader.query_table(
                    "readings",
                    ["v"],
                    start_time=1,
                    end_time=2,
                    field_filter=col("status").not_regexp("missing"),
                    batch_size=batch_size,
                ),
                batch_size,
            ) == [1]
            assert (
                times(
                    reader.query_table(
                        "readings",
                        ["v"],
                        start_time=1,
                        end_time=2,
                        field_filter=col("status").regexp("sor-4"),
                        batch_size=batch_size,
                    ),
                    batch_size,
                )
                == []
            )


@pytest.mark.skipif(
    sys.platform != "darwin",
    reason="libc++ std::regex enforces a runtime backtracking complexity limit",
)
@pytest.mark.parametrize("batch_size", [0, 2])
@pytest.mark.parametrize("by_row", [False, True])
def test_field_regexp_runtime_error_propagates(tmp_path, batch_size, by_row):
    path = str(tmp_path / "field_regexp_error.tsfile")
    columns = [
        ColumnSchema("site", TSDataType.STRING, ColumnCategory.TAG),
        ColumnSchema("v", TSDataType.INT32, ColumnCategory.FIELD),
        ColumnSchema("status", TSDataType.STRING, ColumnCategory.FIELD),
    ]
    trigger_value = "a" * 16 + "c"
    with TsFileTableWriter(path, TableSchema("readings", columns)) as writer:
        tablet = Tablet(
            [c.column_name for c in columns], [c.data_type for c in columns], 1
        )
        tablet.add_timestamp(0, 0)
        tablet.add_value_by_name("site", 0, "west")
        tablet.add_value_by_name("v", 0, 10)
        tablet.add_value_by_name("status", 0, trigger_value)
        writer.write_table(tablet)

    predicates = [
        col("status").regexp("^(a+)+b$"),
        col("status").not_regexp("^(a+)+b$"),
        ~col("status").regexp("^(a+)+b$"),
        ~col("status").not_regexp("^(a+)+b$"),
    ]
    with TsFileReader(path) as reader:
        query = reader.query_table_by_row if by_row else reader.query_table
        for predicate in predicates:
            with query(
                "readings", ["v"], field_filter=predicate, batch_size=batch_size
            ) as result:
                if batch_size > 0:
                    with pytest.raises(InvalidArgumentError):
                        result.read_arrow_batch()
                    with pytest.raises(InvalidArgumentError):
                        result.read_arrow_batch()
                else:
                    with pytest.raises(InvalidArgumentError):
                        result.next()
                    with pytest.raises(InvalidArgumentError):
                        result.next()
            assert not reader.get_active_query_result()
        assert times(
            query(
                "readings",
                ["v"],
                field_filter=col("status").regexp("^a+"),
                batch_size=batch_size,
            ),
            batch_size,
        ) == [0]
