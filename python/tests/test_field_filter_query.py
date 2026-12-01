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

"""End-to-end tests for FIELD predicate pushdown in table queries."""

import os

import pyarrow as pa
import pytest

from tsfile import (
    ColumnSchema,
    TableSchema,
    TSDataType,
    ColumnCategory,
    TsFileTableWriter,
    TsFileReader,
    Tablet,
    field_between,
    field_eq,
    field_gt,
    field_gteq,
    field_is_not_null,
    field_is_null,
    field_lt,
    field_lteq,
    field_neq,
    field_not_between,
    tag_eq,
)
from tsfile.exceptions import (
    ColumnNotExistError,
    InvalidArgumentError,
    TypeMismatchError,
)

TSFILE_PATH = "test_field_filter_query.tsfile"

TABLE_NAME = "sensors"
COLUMNS = [
    ColumnSchema("region", TSDataType.STRING, ColumnCategory.TAG),
    ColumnSchema("device", TSDataType.STRING, ColumnCategory.TAG),
    ColumnSchema("value", TSDataType.DOUBLE, ColumnCategory.FIELD),
    ColumnSchema("count", TSDataType.INT64, ColumnCategory.FIELD),
    ColumnSchema("flag", TSDataType.BOOLEAN, ColumnCategory.FIELD),
    ColumnSchema("name", TSDataType.STRING, ColumnCategory.FIELD),
    ColumnSchema("sparse", TSDataType.DOUBLE, ColumnCategory.FIELD),
    ColumnSchema("count32", TSDataType.INT32, ColumnCategory.FIELD),
    ColumnSchema("ratio", TSDataType.FLOAT, ColumnCategory.FIELD),
]
SCHEMA = TableSchema(TABLE_NAME, COLUMNS)
COLUMN_NAMES = [
    "region",
    "device",
    "value",
    "count",
    "flag",
    "name",
    "sparse",
    "count32",
    "ratio",
]
COLUMN_TYPES = [
    TSDataType.STRING,
    TSDataType.STRING,
    TSDataType.DOUBLE,
    TSDataType.INT64,
    TSDataType.BOOLEAN,
    TSDataType.STRING,
    TSDataType.DOUBLE,
    TSDataType.INT32,
    TSDataType.FLOAT,
]

# Test data (timestamps are global and unique across devices):
# region  | device   | timestamps | value | count  | flag          | sparse      | count32 | ratio
# north   | dev_a    | 0..4       | ts    | ts*10  | ts % 2 == 0   | ts if even  | ts      | ts+0.5
# north   | dev_b    | 5..9       | ts    | ts*10  | ts % 2 == 0   | ts if even  | ts      | ts+0.5
# south   | dev_c    | 10..14     | ts    | ts*10  | ts % 2 == 0   | ts if even  | ts      | ts+0.5
# east    | dev_d    | 15..19     | ts    | ts*10  | ts % 2 == 0   | ts if even  | ts      | ts+0.5
DEVICES = [
    ("north", "dev_a", 0, 5),
    ("north", "dev_b", 5, 10),
    ("south", "dev_c", 10, 15),
    ("east", "dev_d", 15, 20),
]


@pytest.fixture(scope="module", autouse=True)
def create_tsfile():
    if os.path.exists(TSFILE_PATH):
        os.remove(TSFILE_PATH)

    with TsFileTableWriter(TSFILE_PATH, SCHEMA) as writer:
        for region, device, start, end in DEVICES:
            count = end - start
            tablet = Tablet(COLUMN_NAMES, COLUMN_TYPES, count)
            for i in range(count):
                ts = start + i
                tablet.add_timestamp(i, ts)
                tablet.add_value_by_name("region", i, region)
                tablet.add_value_by_name("device", i, device)
                tablet.add_value_by_name("value", i, float(ts))
                tablet.add_value_by_name("count", i, ts * 10)
                tablet.add_value_by_name("flag", i, ts % 2 == 0)
                tablet.add_value_by_name("name", i, f"n{ts}")
                # Leave odd timestamps NULL so IS NULL / NOT predicate
                # semantics are observable.
                if ts % 2 == 0:
                    tablet.add_value_by_name("sparse", i, float(ts))
                tablet.add_value_by_name("count32", i, ts)
                tablet.add_value_by_name("ratio", i, ts + 0.5)
            writer.write_table(tablet)

    yield

    if os.path.exists(TSFILE_PATH):
        os.remove(TSFILE_PATH)


def _scalar_rows(result):
    rows = []
    while result.next():
        rows.append(
            (
                result.get_value_by_name("region"),
                result.get_value_by_name("device"),
                result.get_value_by_name("value"),
                result.get_value_by_name("count"),
                result.get_value_by_name("flag"),
                result.get_value_by_name("name"),
                result.get_value_by_name("sparse"),
                result.get_value_by_name("count32"),
                result.get_value_by_name("ratio"),
            )
        )
    return rows


def _arrow_rows(result):
    tables = []
    while True:
        batch = result.read_arrow_batch()
        if batch is None:
            break
        tables.append(batch)
    if not tables:
        return []
    combined = pa.concat_tables(tables)
    rows = []
    for i in range(combined.num_rows):
        rows.append(tuple(combined.column(name)[i].as_py() for name in COLUMN_NAMES))
    return rows


def _query(reader, field_filter, columns=None, **kwargs):
    with reader.query_table(
        TABLE_NAME,
        columns or COLUMN_NAMES,
        field_filter=field_filter,
        **kwargs,
    ) as result:
        return _scalar_rows(result)


def _times(reader, field_filter, **kwargs):
    rows = _query(reader, field_filter, **kwargs)
    return sorted(row[2] for row in rows)


# ===========================================================================
# Scalar (row-by-row) queries
# ===========================================================================
class TestFieldFilterScalar:

    def test_eq(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_eq("value", 7.0))
            assert len(rows) == 1
            assert rows[0][2] == 7.0
            assert rows[0][3] == 70

    def test_neq(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_neq("value", 7.0))
            assert len(rows) == 19
            assert all(row[2] != 7.0 for row in rows)

    def test_ordered_comparisons(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert _times(reader, field_lt("value", 3.0)) == [0.0, 1.0, 2.0]
            assert _times(reader, field_lteq("value", 3.0)) == [
                0.0,
                1.0,
                2.0,
                3.0,
            ]
            assert _times(reader, field_gt("value", 16.0)) == [17.0, 18.0, 19.0]
            assert _times(reader, field_gteq("value", 16.0)) == [
                16.0,
                17.0,
                18.0,
                19.0,
            ]

    def test_int_literal_binds_to_int64_and_double_columns(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_eq("count", 50))
            assert len(rows) == 1
            assert rows[0][2] == 5.0
            # An int literal also bind to a DOUBLE column.
            assert _times(reader, field_eq("value", 7)) == [7.0]

    def test_bool_and_string_columns(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert len(_query(reader, field_eq("flag", True))) == 10
            rows = _query(reader, field_eq("name", "n13"))
            assert len(rows) == 1
            assert rows[0][0] == "south"

    def test_between(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert _times(reader, field_between("value", 5.0, 9.0)) == [
                5.0,
                6.0,
                7.0,
                8.0,
                9.0,
            ]

    def test_not_between(self):
        with TsFileReader(TSFILE_PATH) as reader:
            times = _times(reader, field_not_between("value", 5.0, 9.0))
            assert len(times) == 15
            assert not any(5.0 <= value <= 9.0 for value in times)

    def test_between_with_mixed_numeric_bounds(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert _times(reader, field_between("value", 5, 5.5)) == [5.0]

    def test_is_null_and_is_not_null(self):
        with TsFileReader(TSFILE_PATH) as reader:
            not_null = _query(reader, field_is_not_null("sparse"))
            assert len(not_null) == 10
            assert all(row[6] is not None for row in not_null)
            is_null = _query(reader, field_is_null("sparse"))
            assert len(is_null) == 10
            assert all(row[6] is None for row in is_null)

    def test_comparison_never_matches_null(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_gt("sparse", -1.0))
            assert len(rows) == 10
            assert all(row[6] is not None for row in rows)

    def test_negated_comparison_excludes_null(self):
        # NOT(=) becomes != and NULL cells satisfy neither form.
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, ~field_eq("sparse", 10.0))
            assert len(rows) == 9
            assert all(row[6] is not None for row in rows)

    def test_no_match(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert _query(reader, field_eq("value", 1000.0)) == []
            assert _query(reader, field_between("value", 100.0, 200.0)) == []

    def test_logical_composition(self):
        with TsFileReader(TSFILE_PATH) as reader:
            both = field_gteq("value", 2.0) & field_lteq("value", 3.0)
            assert _times(reader, both) == [2.0, 3.0]
            either = field_eq("value", 0.0) | field_eq("value", 19.0)
            assert _times(reader, either) == [0.0, 19.0]
            negated = ~(field_lt("value", 18.0))
            assert _times(reader, negated) == [18.0, 19.0]

    def test_not_of_compound_filters(self):
        with TsFileReader(TSFILE_PATH) as reader:
            # NOT(A AND B) drops the two matching rows.
            not_and = ~(field_gteq("value", 2.0) & field_lteq("value", 3.0))
            rows = _query(reader, not_and)
            assert len(rows) == 18
            assert {2.0, 3.0}.isdisjoint(row[2] for row in rows)
            # NOT(A OR B) drops both matching rows.
            not_or = ~(field_eq("value", 0.0) | field_eq("value", 19.0))
            rows = _query(reader, not_or)
            assert len(rows) == 18
            assert {0.0, 19.0}.isdisjoint(row[2] for row in rows)

    def test_int32_column_literal(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_eq("count32", 7))
            assert len(rows) == 1
            assert rows[0][7] == 7
            assert _times(reader, field_lt("count32", 2)) == [0.0, 1.0]

    def test_float_column_literal(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_eq("ratio", 7.5))
            assert len(rows) == 1
            assert rows[0][8] == pytest.approx(7.5)
            assert _times(reader, field_lt("ratio", 2.0)) == [0.0, 1.0]

    def test_negative_batch_size_uses_row_mode(self):
        # The Python API promises batch_size <= 0 = row-by-row mode; a FIELD
        # filter must not turn a negative batch size into an error.
        field_filter = field_gteq("value", 15.0)
        with TsFileReader(TSFILE_PATH) as reader:
            default_rows = _query(reader, field_filter)
            negative_rows = _query(reader, field_filter, batch_size=-1)
        assert len(default_rows) == len(negative_rows) == 5
        assert [row[2] for row in default_rows] == [row[2] for row in negative_rows]

    def test_time_range_combines_with_field_filter(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(
                reader,
                field_gteq("value", 0.0),
                start_time=3,
                end_time=6,
            )
            assert sorted(row[2] for row in rows) == [3.0, 4.0, 5.0, 6.0]

    def test_tag_and_field_filters_combine(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(
                reader,
                field_gt("value", 7.0),
                tag_filter=tag_eq("region", "north"),
            )
            assert sorted(row[2] for row in rows) == [8.0, 9.0]

    def test_filter_column_need_not_be_projected(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                ["region", "value"],
                field_filter=field_eq("count", 50),
            ) as result:
                rows = []
                while result.next():
                    rows.append(
                        (
                            result.get_value_by_name("region"),
                            result.get_value_by_name("value"),
                        )
                    )
            assert rows == [("north", 5.0)]

    def test_filter_object_is_reusable(self):
        field_filter = field_gteq("value", 18.0)
        with TsFileReader(TSFILE_PATH) as reader:
            assert _times(reader, field_filter) == [18.0, 19.0]
            assert _times(reader, field_filter) == [18.0, 19.0]


# ===========================================================================
# Arrow batch (TsBlock) queries
# ===========================================================================
class TestFieldFilterArrow:

    def test_between(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                COLUMN_NAMES,
                field_filter=field_between("value", 5.0, 9.0),
                batch_size=2,
            ) as result:
                rows = _arrow_rows(result)
                assert sorted(row[2] for row in rows) == [
                    5.0,
                    6.0,
                    7.0,
                    8.0,
                    9.0,
                ]

    def test_eq_with_small_batches(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                COLUMN_NAMES,
                field_filter=field_eq("name", "n13"),
                batch_size=1,
            ) as result:
                rows = _arrow_rows(result)
                assert len(rows) == 1
                assert rows[0][0] == "south"

    def test_no_match(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                COLUMN_NAMES,
                field_filter=field_eq("value", 1000.0),
                batch_size=4,
            ) as result:
                assert _arrow_rows(result) == []

    def test_scalar_and_arrow_agree(self):
        field_filter = field_is_not_null("sparse") & field_lteq("value", 12.0)
        with TsFileReader(TSFILE_PATH) as reader:
            scalar = _query(reader, field_filter)
            with reader.query_table(
                TABLE_NAME,
                COLUMN_NAMES,
                field_filter=field_filter,
                batch_size=3,
            ) as result:
                arrow = _arrow_rows(result)
        assert len(scalar) == len(arrow) == 7
        assert sorted(row[2] for row in scalar) == sorted(row[2] for row in arrow)

    def test_or_composition(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                COLUMN_NAMES,
                field_filter=field_eq("value", 0.0) | field_eq("value", 19.0),
                batch_size=2,
            ) as result:
                rows = _arrow_rows(result)
        assert sorted(row[2] for row in rows) == [0.0, 19.0]


# ===========================================================================
# By-row queries
# ===========================================================================
class TestFieldFilterByRow:

    def test_offset_limit_count_accepted_rows(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table_by_row(
                TABLE_NAME,
                COLUMN_NAMES,
                offset=2,
                limit=2,
                tag_filter=tag_eq("device", "dev_a"),
                field_filter=field_gt("value", 0.0),
            ) as result:
                rows = _scalar_rows(result)
        # dev_a matches timestamps 1..4; OFFSET 2 / LIMIT 2 keeps 3 and 4.
        assert [row[2] for row in rows] == [3.0, 4.0]

    def test_with_tag_filter(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table_by_row(
                TABLE_NAME,
                COLUMN_NAMES,
                tag_filter=tag_eq("device", "dev_c"),
                field_filter=field_lt("value", 12.0),
            ) as result:
                rows = _scalar_rows(result)
        assert sorted(row[2] for row in rows) == [10.0, 11.0]


# ===========================================================================
# Validation errors
# ===========================================================================
class TestFieldFilterErrors:

    def test_unknown_column(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(ColumnNotExistError):
                reader.query_table(
                    TABLE_NAME, COLUMN_NAMES, field_filter=field_eq("missing", 1)
                )

    def test_tag_column_is_rejected(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(InvalidArgumentError):
                reader.query_table(
                    TABLE_NAME,
                    COLUMN_NAMES,
                    field_filter=field_eq("region", "north"),
                )

    def test_string_literal_on_numeric_column(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(TypeMismatchError):
                reader.query_table(
                    TABLE_NAME, COLUMN_NAMES, field_filter=field_eq("value", "x")
                )

    def test_numeric_literal_on_string_column(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(TypeMismatchError):
                reader.query_table(
                    TABLE_NAME, COLUMN_NAMES, field_filter=field_eq("name", 1)
                )

    def test_bool_literal_on_numeric_column(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(TypeMismatchError):
                reader.query_table(
                    TABLE_NAME, COLUMN_NAMES, field_filter=field_eq("value", True)
                )

    def test_unknown_filter_object(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(TypeError):
                reader.query_table(TABLE_NAME, COLUMN_NAMES, field_filter=object())

    def test_lossy_literals_on_integral_column_are_rejected(self):
        # Java-style narrowing would silently turn these into other constants
        # (1.5 -> 1, NaN -> 0, 2**32 -> 0), so they must be rejected instead.
        with TsFileReader(TSFILE_PATH) as reader:
            for bad_filter in (
                field_eq("count32", 1.5),
                field_lt("count32", 2.5),
                field_between("count32", 1.5, 2.5),
                field_eq("count32", float("nan")),
                field_eq("count32", float("inf")),
                field_eq("count32", 2**32),
            ):
                with pytest.raises(TypeMismatchError):
                    reader.query_table(
                        TABLE_NAME, COLUMN_NAMES, field_filter=bad_filter
                    )

    def test_integral_double_is_accepted_on_integral_column(self):
        with TsFileReader(TSFILE_PATH) as reader:
            assert _times(reader, field_eq("count32", 2.0)) == [2.0]
            assert _times(reader, field_between("count32", 2.0, 3.0)) == [2.0, 3.0]

    def test_deep_filter_tree_is_rejected(self):
        # A loop-built chain must not overflow the C stack in the builder or in
        # the native clone()/bind() recursion. 512 leaves is the exact limit.
        # The threshold is selective so a dropped or mis-negated filter shows
        # up in the row counts.
        def chain(leaves):
            f = field_gteq("value", 10.0)
            for _ in range(leaves - 1):
                f = f & field_gteq("value", 10.0)
            return f

        with TsFileReader(TSFILE_PATH) as reader:
            assert len(_query(reader, chain(512))) == 10
            # NOT preserves the native height, so a maximum-depth tree is
            # still negatable (and an even number of NOTs cancels out).
            assert _times(reader, ~chain(512)) == [float(i) for i in range(10)]
            assert len(_query(reader, ~~chain(512))) == 10
            with pytest.raises(ValueError, match="maximum depth"):
                _query(reader, chain(513))
            # BETWEEN expands to a native AND, one level deeper than the
            # builder's count: depth 510 is still valid (native height 512),
            # and one more AND exceeds the limit.
            between = field_between("value", 0.0, 100.0)
            for _ in range(510):
                between = between & field_gteq("value", 0.0)
            assert len(_query(reader, between)) == 20
            with pytest.raises(ValueError, match="maximum depth"):
                _query(reader, between & field_gteq("value", 0.0))

    def test_int64_literal_boundaries(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with pytest.raises(TypeMismatchError):
                reader.query_table(
                    TABLE_NAME, COLUMN_NAMES, field_filter=field_eq("count", 2.5)
                )
            with pytest.raises(TypeMismatchError):
                reader.query_table(
                    TABLE_NAME,
                    COLUMN_NAMES,
                    field_filter=field_eq("count", float(2**63)),
                )
            assert _times(reader, field_eq("count", float(-(2**63)))) == []
            assert _times(reader, field_eq("count", 50.0)) == [5.0]

    def test_validation_independent_of_field_filter(self):
        with TsFileReader(TSFILE_PATH) as reader:
            for field_filter in (None, field_gt("value", 0.0)):
                with pytest.raises(InvalidArgumentError):
                    reader.query_table_by_row(
                        TABLE_NAME, COLUMN_NAMES, offset=-1, field_filter=field_filter
                    )

    @pytest.mark.parametrize("by_row", [False, True])
    @pytest.mark.parametrize("batch_size", [-1, 0, 3])
    def test_time_only_projection(self, by_row, batch_size):
        with TsFileReader(TSFILE_PATH) as reader:
            query = reader.query_table_by_row if by_row else reader.query_table
            for predicate, expected in [
                (None, range(20)),
                (field_gt("value", 16), range(17, 20)),
            ]:
                with query(
                    TABLE_NAME, iter(()), field_filter=predicate, batch_size=batch_size
                ) as result:
                    times = []
                    if batch_size > 0:
                        while (batch := result.read_arrow_batch()) is not None:
                            assert batch.num_columns == 1
                            times.extend(batch.column(0).to_pylist())
                    else:
                        while result.next():
                            times.append(result.get_value_by_index(1))
                    assert sorted(times) == list(expected)

    def test_active_results_keep_their_batch_mode(self):
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(TABLE_NAME, ["value"], batch_size=-1) as rows:
                with reader.query_table_by_row(
                    TABLE_NAME,
                    ["value"],
                    batch_size=2,
                    field_filter=field_gt("value", 16),
                ) as batches:
                    assert rows.next()
                    assert sum(1 for _ in iter(rows.next, False)) == 19
                    values = []
                    while (batch := batches.read_arrow_batch()) is not None:
                        values.extend(batch.column("value").to_pylist())
                    assert sorted(values) == [17, 18, 19]


class TestFieldFilterCoverage:
    """Paths the original tests did not reach (cache bypass, NULL negation)."""

    def test_cache_bypass_with_tag_and_field_filter(self):
        # Warm the prepared-series cache with the same tag filter, then verify
        # that adding a field filter still forces the regular path.
        with TsFileReader(TSFILE_PATH) as reader:
            with reader.query_table(
                TABLE_NAME,
                ["value"],
                tag_filter=tag_eq("device", "dev_c"),
                batch_size=2,
            ) as result:
                values = []
                while True:
                    batch = result.read_arrow_batch()
                    if batch is None:
                        break
                    values.extend(batch.column("value").to_pylist())
            assert sorted(values) == [10.0, 11.0, 12.0, 13.0, 14.0]
            assert reader.prepared_query_cache_size() > 0
            # Prove the prepared form really exists for this fixture: a
            # negative cache entry would also bump the size counter.
            prepared = reader.prepare_table_series(
                TABLE_NAME, "value", tag_eq("device", "dev_c")
            )
            prepared.close()
            with reader.query_table(
                TABLE_NAME,
                ["value"],
                tag_filter=tag_eq("device", "dev_c"),
                field_filter=field_eq("value", 13.0),
                batch_size=2,
            ) as result:
                values = []
                while True:
                    batch = result.read_arrow_batch()
                    if batch is None:
                        break
                    values.extend(batch.column("value").to_pylist())
        assert values == [13.0]

    def test_negation_never_matches_null(self):
        with TsFileReader(TSFILE_PATH) as reader:
            rows = _query(reader, field_not_between("sparse", 5.0, 9.0))
            assert len(rows) == 8
            assert all(row[6] is not None for row in rows)
            rows = _query(reader, ~field_lt("sparse", 8.0))
            assert len(rows) == 6
            assert all(row[6] is not None for row in rows)
            rows = _query(reader, ~field_is_null("sparse"))
            assert len(rows) == 10
            assert all(row[6] is not None for row in rows)

    def test_column_names_accept_sequences(self):
        np = pytest.importorskip("numpy")
        with TsFileReader(TSFILE_PATH) as reader:
            for make_columns in (
                lambda: np.array(["value"]),
                lambda: (c for c in ["value"]),
            ):
                for query in (reader.query_table, reader.query_table_by_row):
                    with query(TABLE_NAME, make_columns()) as result:
                        rows = 0
                        while result.next():
                            rows += 1
                    assert rows == 20
