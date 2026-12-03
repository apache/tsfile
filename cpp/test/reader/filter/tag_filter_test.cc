/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "reader/filter/tag_filter.h"

#include <gtest/gtest.h>

#include "common/schema.h"
#include "reader/filter/aligned_field_filter.h"

using namespace storage;

class TagFilterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        std::vector<common::ColumnSchema> column_schemas;
        column_schemas.emplace_back("name", common::TSDataType::STRING,
                                    common::ColumnCategory::TAG);
        column_schemas.emplace_back("age", common::TSDataType::STRING,
                                    common::ColumnCategory::TAG);
        column_schemas.emplace_back("department", common::TSDataType::STRING,
                                    common::ColumnCategory::TAG);
        column_schemas.emplace_back("status", common::TSDataType::STRING,
                                    common::ColumnCategory::TAG);
        column_schemas.emplace_back("score", common::TSDataType::STRING,
                                    common::ColumnCategory::TAG);

        schema_ = new TableSchema("test_table", column_schemas);
    }

    void TearDown() override { delete schema_; }

    using E = Expression;
    using Op = E::CompareOp;
    using Literal = E::Literal;

    std::unique_ptr<TagFilter> bind(const E::Ptr& expr) {
        std::unique_ptr<TagFilter> filter;
        EXPECT_EQ(common::E_OK, TagFilter::bind(*expr, *schema_, filter));
        return filter;
    }

    // Helper method to create segments starting from index 1
    static std::vector<std::string*> createSegments(
        const std::string& name, const std::string& age,
        const std::string& department, const std::string& status = "",
        const std::string& score = "") {
        std::vector<std::string*> segments;
        segments.emplace_back(nullptr);  // index 0 - placeholder or device name
        segments.push_back(new std::string(name));
        segments.push_back(new std::string(age));
        segments.push_back(new std::string(department));
        segments.push_back(new std::string(status));
        segments.push_back(new std::string(score));
        return segments;
    }

    // Helper method to cleanup segments
    static void cleanupSegments(std::vector<std::string*>& segments) {
        for (size_t i = 1; i < segments.size(); i++) {
            delete segments[i];
        }
    }

    TableSchema* schema_ = nullptr;
};

// Equality filter
TEST_F(TagFilterTest, TagEqFilter) {
    auto filter = bind(E::compare("name", Op::EQ, Literal::string("john")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("alice", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Inequality filter
TEST_F(TagFilterTest, TagNeqFilter) {
    auto filter = bind(E::compare("name", Op::NE, Literal::string("john")));
    ASSERT_NE(filter, nullptr);

    auto segments =
        createSegments("alice", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Less than filter
TEST_F(TagFilterTest, TagLtFilter) {
    auto filter = bind(E::compare("age", Op::LT, Literal::string("30")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "35", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Less than or equal filter
TEST_F(TagFilterTest, TagLteqFilter) {
    auto filter = bind(E::compare("age", Op::LE, Literal::string("30")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "35", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Greater than filter
TEST_F(TagFilterTest, TagGtFilter) {
    auto filter = bind(E::compare("age", Op::GT, Literal::string("30")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "35", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Greater than or equal filter
TEST_F(TagFilterTest, TagGteqFilter) {
    auto filter = bind(E::compare("age", Op::GE, Literal::string("30")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "35", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Between filter
TEST_F(TagFilterTest, TagBetweenFilter) {
    auto filter =
        bind(E::between("age", Literal::string("25"), Literal::string("35")));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "35", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "20", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "40", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Not between filter
TEST_F(TagFilterTest, TagNotBetweenFilter) {
    auto filter = bind(
        E::between("age", Literal::string("25"), Literal::string("35"), true));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "20", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "40", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// AND filter
TEST_F(TagFilterTest, TagAndFilter) {
    auto left_filter = E::compare("age", Op::GE, Literal::string("25"));
    auto right_filter =
        E::compare("department", Op::EQ, Literal::string("engineering"));
    auto and_filter =
        bind(E::and_filter(std::move(left_filter), std::move(right_filter)));
    ASSERT_NE(and_filter, nullptr);

    auto segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_TRUE(and_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "20", "engineering", "active", "95");
    EXPECT_FALSE(and_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "sales", "active", "95");
    EXPECT_FALSE(and_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// OR filter
TEST_F(TagFilterTest, TagOrFilter) {
    auto left_filter = E::compare("age", Op::LT, Literal::string("25"));
    auto right_filter =
        E::compare("department", Op::EQ, Literal::string("engineering"));
    auto or_filter =
        bind(E::or_filter(std::move(left_filter), std::move(right_filter)));
    ASSERT_NE(or_filter, nullptr);

    auto segments = createSegments("john", "20", "engineering", "active", "95");
    EXPECT_TRUE(or_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "20", "sales", "active", "95");
    EXPECT_TRUE(or_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_TRUE(or_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "sales", "active", "95");
    EXPECT_FALSE(or_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// NOT filter
TEST_F(TagFilterTest, TagNotFilter) {
    auto base_filter = E::compare("status", Op::EQ, Literal::string("active"));
    auto not_filter = bind(E::not_filter(std::move(base_filter)));
    ASSERT_NE(not_filter, nullptr);

    auto segments =
        createSegments("john", "30", "engineering", "inactive", "95");
    EXPECT_TRUE(not_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("john", "30", "engineering", "active", "95");
    EXPECT_FALSE(not_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Complex nested filters
TEST_F(TagFilterTest, ComplexNestedFilters) {
    auto age_filter = E::compare("age", Op::GE, Literal::string("25"));
    auto dept_filter =
        E::compare("department", Op::EQ, Literal::string("engineering"));
    auto score_filter = E::compare("score", Op::GT, Literal::string("90"));

    auto and_filter =
        E::and_filter(std::move(age_filter), std::move(dept_filter));
    auto complex_filter =
        bind(E::or_filter(std::move(and_filter), std::move(score_filter)));
    ASSERT_NE(complex_filter, nullptr);

    auto segments = createSegments("john", "30", "engineering", "active", "85");
    EXPECT_TRUE(complex_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("alice", "20", "sales", "active", "95");
    EXPECT_TRUE(complex_filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("bob", "20", "sales", "active", "85");
    EXPECT_FALSE(complex_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Invalid column name
TEST_F(TagFilterTest, InvalidColumnName) {
    auto expr = E::compare("invalid_column", Op::EQ, Literal::string("value"));
    std::unique_ptr<TagFilter> filter;
    EXPECT_EQ(common::E_COLUMN_NOT_EXIST,
              TagFilter::bind(*expr, *schema_, filter));
    EXPECT_EQ(filter, nullptr);
}

// Boundary conditions
TEST_F(TagFilterTest, BoundaryConditions) {
    auto filter = bind(E::compare("name", Op::EQ, Literal::string("test")));
    ASSERT_NE(filter, nullptr);

    std::vector<std::string*> empty_segments;
    EXPECT_FALSE(filter->satisfyRow(0, empty_segments));

    std::vector<std::string*> small_segments = {nullptr};
    EXPECT_FALSE(filter->satisfyRow(0, small_segments));

    std::vector<std::string*> minimal_segments = {nullptr,
                                                  new std::string("test")};
    EXPECT_TRUE(filter->satisfyRow(0, minimal_segments));
    delete minimal_segments[1];
}

// Basic regex match and not match
TEST_F(TagFilterTest, TagRegExpBasic) {
    auto filter = bind(E::regexp("name", "^j.*"));
    ASSERT_NE(filter, nullptr);

    auto segments = createSegments("john", "25", "engineering", "active", "95");
    EXPECT_TRUE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    segments = createSegments("alice", "25", "engineering", "active", "95");
    EXPECT_FALSE(filter->satisfyRow(0, segments));
    cleanupSegments(segments);

    auto not_filter = bind(E::regexp("name", "^j.*", true));
    segments = createSegments("alice", "25", "engineering", "active", "95");
    EXPECT_TRUE(not_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// Complex regex pattern with logical operations
TEST_F(TagFilterTest, TagRegExpComplexLogic) {
    // Match names starting with j OR age in 20s AND department contains "eng"
    auto name_filter = E::regexp("name", "^j.*");
    auto age_filter = E::regexp("age", "^2[0-9]$");
    auto dept_filter = E::regexp("department", ".*eng.*");

    auto age_dept_and =
        E::and_filter(std::move(age_filter), std::move(dept_filter));
    auto complex_or =
        bind(E::or_filter(std::move(name_filter), std::move(age_dept_and)));

    auto segments = createSegments("john", "35", "sales", "active", "95");
    EXPECT_TRUE(complex_or->satisfyRow(0, segments));  // name matches
    cleanupSegments(segments);

    segments = createSegments("alice", "25", "engineering", "active", "95");
    EXPECT_TRUE(complex_or->satisfyRow(0, segments));  // age and dept match
    cleanupSegments(segments);

    segments = createSegments("bob", "35", "sales", "active", "95");
    EXPECT_FALSE(complex_or->satisfyRow(0, segments));  // no match
    cleanupSegments(segments);
}

// Edge cases: invalid regex and boundary values
TEST_F(TagFilterTest, TagRegExpEdgeCases) {
    // Invalid regex should not crash
    auto invalid_filter = bind(E::regexp("name", "[invalid[pattern"));
    ASSERT_NE(invalid_filter, nullptr);

    auto segments = createSegments("test", "25", "engineering", "active", "95");
    EXPECT_FALSE(
        invalid_filter->satisfyRow(0, segments));  // handles gracefully
    cleanupSegments(segments);

    // Empty pattern matches everything
    auto empty_filter = bind(E::regexp("name", ""));
    segments = createSegments("any", "25", "engineering", "active", "95");
    EXPECT_TRUE(empty_filter->satisfyRow(0, segments));
    cleanupSegments(segments);
}

// A null tag segment must not crash comparison filters; a null value never
// satisfies a concrete-value predicate (SQL UNKNOWN -> not matched).
TEST_F(TagFilterTest, ComparisonFiltersTreatNullSegmentAsNoMatch) {
    // "name" (col 1) is an explicit null pointer.
    std::vector<std::string*> segments = {nullptr, nullptr,
                                          new std::string("25"),
                                          new std::string("engineering")};

    auto eq = bind(E::compare("name", Op::EQ, Literal::string("john")));
    auto neq = bind(E::compare("name", Op::NE, Literal::string("john")));
    auto lt = bind(E::compare("name", Op::LT, Literal::string("z")));
    auto gt = bind(E::compare("name", Op::GT, Literal::string("a")));
    auto between =
        bind(E::between("name", Literal::string("a"), Literal::string("z")));
    auto reg = bind(E::regexp("name", ".*"));

    EXPECT_FALSE(eq->satisfyRow(0, segments));
    EXPECT_FALSE(neq->satisfyRow(0, segments));
    EXPECT_FALSE(lt->satisfyRow(0, segments));
    EXPECT_FALSE(gt->satisfyRow(0, segments));
    EXPECT_FALSE(between->satisfyRow(0, segments));
    EXPECT_FALSE(reg->satisfyRow(0, segments));

    delete segments[2];
    delete segments[3];
}

// IS NULL filter
TEST_F(TagFilterTest, TagIsNullFilter) {
    auto filter = bind(E::is_null("name"));
    ASSERT_NE(filter, nullptr);

    // "name" is an explicit null pointer.
    std::vector<std::string*> null_seg = {nullptr, nullptr,
                                          new std::string("25"),
                                          new std::string("engineering")};
    EXPECT_TRUE(filter->satisfyRow(0, null_seg));
    delete null_seg[2];
    delete null_seg[3];

    // "name" has a concrete value.
    auto present = createSegments("john", "25", "engineering");
    EXPECT_FALSE(filter->satisfyRow(0, present));
    cleanupSegments(present);

    // A trailing tag column omitted from the device id (segment count too
    // small) is also treated as null.
    auto trailing = bind(E::is_null("score"));  // col_idx 5
    std::vector<std::string*> short_seg = {nullptr, new std::string("john")};
    EXPECT_TRUE(trailing->satisfyRow(0, short_seg));
    delete short_seg[1];
}

// IS NOT NULL filter
TEST_F(TagFilterTest, TagIsNotNullFilter) {
    auto filter = bind(E::is_not_null("name"));
    ASSERT_NE(filter, nullptr);

    auto present = createSegments("john", "25", "engineering");
    EXPECT_TRUE(filter->satisfyRow(0, present));
    cleanupSegments(present);

    std::vector<std::string*> null_seg = {nullptr, nullptr};
    EXPECT_FALSE(filter->satisfyRow(0, null_seg));

    // An omitted trailing tag is null, so IS NOT NULL is false.
    auto trailing = bind(E::is_not_null("score"));
    std::vector<std::string*> short_seg = {nullptr, new std::string("john")};
    EXPECT_FALSE(trailing->satisfyRow(0, short_seg));
    delete short_seg[1];
}
TEST_F(TagFilterTest, LogicalOperatorsUseSegmentOverloadForChildren) {
    class SegmentEquals : public TagEq {
       public:
        using TagEq::TagEq;
        bool satisfyRow(int, std::vector<std::string*>) const override {
            ADD_FAILURE() << "A TAG child should be evaluated by its segments";
            return false;
        }
    };
    std::string value = "x";
    const std::vector<std::string*> segments{nullptr, &value};
    TagAnd both(new SegmentEquals(1, "x"), new SegmentEquals(1, "x"));
    TagOr either(new SegmentEquals(1, "y"), new SegmentEquals(1, "x"));
    TagNot negated(new SegmentEquals(1, "x"));
    EXPECT_TRUE(both.satisfyRow(0, segments));
    EXPECT_TRUE(either.satisfyRow(0, segments));
    EXPECT_FALSE(negated.satisfyRow(0, segments));
}

TEST_F(TagFilterTest, RejectsNonStringTagColumnAtBinding) {
    TableSchema schema("t",
                       {{"id", common::INT64, common::ColumnCategory::TAG}});
    std::unique_ptr<TagFilter> bound;
    EXPECT_EQ(common::E_NOT_SUPPORT,
              TagFilter::bind(*E::is_null("id"), schema, bound));
    EXPECT_EQ(nullptr, bound);
}

TEST_F(TagFilterTest, SameNotExpressionPreservesTagAndFieldNullSemantics) {
    using Field = AlignedFieldFilter;
    auto predicate =
        E::not_filter(E::compare("name", Op::EQ, Literal::string("x")));
    auto tag = bind(predicate);
    ASSERT_NE(nullptr, tag);
    Field::Ptr field;
    TableSchema fields("t", {{"name", common::STRING, common::UNCOMPRESSED,
                              common::PLAIN, common::ColumnCategory::FIELD}});
    ASSERT_EQ(common::E_OK, Field::bind(*predicate, fields, field));

    EXPECT_TRUE(tag->satisfyRow(0, {}));
    EXPECT_TRUE(tag->satisfyRow(0, {nullptr, nullptr}));
    Field::ColumnView column;
    column.name = "name";
    column.type = common::STRING;
    SelectionMask mask;
    ASSERT_EQ(common::E_OK, field->evaluate_columns({column}, 1, mask));
    EXPECT_FALSE(mask.test(0));
}

TEST_F(TagFilterTest, RejectsNumericTagOperandDuringBinding) {
    auto expr = E::not_filter(E::compare("name", Op::EQ, Literal::int32(1)));
    std::unique_ptr<TagFilter> bound;
    EXPECT_EQ(common::E_NOT_SUPPORT, TagFilter::bind(*expr, *schema_, bound));
    EXPECT_EQ(nullptr, bound);
}
