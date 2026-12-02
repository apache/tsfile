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

#ifndef READER_FILTER_TAG_FILTER_H
#define READER_FILTER_TAG_FILTER_H

#include <regex>
#include <string>
#include <vector>

#include "common/allocator/my_string.h"
#include "common/schema.h"
#include "reader/filter/bound_predicate.h"

struct table_schema;
namespace storage {
class TagFilter : public BoundPredicate {
   public:
    static int bind(const Expression& expr, TableSchema& schema,
                    std::unique_ptr<TagFilter>& out);

    static int bind_for_query(const Filter* filter, TableSchema& schema,
                              std::unique_ptr<TagFilter>& bound);
    TagFilter(int col_idx, std::string tag_value);
    ~TagFilter() override;

    bool satisfyRow(int time,
                    std::vector<std::string*> segments) const override;
    virtual bool satisfyRow(std::vector<std::string*> segments) const;

    std::string value_;
    std::string value2_;  // For range queries
    int col_idx_;

   protected:
    TagFilter(Kind kind, int col_idx, std::string value,
              CompareOp op = CompareOp::EQ);
    TagFilter(Kind kind, TagFilter* left, TagFilter* right);

   private:
    friend class TagFilterBuilder;
    Expression::Ptr source_;
    const TagFilter* left_tag() const {
        return static_cast<const TagFilter*>(left());
    }
    const TagFilter* right_tag() const {
        return static_cast<const TagFilter*>(right());
    }
};

// Equality comparison
class TagEq : public TagFilter {
   public:
    TagEq(int col_idx, std::string tag_value);
};

// Inequality comparison
class TagNeq : public TagFilter {
   public:
    TagNeq(int col_idx, std::string tag_value);
};

// Less than comparison
class TagLt : public TagFilter {
   public:
    TagLt(int col_idx, std::string tag_value);
};

// Less than or equal comparison
class TagLteq : public TagFilter {
   public:
    TagLteq(int col_idx, std::string tag_value);
};

// Greater than comparison
class TagGt : public TagFilter {
   public:
    TagGt(int col_idx, std::string tag_value);
};

// Greater than or equal comparison
class TagGteq : public TagFilter {
   public:
    TagGteq(int col_idx, std::string tag_value);
};

// Regular expression match
class TagRegExp : public TagFilter {
    std::regex pattern_;
    bool is_valid_pattern_ = false;

   public:
    TagRegExp(int col_idx, std::string tag_value);
    bool satisfyRow(std::vector<std::string*> segments) const override;
};

// Regular expression not match
class TagNotRegExp : public TagFilter {
    std::regex pattern_;
    bool is_valid_pattern_ = false;

   public:
    TagNotRegExp(int col_idx, std::string tag_value);
    bool satisfyRow(std::vector<std::string*> segments) const override;
};

// IS NULL: tag column has no value for this device. An absent trailing
// segment (col_idx_ beyond the device's segment count) is also treated as null.
class TagIsNull : public TagFilter {
   public:
    explicit TagIsNull(int col_idx);
};

// IS NOT NULL: tag column has a concrete value for this device.
class TagIsNotNull : public TagFilter {
   public:
    explicit TagIsNotNull(int col_idx);
};

// Range query [value_, value2_]
class TagBetween : public TagFilter {
   public:
    TagBetween(int col_idx, std::string lower_value, std::string upper_value);
};

// Not in range
class TagNotBetween : public TagFilter {
   public:
    TagNotBetween(int col_idx, std::string lower_value,
                  std::string upper_value);
};

// Logical AND operation (binary)
class TagAnd : public TagFilter {
   public:
    TagAnd(TagFilter* left, TagFilter* right);
};

// Logical OR operation (binary)
class TagOr : public TagFilter {
   public:
    TagOr(TagFilter* left, TagFilter* right);
};

// Logical NOT operation
class TagNot : public TagFilter {
   public:
    explicit TagNot(TagFilter* filter);
};

class TagFilterBuilder {
    TableSchema* table_schema_;
    bool bind_for_standalone_use_ = true;

   public:
    explicit TagFilterBuilder(TableSchema* schema);
    // Checked handles validate names immediately and bind indices in the
    // reader.
    static TagFilterBuilder for_query(TableSchema* schema) {
        TagFilterBuilder builder(schema);
        builder.bind_for_standalone_use_ = false;
        return builder;
    }

    Filter* eq(const std::string& columnName, const std::string& value);
    Filter* neq(const std::string& columnName, const std::string& value);
    Filter* lt(const std::string& columnName, const std::string& value);
    Filter* lteq(const std::string& columnName, const std::string& value);
    Filter* gt(const std::string& columnName, const std::string& value);
    Filter* gteq(const std::string& columnName, const std::string& value);
    Filter* reg_exp(const std::string& columnName, const std::string& value);
    Filter* not_reg_exp(const std::string& columnName,
                        const std::string& value);
    Filter* is_null(const std::string& columnName);
    Filter* is_not_null(const std::string& columnName);
    Filter* between_and(const std::string& columnName, const std::string& lower,
                        const std::string& upper);
    Filter* not_between_and(const std::string& columnName,
                            const std::string& lower, const std::string& upper);

    // Logical operations
    static Filter* and_filter(Filter* left, Filter* right);
    static Filter* or_filter(Filter* left, Filter* right);
    static Filter* not_filter(Filter* filter);

   private:
    Filter* build(Expression::Ptr expression);
};

}  // namespace storage
#endif  // READER_FILTER_TAG_FILTER_H