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
#include "reader/expression.h"

namespace storage {
class TagFilter : public Filter {
   public:
    static int bind(const Expression& expr, TableSchema& schema,
                    std::unique_ptr<TagFilter>& out);

    TagFilter(int col_idx, std::string tag_value);
    const std::string* exact_device_id_segment() const;
    ~TagFilter() override;

    bool satisfyRow(int time,
                    std::vector<std::string*> segments) const override;
    virtual bool satisfyRow(std::vector<std::string*> segments) const;

    std::string value_;
    std::string value2_;  // For range queries
    int col_idx_;

   protected:
    TagFilter(ExpressionType type, int col_idx, std::string value,
              Expression::CompareOp op = Expression::CompareOp::EQ);

   private:
    explicit TagFilter(Expression::Ptr expression);
    Expression::Ptr expression_;
    ExpressionType type_;
    Expression::CompareOp comparison_;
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
    bool satisfyRow(std::vector<std::string*> segments) const override;
    using TagFilter::satisfyRow;

   private:
    std::unique_ptr<TagFilter> left_;
    std::unique_ptr<TagFilter> right_;
};

// Logical OR operation (binary)
class TagOr : public TagFilter {
   public:
    TagOr(TagFilter* left, TagFilter* right);
    bool satisfyRow(std::vector<std::string*> segments) const override;
    using TagFilter::satisfyRow;

   private:
    std::unique_ptr<TagFilter> left_;
    std::unique_ptr<TagFilter> right_;
};

// Logical NOT operation
class TagNot : public TagFilter {
   public:
    explicit TagNot(TagFilter* filter);
    bool satisfyRow(std::vector<std::string*> segments) const override;
    using TagFilter::satisfyRow;

   private:
    std::unique_ptr<TagFilter> left_;
};

}  // namespace storage
#endif  // READER_FILTER_TAG_FILTER_H