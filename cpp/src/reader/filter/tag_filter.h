/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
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

#include "common/schema.h"
#include "reader/expression.h"

namespace storage {

class TagFilter {
   public:
    using Ptr = std::unique_ptr<TagFilter>;
    static int bind(const Expression& expression, TableSchema& schema,
                    Ptr& result);
    bool matches(const std::vector<std::string*>& segments) const;
    std::shared_ptr<IDeviceID> exact_device_id() const {
        return exact_device_id_;
    }

   private:
    explicit TagFilter(ExpressionType type) : type_(type) {}
    int bind_operand(const Expression::Operand& operand, TableSchema& schema);
    ExpressionType type_;
    Expression::CompareOp comparison_ = Expression::CompareOp::EQ;
    size_t segment_ = 0;
    std::string value_;
    std::string upper_;
    std::shared_ptr<const std::regex> pattern_;
    Ptr left_, right_;
    std::shared_ptr<IDeviceID> exact_device_id_;
};

}  // namespace storage
#endif  // READER_FILTER_TAG_FILTER_H
