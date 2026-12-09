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

#ifndef READER_FILTER_BIND_EXPRESSION_H
#define READER_FILTER_BIND_EXPRESSION_H

#include "reader/expression.h"
#include "utils/errno_define.h"

namespace storage {
namespace detail {

int bind_literal(Expression::Literal& literal, common::TSDataType column_type);

// Build query-owned nodes bottom-up. Both table filter inputs accept the same
// logical shapes; the leaf binder resolves names and validates column types.
template <typename Node, typename BindNode>
int bind_expression(const Expression& source, std::unique_ptr<Node>& result,
                    const BindNode& bind_node) {
    std::unique_ptr<Node> left, right;
    if (source.filter_) return common::E_INVALID_ARG;
    if (source.type_ == AND_EXPR || source.type_ == OR_EXPR ||
        source.type_ == NOT) {
        if (!source.left_ || source.operand_ ||
            (source.type_ == NOT) != (source.right_ == nullptr))
            return common::E_INVALID_ARG;
        int ret = bind_expression(*source.left_, left, bind_node);
        if (ret != common::E_OK) return ret;
        if (source.right_) {
            ret = bind_expression(*source.right_, right, bind_node);
            if (ret != common::E_OK) return ret;
        }
    } else if (source.left_ || source.right_ || !source.operand_ ||
               source.operand_->reference.empty()) {
        return common::E_INVALID_ARG;
    }
    return bind_node(source, std::move(left), std::move(right), result);
}

}  // namespace detail
}  // namespace storage
#endif  // READER_FILTER_BIND_EXPRESSION_H
