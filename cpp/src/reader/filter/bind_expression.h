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
#ifndef READER_FILTER_BIND_EXPRESSION_H
#define READER_FILTER_BIND_EXPRESSION_H

#include "reader/expression.h"
#include "utils/errno_define.h"

namespace storage {

// Validate the literal and convert numeric values to the column's type.
int bind_literal(Expression::Literal& literal, common::TSDataType column_type);

// Bind the same logical nodes for device IDs, table fields and tree series.
// The leaf binder resolves names and literals for the query's schema.
template <class Bound, class BindLeaf, class Combine>
int bind_expression(const Expression& expr, std::unique_ptr<Bound>& result,
                    const BindLeaf& bind_leaf, const Combine& combine) {
    const auto type = expr.type_;
    if (type != AND_EXPR && type != OR_EXPR && type != ExpressionType::NOT) {
        const auto* operand = expr.operand();
        if (expr.left_ || expr.right_ || !operand || operand->reference.empty())
            return common::E_INVALID_ARG;
        return bind_leaf(type, *operand, result);
    }
    if (!expr.left_ ||
        ((type == ExpressionType::NOT) != (expr.right_ == nullptr)))
        return common::E_INVALID_ARG;
    std::unique_ptr<Bound> left, right;
    int ret = bind_expression(*expr.left_, left, bind_leaf, combine);
    if (ret != common::E_OK) return ret;
    if (expr.right_) {
        ret = bind_expression(*expr.right_, right, bind_leaf, combine);
        if (ret != common::E_OK) return ret;
    }
    result = combine(type, std::move(left), std::move(right));
    return common::E_OK;
}

}  // namespace storage
#endif  // READER_FILTER_BIND_EXPRESSION_H
