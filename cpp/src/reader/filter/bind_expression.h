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

#include <functional>

#include "reader/expression.h"
#include "utils/errno_define.h"

namespace storage {

// Validate the literal and convert numeric values to the column's type.
int bind_literal(Expression::Literal& literal, common::TSDataType column_type);

// Copy a named expression for a query and resolve each leaf in that copy.
int bind_expression(const Expression& source, Expression::Ptr& result,
                    const std::function<int(Expression&)>& bind_leaf);

}  // namespace storage
#endif  // READER_FILTER_BIND_EXPRESSION_H
