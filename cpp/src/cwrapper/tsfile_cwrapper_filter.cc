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

#include <memory>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "cwrapper/tsfile_cwrapper.h"
#include "reader/filter/aligned_field_filter.h"
#include "reader/filter/tag_filter.h"
#include "reader/tsfile_reader.h"

extern "C" {

// ============== Tag Filter API Implementation ==============

#define DEFINE_TAG_FILTER_FACTORY(name, op)                                   \
    TagFilterHandle tsfile_tag_filter_##name(                                 \
        TsFileReader reader, const char* table_name, const char* column_name, \
        const char* value) {                                                  \
        ERRNO error_code = common::E_OK;                                      \
        return tsfile_tag_filter_create(reader, table_name, column_name,      \
                                        value, TAG_FILTER_##op, &error_code); \
    }

DEFINE_TAG_FILTER_FACTORY(eq, EQ)
DEFINE_TAG_FILTER_FACTORY(neq, NEQ)
DEFINE_TAG_FILTER_FACTORY(lt, LT)
DEFINE_TAG_FILTER_FACTORY(lteq, LTEQ)
DEFINE_TAG_FILTER_FACTORY(gt, GT)
DEFINE_TAG_FILTER_FACTORY(gteq, GTEQ)

#undef DEFINE_TAG_FILTER_FACTORY

ERRNO tsfile_tag_filter_create_checked(TsFileReader reader,
                                       const char* table_name,
                                       const char* column_name,
                                       const char* value, TagFilterOp op,
                                       TagFilterHandle* out_filter) {
    if (out_filter != nullptr) {
        *out_filter = nullptr;
    }
    if (reader == nullptr || table_name == nullptr || column_name == nullptr ||
        out_filter == nullptr ||
        (value == nullptr && op != TAG_FILTER_IS_NULL &&
         op != TAG_FILTER_IS_NOT_NULL)) {
        return common::E_INVALID_ARG;
    }
    try {
        auto* r = static_cast<storage::TsFileReader*>(reader);
        std::shared_ptr<storage::TableSchema> schema;
        const int ret = r->get_table_schema(table_name, schema);
        if (ret != common::E_OK) {
            return ret;
        }
        storage::TagFilterBuilder builder(schema.get());
        storage::Filter* filter = nullptr;
        switch (op) {
            case TAG_FILTER_EQ:
                filter = builder.eq(column_name, value);
                break;
            case TAG_FILTER_NEQ:
                filter = builder.neq(column_name, value);
                break;
            case TAG_FILTER_LT:
                filter = builder.lt(column_name, value);
                break;
            case TAG_FILTER_LTEQ:
                filter = builder.lteq(column_name, value);
                break;
            case TAG_FILTER_GT:
                filter = builder.gt(column_name, value);
                break;
            case TAG_FILTER_GTEQ:
                filter = builder.gteq(column_name, value);
                break;
            case TAG_FILTER_REGEXP:
                filter = builder.reg_exp(column_name, value);
                break;
            case TAG_FILTER_NOT_REGEXP:
                filter = builder.not_reg_exp(column_name, value);
                break;
            case TAG_FILTER_IS_NULL:
                filter = builder.is_null(column_name);
                break;
            case TAG_FILTER_IS_NOT_NULL:
                filter = builder.is_not_null(column_name);
                break;
            default:
                return common::E_INVALID_ARG;
        }
        if (filter == nullptr) {
            return common::E_COLUMN_NOT_EXIST;
        }
        *out_filter = static_cast<void*>(filter);
        return common::E_OK;
    } catch (const std::bad_alloc&) {
        return common::E_OOM;
    } catch (...) {
        return common::E_FILE_READ_ERR;
    }
}

TagFilterHandle tsfile_tag_filter_create(TsFileReader reader,
                                         const char* table_name,
                                         const char* column_name,
                                         const char* value, TagFilterOp op,
                                         ERRNO* err_code) {
    if (err_code == nullptr) {
        return nullptr;
    }
    TagFilterHandle filter = nullptr;
    *err_code = tsfile_tag_filter_create_checked(
        reader, table_name, column_name, value, op, &filter);
    if (*err_code == common::E_TABLE_NOT_EXIST) {
        *err_code = common::E_INVALID_ARG;
    }
    return *err_code == common::E_OK ? filter : nullptr;
}

ERRNO tsfile_tag_filter_between_checked(TsFileReader reader,
                                        const char* table_name,
                                        const char* column_name,
                                        const char* lower, const char* upper,
                                        bool is_not,
                                        TagFilterHandle* out_filter) {
    if (out_filter != nullptr) {
        *out_filter = nullptr;
    }
    if (reader == nullptr || table_name == nullptr || column_name == nullptr ||
        lower == nullptr || upper == nullptr || out_filter == nullptr) {
        return common::E_INVALID_ARG;
    }
    try {
        auto* r = static_cast<storage::TsFileReader*>(reader);
        std::shared_ptr<storage::TableSchema> schema;
        const int ret = r->get_table_schema(table_name, schema);
        if (ret != common::E_OK) {
            return ret;
        }
        storage::TagFilterBuilder builder(schema.get());
        storage::Filter* filter =
            is_not ? builder.not_between_and(column_name, lower, upper)
                   : builder.between_and(column_name, lower, upper);
        if (filter == nullptr) {
            return common::E_COLUMN_NOT_EXIST;
        }
        *out_filter = static_cast<void*>(filter);
        return common::E_OK;
    } catch (const std::bad_alloc&) {
        return common::E_OOM;
    } catch (...) {
        return common::E_FILE_READ_ERR;
    }
}

TagFilterHandle tsfile_tag_filter_between(TsFileReader reader,
                                          const char* table_name,
                                          const char* column_name,
                                          const char* lower, const char* upper,
                                          bool is_not, ERRNO* err_code) {
    if (err_code == nullptr) {
        return nullptr;
    }
    TagFilterHandle filter = nullptr;
    *err_code = tsfile_tag_filter_between_checked(
        reader, table_name, column_name, lower, upper, is_not, &filter);
    if (*err_code == common::E_TABLE_NOT_EXIST) {
        *err_code = common::E_INVALID_ARG;
    }
    return *err_code == common::E_OK ? filter : nullptr;
}

TagFilterHandle tsfile_tag_filter_and(TagFilterHandle left,
                                      TagFilterHandle right) {
    if (!left || !right) return nullptr;
    try {
        return storage::TagFilterBuilder::and_filter(
            static_cast<storage::Filter*>(left),
            static_cast<storage::Filter*>(right));
    } catch (...) {
        return nullptr;
    }
}

TagFilterHandle tsfile_tag_filter_or(TagFilterHandle left,
                                     TagFilterHandle right) {
    if (!left || !right) return nullptr;
    try {
        return storage::TagFilterBuilder::or_filter(
            static_cast<storage::Filter*>(left),
            static_cast<storage::Filter*>(right));
    } catch (...) {
        return nullptr;
    }
}

TagFilterHandle tsfile_tag_filter_not(TagFilterHandle filter) {
    if (!filter) return nullptr;
    try {
        return storage::TagFilterBuilder::not_filter(
            static_cast<storage::Filter*>(filter));
    } catch (...) {
        return nullptr;
    }
}

void tsfile_tag_filter_free(TagFilterHandle filter) {
    if (filter) {
        delete static_cast<storage::Filter*>(filter);
    }
}

ResultSet tsfile_query_table_with_tag_filter(
    TsFileReader reader, const char* table_name, char** columns,
    uint32_t column_num, Timestamp start_time, Timestamp end_time,
    TagFilterHandle tag_filter, int batch_size, ERRNO* err_code) {
    return tsfile_query_table_with_filters(
        reader, table_name, columns, column_num, start_time, end_time, 0, -1,
        tag_filter, nullptr, batch_size, err_code);
}

// ============== Field Filter API Implementation ==============

namespace {

storage::AlignedFieldFilter::CompareOp to_field_compare_op(FieldFilterOp op,
                                                           bool* valid) {
    using CompareOp = storage::AlignedFieldFilter::CompareOp;
    *valid = true;
    switch (op) {
        case FIELD_FILTER_EQ:
            return CompareOp::EQ;
        case FIELD_FILTER_NEQ:
            return CompareOp::NE;
        case FIELD_FILTER_LT:
            return CompareOp::LT;
        case FIELD_FILTER_LTEQ:
            return CompareOp::LE;
        case FIELD_FILTER_GT:
            return CompareOp::GT;
        case FIELD_FILTER_GTEQ:
            return CompareOp::GE;
        default:
            *valid = false;
            return CompareOp::EQ;
    }
}

// Builds the native literal for a comparison. Returns false for an unknown
// literal type or a NULL string payload.
bool to_field_literal(const FieldFilterValue& value,
                      storage::AlignedFieldFilter::Literal* literal) {
    using Literal = storage::AlignedFieldFilter::Literal;
    switch (value.type) {
        case FIELD_FILTER_VALUE_BOOL:
            *literal = Literal::boolean(value.bool_value);
            return true;
        case FIELD_FILTER_VALUE_INT64:
            *literal = Literal::int64(value.int64_value);
            return true;
        case FIELD_FILTER_VALUE_DOUBLE:
            *literal = Literal::float64(value.double_value);
            return true;
        case FIELD_FILTER_VALUE_STRING:
            if (value.string_value == nullptr) {
                return false;
            }
            *literal = Literal::string(
                std::string(value.string_value, value.string_length));
            return true;
        default:
            return false;
    }
}

using FieldFilter = storage::AlignedFieldFilter;

FieldFilter* as_field_filter(FieldFilterHandle handle) {
    return dynamic_cast<FieldFilter*>(static_cast<storage::Filter*>(handle));
}

FieldFilterHandle combine_field_filters(FieldFilterHandle left,
                                        FieldFilterHandle right,
                                        bool conjunction) {
    auto* lhs = as_field_filter(left);
    auto* rhs = as_field_filter(right);
    if (!lhs || !rhs || lhs == rhs) return nullptr;
    try {
        if (lhs->height() >= FieldFilter::MAX_HEIGHT ||
            rhs->height() >= FieldFilter::MAX_HEIGHT)
            return nullptr;
        return FieldFilter::adopt_binary(conjunction, lhs, rhs).release();
    } catch (...) {
        return nullptr;
    }
}

// Copies a FIELD filter handle into a filter owned by the query call. The
// table query executor (and the result set) owns the filter it receives, so
// the caller's handle cannot be handed over directly.
storage::Filter* clone_field_filter(FieldFilterHandle field_filter,
                                    ERRNO* err_code) {
    auto* native = as_field_filter(field_filter);
    if (native == nullptr || native->height() > FieldFilter::MAX_HEIGHT) {
        *err_code = common::E_INVALID_ARG;
        return nullptr;
    }
    // clone() reports allocation failure by throwing, which the caller turns
    // into E_OOM.
    return native->clone().release();
}

}  // namespace

ERRNO tsfile_field_filter_create_checked(TsFileReader reader,
                                         const char* table_name,
                                         const char* column_name,
                                         FieldFilterOp op,
                                         const FieldFilterValue* value,
                                         FieldFilterHandle* out_filter) {
    if (out_filter != nullptr) {
        *out_filter = nullptr;
    }
    if (reader == nullptr || table_name == nullptr || column_name == nullptr ||
        out_filter == nullptr) {
        return common::E_INVALID_ARG;
    }
    const bool needs_value =
        op != FIELD_FILTER_IS_NULL && op != FIELD_FILTER_IS_NOT_NULL;
    if (needs_value && value == nullptr) {
        return common::E_INVALID_ARG;
    }
    using FieldFilter = storage::AlignedFieldFilter;
    try {
        auto* r = static_cast<storage::TsFileReader*>(reader);
        std::shared_ptr<storage::TableSchema> schema;
        int ret = r->get_table_schema(table_name, schema);
        if (ret != common::E_OK) {
            return ret;
        }
        if (schema == nullptr) {
            return common::E_TABLE_NOT_EXIST;
        }

        FieldFilter::Ptr filter;
        if (op == FIELD_FILTER_IS_NULL) {
            filter = FieldFilter::is_null(column_name);
        } else if (op == FIELD_FILTER_IS_NOT_NULL) {
            filter = FieldFilter::is_not_null(column_name);
        } else {
            bool valid_op = true;
            const FieldFilter::CompareOp compare_op =
                to_field_compare_op(op, &valid_op);
            if (!valid_op) {
                return common::E_INVALID_ARG;
            }
            FieldFilter::Literal literal;
            if (!to_field_literal(*value, &literal)) {
                return common::E_INVALID_ARG;
            }
            filter = FieldFilter::compare(column_name, compare_op,
                                          std::move(literal));
        }
        if (filter == nullptr) {
            return common::E_OOM;
        }
        // Reject numeric literals that Java-style narrowing would alter on the
        // creating table; the query re-checks them against the queried schema.
        // Missing and non-FIELD columns are rejected here with the same codes
        // bind() would return; the probe bind below additionally validates the
        // literal type.
        ret = filter->check_exact_literals(*schema);
        if (ret != common::E_OK) {
            return ret;
        }
        // Validate on a throwaway copy so the reusable handle keeps the
        // caller's literal; the query-time clone is checked and bound against
        // the schema of the table actually queried.
        FieldFilter::Ptr probe = filter->clone();
        if (probe == nullptr) {
            return common::E_OOM;
        }
        ret = probe->bind(*schema);
        if (ret == common::E_NOT_SUPPORT) {
            return common::E_TYPE_NOT_MATCH;
        }
        if (ret != common::E_OK) {
            return ret;
        }
        *out_filter = static_cast<void*>(filter.release());
        return common::E_OK;
    } catch (const std::bad_alloc&) {
        return common::E_OOM;
    } catch (...) {
        return common::E_FILE_READ_ERR;
    }
}

FieldFilterHandle tsfile_field_filter_and(FieldFilterHandle left,
                                          FieldFilterHandle right) {
    return combine_field_filters(left, right, true);
}

FieldFilterHandle tsfile_field_filter_or(FieldFilterHandle left,
                                         FieldFilterHandle right) {
    return combine_field_filters(left, right, false);
}

FieldFilterHandle tsfile_field_filter_not(FieldFilterHandle filter) {
    auto* node = as_field_filter(filter);
    if (!node) return nullptr;
    try {
        if (node->height() > FieldFilter::MAX_HEIGHT) return nullptr;
        // Negation of a non-null tree rewrites it in place without allocation.
        return FieldFilter::not_filter(FieldFilter::Ptr(node)).release();
    } catch (...) {
        return nullptr;
    }
}

void tsfile_field_filter_free(FieldFilterHandle filter) {
    if (filter != nullptr) {
        // ~Filter is virtual, so this is also safe for a handle from the other
        // family (TAG) that was passed by mistake.
        delete static_cast<storage::Filter*>(filter);
    }
}

namespace {

ResultSet query_table_with_filters(TsFileReader reader, const char* table_name,
                                   char** columns, uint32_t column_num,
                                   const Timestamp* time_range, int offset,
                                   int limit, TagFilterHandle tag_filter,
                                   FieldFilterHandle field_filter,
                                   int batch_size, ERRNO* err_code) {
    if (!err_code) return nullptr;
    *err_code = common::E_INVALID_ARG;
    if (!reader || !table_name || (column_num && !columns) || offset < 0)
        return nullptr;
    try {
        std::vector<std::string> names;
        names.reserve(column_num);
        for (uint32_t i = 0; i < column_num; ++i) {
            if (!columns[i]) return nullptr;
            names.emplace_back(columns[i]);
        }
        const std::string table(table_name);
        storage::Filter* copy = nullptr;
        if (field_filter) {
            copy = clone_field_filter(field_filter, err_code);
            if (!copy) return nullptr;
        }
        auto* r = static_cast<storage::TsFileReader*>(reader);
        auto* tag = static_cast<storage::Filter*>(tag_filter);
        storage::ResultSet* result = nullptr;
        if (time_range) {
            *err_code = r->query(table, names, time_range[0], time_range[1],
                                 offset, limit, result, tag, copy, batch_size);
        } else {
            *err_code = r->queryByRow(table, names, offset, limit, result, tag,
                                      copy, batch_size);
        }
        return *err_code == common::E_OK ? result : nullptr;
    } catch (const std::bad_alloc&) {
        *err_code = common::E_OOM;
    } catch (...) {
        *err_code = common::E_FILE_READ_ERR;
    }
    return nullptr;
}

}  // namespace

ResultSet tsfile_query_table_with_filters(
    TsFileReader reader, const char* table_name, char** columns,
    uint32_t column_num, Timestamp start_time, Timestamp end_time, int offset,
    int limit, TagFilterHandle tag_filter, FieldFilterHandle field_filter,
    int batch_size, ERRNO* err_code) {
    const Timestamp range[] = {start_time, end_time};
    return query_table_with_filters(reader, table_name, columns, column_num,
                                    range, offset, limit, tag_filter,
                                    field_filter, batch_size, err_code);
}

ResultSet tsfile_reader_query_table_by_row_with_filters(
    TsFileReader reader, const char* table_name, char** column_names,
    int column_names_len, int offset, int limit, TagFilterHandle tag_filter,
    FieldFilterHandle field_filter, int batch_size, ERRNO* err_code) {
    if (column_names_len < 0) {
        if (err_code) *err_code = common::E_INVALID_ARG;
        return nullptr;
    }
    return query_table_with_filters(reader, table_name, column_names,
                                    static_cast<uint32_t>(column_names_len),
                                    nullptr, offset, limit, tag_filter,
                                    field_filter, batch_size, err_code);
}

}  // extern "C"
