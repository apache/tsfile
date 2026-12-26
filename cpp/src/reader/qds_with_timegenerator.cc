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
#include "qds_with_timegenerator.h"

#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "reader/series_row_buffer.h"

using namespace common;

namespace storage {

int SeriesScanStream::init() {
    ASSERT(tsblock_ == nullptr);
    const int ret = ssi_->get_next(tsblock_, true);
    if (ret == E_OK) {
        col_iter_ = new ColIterator(0, tsblock_);
    }
    return ret;
}

void SeriesScanStream::destroy() {
    if (col_iter_ != nullptr) {
        delete col_iter_;
        col_iter_ = nullptr;
    }
    if (ssi_ != nullptr && tsblock_ != nullptr) {
        ssi_->revert_tsblock();
        tsblock_ = nullptr;
    }
    if (ssi_ != nullptr) {
        io_reader_->revert_ssi(ssi_);
        ssi_ = nullptr;
    }
}

int SeriesScanStream::front(int64_t& timestamp) {
    if (!col_iter_) {
        return E_NO_MORE_DATA;
    }
    if (col_iter_->end()) {
        delete col_iter_;
        col_iter_ = nullptr;
        tsblock_->reset();
        const int ret = ssi_->get_next(tsblock_, false);
        if (ret != E_OK) {
            return ret;
        }
        col_iter_ = new ColIterator(0, tsblock_);
        ASSERT(!col_iter_->end());
    }
    timestamp = read_timestamp();
    return E_OK;
}

int64_t SeriesScanStream::front() {
    int64_t timestamp;
    return front(timestamp) == E_OK ? timestamp : INVALID_NEXT_TIMESTAMP;
}

void SeriesScanStream::pop_front(int64_t beyond_this_time) {
    advance(beyond_this_time);
}

int SeriesScanStream::advance(int64_t beyond_this_time) {
    int64_t timestamp;
    int ret;
    while ((ret = front(timestamp)) == E_OK && timestamp <= beyond_this_time) {
        col_iter_->next();
    }
    // Advancing past the last row is successful. The next front() reports EOF.
    return ret == E_NO_MORE_DATA ? E_OK : ret;
}

int64_t SeriesScanStream::read_timestamp() {
    uint32_t ret_len = 0;
    bool is_null = false;
    char* data = col_iter_->read(&ret_len, &is_null);
    ASSERT(ret_len == 8);
    return *(int64_t*)data;
}

void* ValueAt::at(int64_t timestamp) {
    void* value = nullptr;
    uint32_t length = 0;
    return read_at(timestamp, value, length) == E_OK ? value : nullptr;
}

int ValueAt::read_at(int64_t timestamp, void*& value, uint32_t& length) {
    value = nullptr;
    length = 0;
    ASSERT(ssi_ != nullptr);
    // Once a scan has started, a missing iterator means it ran out of data.
    if (tf_ && !time_col_iter_) {
        return E_OK;
    }
    while (true) {
        if (!time_col_iter_ || time_col_iter_->end()) {
            delete time_col_iter_;
            time_col_iter_ = nullptr;
            delete value_col_iter_;
            value_col_iter_ = nullptr;
            if (tsblock_) {
                tsblock_->reset();
            }
            if (!tf_) {
                tf_ = TimeFilter::gt_eq(timestamp);
            } else {
                tf_->reset_value(timestamp);
            }
            const int ret = ssi_->get_next(tsblock_, tsblock_ == nullptr, tf_);
            if (ret == E_NO_MORE_DATA) {
                return E_OK;
            }
            if (ret != E_OK) {
                return ret;
            }
            time_col_iter_ = new ColIterator(0, tsblock_);
            value_col_iter_ = new ColIterator(1, tsblock_);
        }
        uint32_t len = 0;
        cur_time_ = *reinterpret_cast<int64_t*>(time_col_iter_->read(&len));
        if (cur_time_ > timestamp) {
            return E_OK;
        }
        if (cur_time_ == timestamp) {
            data_type_ = value_col_iter_->get_data_type();
            value = SeriesRowBuffer::read_value(*value_col_iter_, length);
        }
        time_col_iter_->next();
        value_col_iter_->next();
        if (cur_time_ == timestamp) {
            return E_OK;
        }
    }
}

void ValueAt::destroy() {
    if (tf_ != nullptr) {
        delete tf_;
        tf_ = nullptr;
    }
    if (time_col_iter_ != nullptr) {
        delete time_col_iter_;
        time_col_iter_ = nullptr;
    }
    if (value_col_iter_ != nullptr) {
        delete value_col_iter_;
        value_col_iter_ = nullptr;
    }
    if (ssi_ != nullptr && tsblock_ != nullptr) {
        ssi_->revert_tsblock();
        tsblock_ = nullptr;
    }
    if (ssi_ != nullptr && io_reader_ != nullptr) {
        io_reader_->revert_ssi(ssi_);
        ssi_ = nullptr;
    }
}

int Node::get_cur_timestamp(int64_t& timestamp) {
    if (type_ == LEAF_NODE) {
        return sss_.front(timestamp);
    }
    int64_t lt, rt;
    int ret = E_OK;
    if (type_ == AND_NODE) {
        while (true) {
            if (RET_FAIL(left_->get_cur_timestamp(lt)) ||
                RET_FAIL(right_->get_cur_timestamp(rt))) {
                return ret;
            }
            if (lt == rt) {
                timestamp = lt;
                return E_OK;
            }
            // The larger timestamp cannot be INT64_MIN.
            ret = lt < rt ? left_->advance(rt - 1) : right_->advance(lt - 1);
            if (ret != E_OK) {
                return ret;
            }
        }
    }

    const int left_status = left_->get_cur_timestamp(lt);
    if (left_status != E_OK && left_status != E_NO_MORE_DATA) {
        return left_status;
    }
    const int right_status = right_->get_cur_timestamp(rt);
    if (right_status != E_OK && right_status != E_NO_MORE_DATA) {
        return right_status;
    }
    if (left_status == E_NO_MORE_DATA && right_status == E_NO_MORE_DATA) {
        return E_NO_MORE_DATA;
    }
    if (right_status == E_NO_MORE_DATA || (left_status == E_OK && lt < rt)) {
        next_direction_ = LEFT_NEXT;
        timestamp = lt;
    } else if (left_status == E_NO_MORE_DATA || rt < lt) {
        next_direction_ = RIGHT_NEXT;
        timestamp = rt;
    } else {
        next_direction_ = BOTH_NEXT;
        timestamp = lt;
    }
    return E_OK;
}

int64_t Node::get_cur_timestamp() {
    int64_t timestamp;
    return get_cur_timestamp(timestamp) == E_OK ? timestamp
                                                : INVALID_NEXT_TIMESTAMP;
}

void Node::next_timestamp(int64_t beyond_this_time) {
    advance(beyond_this_time);
}

int Node::advance(int64_t beyond_this_time) {
    if (type_ == LEAF_NODE) {
        return sss_.advance(beyond_this_time);
    }
    if (type_ == AND_NODE || next_direction_ == BOTH_NEXT) {
        const int ret = left_->advance(beyond_this_time);
        return ret == E_OK ? right_->advance(beyond_this_time) : ret;
    }
    ASSERT(next_direction_ == LEFT_NEXT || next_direction_ == RIGHT_NEXT);
    Node* child = next_direction_ == LEFT_NEXT ? left_ : right_;
    return child->advance(beyond_this_time);
}

int QDSWithTimeGenerator::init(TsFileIOReader* io_reader, QueryExpression* qe) {
    pa_.reset();
    pa_.init(512, common::MOD_TSFILE_READER);
    int ret = common::E_OK;  // cppcheck-suppress unreadVariable
    io_reader_ = io_reader;
    qe_ = qe;
    std::vector<Path> paths = qe_->selected_series_;
    std::vector<std::string> column_names;
    std::vector<common::TSDataType> data_types;
    column_names.reserve(paths.size());
    data_types.reserve(paths.size());
    for (const auto& path : paths) {
        column_names.push_back(path.full_path_);
    }
    row_record_ = new SeriesRowBuffer(paths.size() + 1);
    index_lookup_.insert({"time", 0});
    for (size_t i = 0; i < paths.size(); i++) {
        ValueAt va;
        add_series_column(paths[i].measurement_, i + 1);
        add_series_column(paths[i].full_path_, i + 1);
        if (RET_FAIL(io_reader_->alloc_ssi(
                paths[i].device_id_, paths[i].measurement_, va.ssi_, pa_))) {
            return ret;
        } else {
            va.io_reader_ = io_reader_;
            data_types.push_back(va.ssi_->get_data_type());
            value_at_vec_.push_back(va);
        }
    }
    result_set_metadata_ =
        std::make_shared<ResultSetMetadata>(column_names, data_types);
    return construct_node_tree(qe->expression_, tree_);
}

void destroy_node(Node* node) {
    if (node->left_) {
        destroy_node(node->left_);
    }
    if (node->right_) {
        destroy_node(node->right_);
    }
    delete node;
}

void QDSWithTimeGenerator::close() {
    if (row_record_ != nullptr) {
        delete static_cast<SeriesRowBuffer*>(row_record_);
        row_record_ = nullptr;
    }
    if (tree_ != nullptr) {
        destroy_node(tree_);
        tree_ = nullptr;
    }
    for (size_t i = 0; i < value_at_vec_.size(); i++) {
        value_at_vec_[i].destroy();
    }
    if (qe_ != nullptr) {
        delete qe_;
        qe_ = nullptr;
    }
    value_at_vec_.clear();
    pa_.destroy();
}

int QDSWithTimeGenerator::next(bool& has_next) {
    has_next = false;
    if (!tree_) {
        return E_OK;
    }
    auto& row = *static_cast<SeriesRowBuffer*>(row_record_);
    int& read_error = row.read_error_;
    if (read_error != E_OK) {
        return read_error;
    }
    row.reset();
    int64_t timestamp;
    const int ret = tree_->get_cur_timestamp(timestamp);
    if (ret == E_NO_MORE_DATA) {
        return E_OK;
    }
    if (ret != E_OK) {
        read_error = ret;
        return ret;
    }
    row_record_->set_timestamp(timestamp);
    row_record_->get_field(0)->set_value(INT64, &timestamp, sizeof(timestamp),
                                         pa_);
    for (size_t i = 0; i < value_at_vec_.size(); ++i) {
        auto& series = value_at_vec_[i];
        void* value = nullptr;
        uint32_t length = 0;
        read_error = series.read_at(timestamp, value, length);
        if (read_error != E_OK) {
            return read_error;
        }
        row.set_value(i + 1, series.data_type_, value, length);
    }
    read_error = tree_->advance(timestamp);
    has_next = read_error == E_OK;
    return read_error;
}

bool QDSWithTimeGenerator::is_null(const std::string& column_name) {
    const auto index = find_column_index(column_name);
    return index == 0 || is_null(index);
}

bool QDSWithTimeGenerator::is_null(uint32_t column_index) {
    return row_record_->get_field(column_index - 1) == nullptr ||
           row_record_->get_field(column_index - 1)->type_ == NULL_TYPE;
}

RowRecord* QDSWithTimeGenerator::get_row_record() { return row_record_; }

std::shared_ptr<ResultSetMetadata> QDSWithTimeGenerator::get_metadata() {
    return result_set_metadata_;
}

int QDSWithTimeGenerator::construct_node_tree(Expression* expr, Node*& node) {
    int ret = E_OK;
    if (expr->type_ == AND_EXPR || expr->type_ == OR_EXPR) {
        if (expr->type_ == AND_EXPR) {
            node = new Node(AND_NODE);
        } else {
            node = new Node(OR_NODE);
        }
        if (RET_FAIL(construct_node_tree(expr->left_, node->left_))) {
        } else if (RET_FAIL(construct_node_tree(expr->right_, node->right_))) {
        }
        if (ret != E_OK) {
            destroy_node(node);
            node = nullptr;
        }
    } else if (expr->type_ == SERIES_EXPR) {
        Node* leaf = new Node(LEAF_NODE);
        Path& path = expr->series_path_;
        leaf->sss_.io_reader_ = io_reader_;
        ret = io_reader_->alloc_ssi(path.device_id_, path.measurement_,
                                    leaf->sss_.ssi_, pa_, expr->filter_);
        if (E_OK == ret) {
            ret = leaf->sss_.init();
            if (ret == E_NO_MORE_DATA) {
                ret = E_OK;
            }
        } else if (ret == E_NO_MORE_DATA || ret == E_MEASUREMENT_NOT_EXIST ||
                   ret == E_DEVICE_NOT_EXIST || ret == E_NOT_EXIST) {
            // The filter pruned every chunk of this series, or the series does
            // not exist in this file. Keep the leaf so parent AND/OR nodes
            // still have a child. Its stream always reports end of data.
            ret = E_OK;
        }
        if (ret == E_OK) {
            node = leaf;
        } else {
            delete leaf;
        }
    }
    return ret;
}

}  // namespace storage
