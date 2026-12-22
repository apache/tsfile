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
#ifndef READER_QDS_WITH_TIMEGENERATOR_H
#define READER_QDS_WITH_TIMEGENERATOR_H

#include "common/db_common.h"
#include "expression.h"
#include "reader/series_row_buffer.h"
#include "reader/tsfile_series_scan_iterator.h"
#include "result_set.h"

namespace storage {

class TimeGtEq;

enum NodeType { LEAF_NODE = 0, AND_NODE, OR_NODE };

struct SeriesScanStream {
    TsFileIOReader* io_reader_;
    TsFileSeriesScanIterator* ssi_;
    common::TsBlock* tsblock_;
    common::ColIterator* col_iter_;

    SeriesScanStream()
        : io_reader_(nullptr),
          ssi_(nullptr),
          tsblock_(nullptr),
          col_iter_(nullptr) {}
    ~SeriesScanStream() { destroy(); }
    int init();
    void destroy();
    int front(int64_t& timestamp);
    int pop_front(int64_t beyond_this_time);

   private:
    int64_t read_timestamp();
};

struct ValueAt {
    TsFileSeriesScanIterator* ssi_;
    common::TsBlock* tsblock_;
    common::ColIterator* time_col_iter_;
    common::ColIterator* value_col_iter_;
    bool exhausted_;
    TimeGtEq* tf_;
    TsFileIOReader* io_reader_;

    ValueAt()
        : ssi_(nullptr),
          tsblock_(nullptr),
          time_col_iter_(nullptr),
          value_col_iter_(nullptr),
          exhausted_(false),
          tf_(nullptr),
          io_reader_(nullptr) {}
    // A missing timestamp leaves the reset field null. Read errors propagate.
    int read_at(int64_t timestamp, SeriesRowBuffer& buffer, Field& field);
    void destroy();
};

enum NextDirection { __INVALID_NEXT, LEFT_NEXT, RIGHT_NEXT, BOTH_NEXT };

struct Node {
    Node* left_;
    Node* right_;
    SeriesScanStream sss_;
    NodeType type_;
    NextDirection next_direction_;

    explicit Node(NodeType type)
        : left_(nullptr),
          right_(nullptr),
          sss_(),
          type_(type),
          next_direction_(__INVALID_NEXT) {}
    ~Node() { destroy(); }
    void destroy() { sss_.destroy(); }

    // Every int64_t is valid. Only E_NO_MORE_DATA signals exhaustion.
    int get_cur_timestamp(int64_t& timestamp);
    int next_timestamp(int64_t beyond_this_time);
};

class QDSWithTimeGenerator : public ResultSet {
   public:
    QDSWithTimeGenerator()
        : ResultSet(ColumnNameCase::Sensitive),
          result_set_metadata_(nullptr),
          io_reader_(nullptr),
          qe_(nullptr),
          tree_(nullptr),
          value_at_vec_() {}
    ~QDSWithTimeGenerator() { close(); }

    int init(TsFileIOReader* io_reader, QueryExpression* qe);
    void close();
    int next(bool& has_next);
    bool is_null(const std::string& column_name);
    bool is_null(uint32_t column_index);
    RowRecord* get_row_record();
    std::shared_ptr<ResultSetMetadata> get_metadata();

   private:
    int construct_node_tree(Expression* expr, Node*& node);

   private:
    std::shared_ptr<ResultSetMetadata> result_set_metadata_;
    TsFileIOReader* io_reader_;
    QueryExpression* qe_;
    Node* tree_;
    std::vector<ValueAt> value_at_vec_;
    SeriesRowBuffer row_buffer_;
    int read_error_ = common::E_OK;
};

}  // namespace storage

#endif  // READER_QDS_WITH_TIMEGENERATOR_H
