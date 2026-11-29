/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#include <tsfile/cwrapper/tsfile_cwrapper.h>
#include <tsfile/file/s3_random_access_read_file.h>
#include <tsfile/reader/tsfile_reader.h>
#include <tsfile/writer/tsfile_table_writer.h>
#include <tsfile/writer/tsfile_tree_writer.h>

int main() {
    if (set_global_time_encoding(TS_ENCODING_TS_2DIFF) != 0) return 1;
    if (get_global_time_encoding() != TS_ENCODING_TS_2DIFF) return 1;
    // Referencing the object-storage entry point pulls its translation unit
    // out of a static archive, so an installed static package must propagate
    // the libcurl link dependency (TsFile::Static_CURL).
    (void)storage::s3_support_available();
    return 0;
}
