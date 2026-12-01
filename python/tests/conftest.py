# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import pytest


@pytest.fixture
def device_index_file(tmp_path):
    from tsfile import Field, RowRecord, TSDataType, TimeseriesSchema, TsFileWriter

    # Exercise several device-index nodes and cache blocks.
    path = tmp_path / "device_index.tsfile"
    with TsFileWriter(str(path)) as writer:
        for index in range(513):
            device = f"root.sg.d{index:04d}"
            writer.register_timeseries(device, TimeseriesSchema("s", TSDataType.INT64))
            writer.write_row_record(
                RowRecord(device, 0, [Field("s", index, TSDataType.INT64)])
            )
    return path
