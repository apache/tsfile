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
#

import subprocess
import sys

import pytest
from _build_support import verify_sanitizer_instrumentation


@pytest.mark.skipif(sys.platform != "darwin", reason="Mach-O symbol inspection")
def test_macos_sanitizer_detection(tmp_path):
    source = tmp_path / "read.c"
    source.write_text("int read_first(const int *values) { return values[0]; }\n")
    clean = tmp_path / "clean.dylib"
    instrumented = tmp_path / "instrumented.dylib"
    command = ["clang", "-dynamiclib", str(source)]
    subprocess.run([*command, "-o", str(clean)], check=True)
    subprocess.run(
        [*command, "-fsanitize=address", "-o", str(instrumented)], check=True
    )

    verify_sanitizer_instrumentation([clean], expect_instrumented=False)
    verify_sanitizer_instrumentation([instrumented], expect_instrumented=True)
    with pytest.raises(RuntimeError, match="uninstrumented"):
        verify_sanitizer_instrumentation([instrumented], expect_instrumented=False)
