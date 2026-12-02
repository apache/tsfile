# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Verify lossless reads at block and partial-page boundaries."""

from pathlib import Path
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory


def check_window_reads(executable, directory):
    source = directory / "source"
    page = directory / "page"
    window = directory / "window"
    # Include negative zero, infinities, a NaN payload and a subnormal.
    patterns = (0x80000000, 0x7F800000, 0xFF800000, 0x7FC00003, 1)
    for words in (
        [patterns[i % len(patterns)] for i in range(2051)],
        [(i * 2654435761) & 0xFFFFFFFF for i in range(2051)],
    ):
        data = struct.pack(f"<{len(words)}I", *words)
        source.write_bytes(data)
        subprocess.run([executable, "encode", source, page, "1024"], check=True)
        for start, count in ((0, 1), (1023, 2), (2047, 4)):
            subprocess.run(
                [executable, "sample", page, window, str(start), str(count), "range-hit"],
                check=True,
            )
            if window.read_bytes() != data[4 * start : 4 * (start + count)]:
                raise AssertionError(f"Window [{start}, {start + count}) differs")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check_window_reads(sys.argv[1], Path(directory))
