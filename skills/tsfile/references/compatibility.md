<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Version and Compatibility

Resolve the target version using the [source policy](source-policy.md).
Use public signatures and maintained examples from the same checkout as the
headers, JAR, or binding you will run. Snapshot artifacts must be installed or
available to the target project before depending on them. For source builds,
see “Required Checks Before Pushing” in the checkout's `AGENTS.md`.

For cross-language files, validate with the consumers that need to read them,
using representative null, time, text, date, and binary values. Use C++ or
Python to write ALP v1 FLOAT and DOUBLE series. Check that any Java readers
support ALP v1 decoding. Check the file's
[timestamp policy](properties-filters.md) if timestamps can repeat.

For the current v4 file version, time statistics use a leading unsigned-varint
`-1` marker followed by the actual count when first and last timestamps are
stored explicitly. Legacy aligned writes used sorted timestamps, so merging
statistics by timestamp or write order gives the same first and last values.
Java `Binary` and C++
`String` statistics encode null with a length of `-1`. New readers accept
legacy time statistics without the marker. Older readers do not understand
these new encodings. This compatibility change will be handled centrally in
TsFile v5.

## Troubleshooting Order

1. Confirm the library and file versions.
2. Reproduce with a maintained example from the same checkout.
3. Confirm the selected Tree/Table model and schema.
4. Check resource closure and native-library availability.
5. Reduce to a minimal file before attributing the failure to corruption.
