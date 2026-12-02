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

# Training-window sampling over TsFile

The sampler draws training windows from aligned FLOAT series. Within each
source, the Java reader maps a random row rank to a file-local series ordinal using
cumulative lengths. It locates the pages for each window, reads them in file-offset
order and restores the sampled batch order. Overlapping I/O ranges can share a read.

## Sample a batch

Build the Java reader from the repository root with JDK 17 or later. Use the
TsFile Python package built from the same checkout.
Install PyTorch only when using the optional training adapter.

```sh
./mvnw -Pwith-java -pl java/tsfile -am install -DskipTests
./mvnw -f java/tsfile/pom.xml dependency:copy-dependencies -DincludeScope=runtime
export TSFILE_CLASSPATH="$PWD/java/tsfile/target/tsfile-2.5.1-SNAPSHOT.jar:$PWD/java/tsfile/target/dependency/*"
export OUT="$(mktemp -d)"
java -cp "$TSFILE_CLASSPATH" java/examples/src/main/java/org/apache/tsfile/v4/SamplingDataExample.java "$OUT/example.tsfile"
printf '[{"path":".","probability":1}]\n' > "$OUT/sources.json"
```

On Windows, separate classpath entries with a semicolon.
Run the following Python example in the same shell. Each source entry names a
directory relative to the configuration file. Set `probability` on every entry
to specify the mixture directly, or set `weight` to weight by series count.
The default read order sorts and coalesces requests. The same sampler also accepts
`order="random"` and `order="sequential"` (sorted requests without merging).

```python
import os
from pathlib import Path
import numpy as np
from tsfile.dataset.sampling.sampler import DirectorySampler

sampler = DirectorySampler(Path(os.environ["OUT"]) / "sources.json")
try:
    batch = sampler.batch(np.random.default_rng(42), 8)
    inputs, targets, loss_mask, target_mask = batch[0][0]
finally:
    sampler.close()
```

For training with PyTorch, `tsfile.dataset.sampling.training.IndexFreeBatches` yields assembled
batches and can be passed to `DataLoader` with `batch_size=None`.

## Read a window from a compressed page

Fast Page Predict is a separate C++ implementation of the paper's experimental
FLOAT32 value-page layout. It uses a block-offset table to locate the requested
values. The Java sampler above reads standard TsFile pages. To encode and sample a
standalone research page, build with CMake 3.18+, a C++20 compiler and Zstandard.

```sh
cmake -S cpp/src/encoding/fast_page -B build/codec -DCMAKE_BUILD_TYPE=Release
cmake --build build/codec
python -c 'import numpy as np; np.arange(4096, dtype="<f4").tofile("values.f32")'
build/codec/fast-page encode values.f32 page.fpp 1024
build/codec/fast-page sample page.fpp window.f32 600 1600 range-hit
```

The TsFile C++ build also exposes these targets with `-DBUILD_FAST_PAGE=ON`.
On POSIX systems, `fast-page-ranges` reads multiple window pieces directly from a
file descriptor using page offsets and lengths supplied by the caller. Its interface
is in [page_ranges.hpp](../../../cpp/src/encoding/fast_page/page_ranges.hpp). The batch reader uses 1,024-value blocks
and supports dense pages of up to 4,096 FLOAT values. The standalone page tool also
supports other block widths. Configure with `-DFAST_PAGE_AVX2=ON` on an AVX2 host
to enable vectorized decoding.
