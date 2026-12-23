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

# tsfile-cli Ecosystem Integrations

Ready-to-use snippets for connecting `tsfile-cli` to terminal file managers,
search tools, and modern Arrow/SQL engines.

## 1. Terminal File Managers & Interactive Preview

### yazi

Merge [`yazi.toml`](./yazi.toml) into `~/.config/yazi/yazi.toml` (requires the
`piper` yazi plugin):

```toml
[[plugin.prepend_previewers]]
name = "*.tsfile"
run  = 'piper -- tsfile-cli preview "$1"'
```

### fzf

Browse a directory of `.tsfile` files with live sparkline & schema previews:

```bash
find ./data -name '*.tsfile' | fzf --preview 'tsfile-cli preview {}'
```

### ripgrep-all (`rga`)

Point `rga` at [`rga-tsfile-adapter.json`](./rga-tsfile-adapter.json) to search
across `.tsfile` schemas, devices, and sample rows:

```bash
rga --rga-config-file cpp/tools/integrations/rga-tsfile-adapter.json "temperature" ./data/
```

## 2. Arrow IPC Stream Pipelines (DuckDB / Polars / PyArrow)

Stream columnar Arrow RecordBatches directly from local files, directories/globs
(with automatic time-range pruning), or `s3://` / `http(s)://` remote objects:

```bash
# Pipe into DuckDB (zero intermediate CSV/disk staging)
tsfile-cli cat -t sensors --start 1700000000000 --field-filter temperature gt 30.0 \
  -f arrow-stream s3://my-bucket/lake/sensors.tsfile \
  | duckdb -c "SELECT site, avg(temperature), count(*) FROM read_arrow('/dev/stdin') GROUP BY 1"

# Pipe into Python Polars / PyArrow
tsfile-cli cat -t sensors -f arrow-stream './lake/**/*.tsfile' \
  | python3 -c "import sys, pyarrow.ipc as ipc; print(ipc.open_stream(sys.stdin.buffer).read_all())"
```
