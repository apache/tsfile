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

[English](./README.md) | [中文](./README-zh.md)
# TsFile Document
<p align="center">
  <img src="https://www.apache.org/logos/originals/tsfile.svg"
       alt="TsFile Logo"
       width="400"/>
</p>

<p align="center">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="Apache License 2.0"/></a>
  <a href="https://tsfile.apache.org/zh/"><img src="https://img.shields.io/badge/docs-latest-blue.svg" alt="官方文档"/></a>
  <a href="https://central.sonatype.com/artifact/org.apache.tsfile/tsfile-parent"><img src="https://img.shields.io/maven-central/v/org.apache.tsfile/tsfile-parent.svg" alt="Maven Central"/></a>
  <a href="https://pypi.org/project/tsfile"><img src="https://img.shields.io/pypi/v/tsfile.svg" alt="PyPI"/></a>
  <a href="https://tsfile.apache.org/Download/"><img src="https://img.shields.io/badge/C%2FC%2B%2B-download-blue.svg" alt="C/C++ 二进制包下载"/></a>
  <br/>
  <a href="https://github.com/apache/tsfile/actions/workflows/compatibility-test.yml"><img src="https://github.com/apache/tsfile/actions/workflows/compatibility-test.yml/badge.svg?branch=develop&amp;event=push" alt="Java 与 C++ 兼容性测试"/></a>
  <a href="https://app.codecov.io/github/apache/tsfile"><img src="https://img.shields.io/codecov/c/github/apache/tsfile/develop?label=coverage" alt="整体覆盖率"/></a>
  <a href="https://app.codecov.io/github/apache/tsfile/tree/develop/java"><img src="https://img.shields.io/codecov/c/github/apache/tsfile/develop?flag=java&amp;label=Java" alt="Java 覆盖率"/></a>
  <a href="https://app.codecov.io/github/apache/tsfile/tree/develop/cpp"><img src="https://img.shields.io/codecov/c/github/apache/tsfile/develop?flag=cpp&amp;label=C%2B%2B" alt="C++ 覆盖率"/></a>
  <a href="https://app.codecov.io/github/apache/tsfile/tree/develop/python/tsfile"><img src="https://img.shields.io/codecov/c/github/apache/tsfile/develop?flag=python&amp;label=Python" alt="Python 覆盖率"/></a>
  <a href="https://app.codecov.io/github/apache/tsfile/tree/develop/go/tsfile"><img src="https://img.shields.io/codecov/c/github/apache/tsfile/develop?flag=go&amp;label=Go" alt="Go 覆盖率"/></a>
</p>

## 简介

TsFile是一种为时间序列数据设计的列式存储文件格式，它支持高效压缩、高读写吞吐量，并且兼容多种框架，如Spark和Flink。TsFile很容易集成到物联网大数据处理框架中。

时序数据即时间序列数据，是指带时间标签（按照时间的顺序变化，即时间序列化）的数据，其来源多元、数据量庞大，可广泛应用于物联网、智能制造、金融分析等领域。在数据驱动的当下，时序数据的重要性不言而喻。

尽管时序数据如此普遍且重要，但长期以来，时序数据的管理都缺乏标准化的文件格式。TsFile 的出现为用户管理时序数据提供了统一的文件格式。

[点击查看更多](https://www.timecho.com/archives/tian-bu-shi-chang-kong-bai-apache-tsfile-ru-he-chong-xin-ding-yi-shi-xu-shu-ju-guan-li)


## TsFile 特性

TsFile 通过自研实现了时序数据高效率管理、高灵活传输，并支持多类软件深度集成。其特性包括：

- 时序模型：专门为物联网设计的数据模型，每个时间序列与特定设备相关联，所有设备通过分层结构相互连接；

- 跨语言独立使用：可以使用多种语言的 SDK 直接读写 TsFile，使得一些轻量级的数据读写场景成为可能。

- 高效写入和压缩：为时间序列量身定制的列式存储格式，将数据按设备进行组织，并保证每个序列的数据连续存储，最小化存储空间。相比 CSV，压缩比可提升 90% 以上。

- 高查询性能：通过设备、物理量和时间维度索引，TsFile 实现了基于特定时间范围的时序数据快速过滤和查询。相比通用文件格式，查询吞吐可提升 2-10 倍。

- 开放集成：TsFile 是时序数据库 IoTDB 的底层存储文件格式，可与 IoTDB 形成可插拔的存算分离架构。TsFile 支持与 Spark、Flink 等大数据软件建立无缝生态集成，从而确保跨不同数据处理环境的兼容性和互操作性，实现时序数据跨生态深度分析。

## TsFile 基本概念

TsFile 可管理多个设备的时序数据。每个设备可具有不同的物理量。

每个设备的每个物理量对应一条时间序列。

TsFile 数据模型（Schema）定义了所有设备物理量的集合，如下表所示（m1 ~ m5）

| Time | deviceId | m1 | m2 | m3 | m4 | m5 |
|------|----------|----|----|----|----|----|
| 1    | device1  | 1  | 2  | 3  |    |    |
| 2    | device1  | 1  | 2  | 3  |    |    |
| 3    | device2  | 1  |    | 3  | 4  | 5  |
| 4    | device2  | 1  |    | 3  | 4  | 5  |
| 5    | device3  | 1  | 2  | 3  | 4  | 5  |

其中 Time 和 deviceId 为内置字段，无需定义，可直接写入。

## TsFile 设计原理

### 文件结构

下为 Apache TsFile 的文件结构。

- Page：一段连续的时序数据，存储的基本单元，按时间升序排序，时间戳和值各有单独的列进行存储。

- Chunk：由同一序列的多个连续的 Page 组成，一个文件同一个序列可以存储多个 Chunk。

- ChunkGroup：由一个设备的一至多个 Chunk 组成，多个 Chunk 可共享一列时间存储（多值模型）。

- Index：TsFile 末尾的元数据文件包含序列内部时间维度的索引和序列间的索引信息。

![TsFile 文件结构](https://alioss.timecho.com/docs/img/tsfile.jpeg)

### 编码和压缩

需要逐位保留整数或浮点值时，可参考[无损数值编码支持矩阵](docs/numeric-encodings.md)。
其中列出了 18 种可选编码适用的数据类型、读写兼容性和使用方法。写入前请确认所有读取端均支持所选编码。

TsFile 通过采用二阶差分编码（TS_2DIFF）、游程编码（RLE）、GORILLA、CHIMP、SPRINTZ、RLBE、字典编码（DICTIONARY）等先进的编码技术，以及 LZ4（默认）、Zstandard、Snappy、GZIP、LZMA2 等压缩算法，优化时序数据的存储和访问，并支持对时间戳列和数据值列进行单独编码，以实现更好的数据处理效能。

其独特之处在于编码算法专为时序数据特性设计，聚焦在时间属性和数据之间的相关性。

TsFile、CSV 和 Parquet 三种文件格式的比较

| 维度    | TsFile | CSV | Parquet |
|---------|--------|-----|---------|
| 数据模型 | 物联网时序  | 无   | 嵌套     |
| 写入模式 | 批, 行     | 行   | 行       |
| 压缩    | 有         | 无   | 有       |
| 读取模式 | 查询, 扫描  | 扫描 | 查询     |
| 序列索引 | 有         | 无   | 无       |
| 时间索引 | 有         | 无   | 无       |

基于对时序数据应用需求的深刻理解，TsFile 有助于实现时序数据高压缩比和实时访问速度，并为企业进一步构建高效、可扩展、灵活的数据分析平台提供底层文件技术支撑。

| 数据类型    | 推荐编码       | 推荐压缩算法 |
|---------|------------|--------|
| BOOLEAN | RLE        | LZ4    |
| INT32   | TS_2DIFF   | LZ4    |
| DATE    | TS_2DIFF   | LZ4    |
| INT64   | TS_2DIFF   | LZ4    |
| TIMESTAMP | TS_2DIFF | LZ4    |
| FLOAT   | GORILLA    | LZ4    |
| DOUBLE  | GORILLA    | LZ4    |
| TEXT    | PLAIN      | LZ4    |
| STRING  | PLAIN      | LZ4    |
| BLOB    | PLAIN      | LZ4    |

完整的编码与压缩支持矩阵参见[文档](https://iotdb.apache.org/zh/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html)

## 开发和使用 TsFile

[Java](./java/tsfile/README-zh.md)

[C++](./cpp/README-zh.md)

[Python](./python/README-zh.md)

## 命令行工具（tsfile-cli）

Apache TsFile 提供了命令行工具 `tsfile-cli`，这是一个单文件、对管道友好的工具，可直接在
shell 中查看**并**导入 `.tsfile` 文件。`ls`、`meta`、`schema`、`stats`、`count`、`sketch`、
`head`、`cat` 等命令将数据行输出到 stdout、诊断信息输出到 stderr，因此可与 `awk`、`jq`、
`sort` 等工具组合使用；`export` 可将数据行或文件导出，`write` 命令则将 CSV 导入为新的
`.tsfile`。支持的输出格式：`table`（默认）、`ndjson`、`csv`。

### 命令

| 命令 | 作用 |
|---|---|
| `ls`     | 以 `model, object` 行的形式列出文件中的表（表模型）或设备（树模型） |
| `meta`   | 文件概览：文件大小、格式版本、数据模型 |
| `schema` | 每条序列的数据类型、编码、压缩方式 |
| `stats`  | FIELD 统计信息：行数、空值数、时间范围、最小 / 最大值、首 / 末值、求和 |
| `count`  | 对象 / 列计数——不生成汇总行 |
| `sketch` | 输出物理文件结构（chunk group、chunk、page），可用 `-o` 写入文件 |
| `head`   | 输出前 N 行（默认 10，可用 `-n` 调整） |
| `cat`    | 输出所有匹配的行 |
| `export` | 用 `-o` 导出单个对象，或用 `--output-dir` 导出多个对象（`--type` 指定格式） |
| `write`  | 将 CSV 导入为新的表模型 `.tsfile` |

`ls`、`schema`、`meta` 用于只读元数据的发现；统计信息不可用时 `stats` 会扫描数据，
表模型的 `count` 会扫描行。`head`、`cat`、`export` 和 `sketch` 则读取实际数据或文件布局。

### 示例

```bash
tsfile-cli ls data.tsfile                          # 列出表 / 设备
tsfile-cli meta data.tsfile                        # 文件概览（模型、数量、时间范围、大小）
tsfile-cli head -n 20 data.tsfile                  # 前 20 行
tsfile-cli cat -m temp -m humidity -f csv data.tsfile # 以 CSV 流式输出指定列

# 将 CSV 导入为新的表模型 .tsfile
printf 'time,id1,s1\n0,dev,0\n1,dev,10\n' \
  | tsfile-cli write --table t1 --tag id1 STRING --field s1 INT64 \
      --stdin -o out.tsfile
```

### 构建

> **平台支持。** 目前 `tsfile-cli` 仅支持在 **Linux 和 macOS** 上从源码编译。后续我们会单独
> 发布该工具的预编译版本。

`tsfile-cli` 随 C++ 模块一起构建，因此在仓库根目录用 Maven 编译 C++ 模块时，它会一并包含在产物中：

```bash
./mvnw clean package -P with-cpp
```

生成的可执行文件位于 `cpp/target/build/bin/tsfile-cli`，它所依赖的共享库 `libtsfile` 位于
`cpp/target/build/lib/`（Linux 为 `libtsfile.so`，macOS 为 `libtsfile.dylib`）。`tsfile-cli`
在运行时会加载 `libtsfile`，因此使用时需要让动态链接器能找到该库 —— 可以把它保留在
`cpp/target/build/lib` 下并将该目录加入库搜索路径，或把 `libtsfile` 复制到可执行文件旁边（或系统库目录）：

```bash
# Linux
export LD_LIBRARY_PATH=cpp/target/build/lib:$LD_LIBRARY_PATH
# macOS
export DYLD_LIBRARY_PATH=cpp/target/build/lib:$DYLD_LIBRARY_PATH

cpp/target/build/bin/tsfile-cli --version
cpp/target/build/bin/tsfile-cli --help
```

完整的命令与选项说明见 [`cpp/tools/README.md`](./cpp/tools/README.md)。
