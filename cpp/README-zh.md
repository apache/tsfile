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

# TsFile C++ 文档

<p align="center">
  <img src="https://www.apache.org/logos/originals/tsfile.svg"
       alt="TsFile Logo"
       width="400"/>
</p>

## 简介

本目录包含 TsFile 的 C++ 实现版本。目前，C++ 版本支持 TsFile 的查询与写入功能，包括基于时间过滤的查询。

源代码位于 `./src` 目录。
C/C++ 示例代码位于 `./examples` 目录。
TsFile_cpp 的性能基准测试位于 `./bench_mark` 目录。

此外，在 `./src/cwrapper` 目录中提供了 C 函数封装接口，Python 工具依赖该封装。

---

## 如何贡献

我们使用 `clang-format` 来确保 C++ 代码遵循 `./clang-format` 文件中定义的一致规范（类似于 Google 风格）。

`mvn spotless:apply` 会使用 `clang-format v17.0.6` 来格式化 C++ 代码。在提交代码前，请先确认你环境里的 `clang-format` 版本与其一致，并且已经加入 `PATH`。

`clang-format v17.0.6` 安装方式如下：

- macOS

```bash
brew install llvm@17
ln -sf /opt/homebrew/opt/llvm@17/bin/clang-format /opt/homebrew/bin/clang-format
```

- Windows

```bash
choco install llvm --version 17.0.6 --force
```

安装完成后，可通过以下命令确认版本：

```bash
clang-format --version
```

如需格式化 C++ 代码，可执行：

```bash
mvn spotless:apply -P with-cpp
```

如果你需要临时跳过代码格式化检查，可以添加 `-Dspotless.skip=true`，例如：

```bash
mvn clean verify -P with-cpp -Dspotless.skip=true
```

欢迎提交任何 Bug 报告。
你可以创建一个以 `[CPP]` 开头的 Issue 来描述问题，例如：
https://github.com/apache/tsfile/issues/94

---

## 构建

### 环境要求

```bash
sudo apt-get update
sudo apt-get install -y cmake make g++ clang-format libuuid-dev
```

构建 tsfile：

```bash
bash build.sh
```

`build.sh` 默认只编译，不执行安装。如果需要安装到 CMake 的安装前缀目录，显式传入 `install` 参数：

```bash
bash build.sh install
```

如果你安装了 Maven 工具，也可以运行：

```bash
mvn clean verify -P with-cpp
```

`build.sh` 默认使用 Release，构建完成后可在 `./build/Release` 目录下找到生成的共享库文件。

C++ 查询和过滤器类型已升级到 ABI 版本 2。请使用空的构建目录重新构建，并使用配套的头文件和库重新编译客户端。
调用 `query.optimize()` 可原地优化查询。对于独立的 `Expression::Ptr`，请使用
`auto result = QueryExpression::optimize(std::move(tree), paths);`。即使返回空指针，调用也会接管表达式树的所有权。

`build.sh` 和 `./mvnw` 默认按 CPU 核数并行编译（`mvnw` 会导出 `CMAKE_BUILD_PARALLEL_LEVEL`）；直接使用 `mvn` 时默认 4 个并行任务。可用 `-j=N`（`build.sh`）、`-Dcmake.build.parallel.level=N`（Maven）或环境变量 `CMAKE_BUILD_PARALLEL_LEVEL` 调整并行度。

在向 GitHub 提交代码之前，请确保 `mvn` 编译通过。

---

### Windows 下 MinGW 编译问题

如果你在 Windows 下使用 MinGW 编译时遇到错误，可以尝试使用以下我们验证通过的版本：

- GCC 14.2.0（**POSIX** 线程） + LLVM/Clang/LLD/LLDB 18.1.8 + MinGW-w64 12.0.0 UCRT - release 1
- GCC 12.2.0 + LLVM/Clang/LLD/LLDB 16.0.0 + MinGW-w64 10.0.0（UCRT）- release 5
- GCC 12.2.0 + LLVM/Clang/LLD/LLDB 16.0.0 + MinGW-w64 10.0.0（MSVCRT）- release 5
- GCC 11.2.0 + MinGW-w64 10.0.0（MSVCRT）- release 1

---

## 配置交叉编译工具链

修改工具链文件 `cmake/ToolChain.cmake`，定义以下变量：

- `CMAKE_C_COMPILER`：指定 C 编译器路径。
- `CMAKE_CXX_COMPILER`：指定 C++ 编译器路径。
- `CMAKE_FIND_ROOT_PATH`：设置交叉编译环境的根路径（例如交叉编译工具链目录）。

在 `cpp/` 目录下执行以下命令创建构建目录并开始编译：

```bash
mkdir build && cd build
cmake .. -DToolChain=ON
make
```

---

## 并行写入

TsFile C++ 支持基于线程池的列级并行编码，适用于表模型写入路径（`write_table`）。启用后，时间列和所有值列使用预计算的 page 边界并行写入，同时保证各列 page 对齐封盘。

### 编译选项

并行写入通过 `ENABLE_THREADS` CMake 选项控制（默认开启）：

```bash
cmake .. -DENABLE_THREADS=ON   # 开启（默认）
cmake .. -DENABLE_THREADS=OFF  # 关闭——编译期剥离所有线程代码
```

### 运行时配置

```cpp
#include "common/global.h"

// 运行时开启或关闭并行写入 / 读取路径。这两个开关在每次写入时以及查询
// 打开迭代器时读取。
common::set_parallel_write_enabled(true);
common::set_parallel_read_enabled(true);

// 调整全局工作线程池（1..64）。库已初始化时立即生效；不得在 reader、
// writer 或 result set 正在使用时调用。
common::set_thread_count(4);
```

C API 提供相同的开关：`tsfile_set_parallel_read_enabled()`、
`tsfile_set_parallel_write_enabled()` 和 `tsfile_set_thread_count()`（以及对应的
getter）；Python 绑定提供 `set_parallel_read_enabled()`、
`set_parallel_write_enabled()` 和 `set_thread_count()`。

并行读写默认开启，线程池为 6 个线程。使用 `ENABLE_THREADS=OFF` 时，setter
只记录取值，并行路径在编译期被移除。

### 本地文件读取后端

`LocalRandomAccessReadFile` 是 `RandomAccessReadFile` 的本地文件实现，
对应的公开头文件为 `file/local_random_access_read_file.h`。

Reader 可以为本地文件选择内存映射 I/O 或传统的定位读取路径。配置会在
reader 打开文件时确定，因此修改配置不会影响已经打开的 reader。

```cpp
#include "common/global.h"

common::set_file_read_backend(common::FileReadBackend::PREAD);  // 默认值
common::set_file_read_backend(common::FileReadBackend::AUTO);   // 优先 mmap，失败时回退
common::set_file_read_backend(common::FileReadBackend::MMAP);   // 必须使用 mmap
```

C API 可通过 `tsfile_set_file_read_backend(TSFILE_READ_BACKEND_*)` 设置相同
选项。默认使用 `PREAD`，以保持历史读取行为不变。`AUTO` 会优先映射受支持
的普通文件，映射不可用时自动回退到 `pread`；`MMAP` 不回退：输入不受
支持时返回 `RET_NOT_SUPPORT`，映射失败时返回 `RET_FILE_MAP_ERR`。映射建立
成功后会关闭原始文件描述符，映射本身会保持有效直至 reader 关闭。映射
reader 打开期间不得修改或截断文件。

### 对象存储读取后端

当以 `ENABLE_S3=ON`（默认）构建且 configure 阶段找到 libcurl 7.42 或更新版本时，SDK 可以直接
从 S3 兼容对象存储（AWS S3、阿里云 OSS、MinIO 等）读取 TsFile，内部通过带
SigV4 签名的 HTTP Range 请求完成。可用 `s3_support_available()` 判断当前构建
是否包含该能力。打开对象时需要强 ETag，每次 Range GET 都会携带对应的
`If-Match`。对象被覆盖后，请重新打开 reader 以读取新版本。缓存容量同时计入驻留块、正在传输的数据和活跃读取持有的块。预算用尽时，新的缓存未命中会等待空间。

```cpp
#include "file/cached_random_access_read_file.h"
#include "file/s3_random_access_read_file.h"
#include "reader/tsfile_reader.h"

storage::S3Options options;
options.endpoint = "https://s3.oss-cn-beijing.aliyuncs.com";  // 或 AWS/MinIO
options.path_style = false;          // 阿里云 OSS 使用虚拟主机寻址
options.bucket = "bucket";
options.key = "path/example.tsfile";
options.access_key_id = "...";       // 两者都为空表示匿名访问
options.secret_access_key = "...";
options.region = "cn-beijing";       // 为空时从 endpoint 推导
std::string error;
std::unique_ptr<storage::RandomAccessReadFile> source =
    storage::open_s3_read_file(options, &error);

storage::ReadCacheOptions cache;
cache.prefetch_threads = 4;          // 后台按连续块组并发拉取
source = storage::make_cached_read_file(std::move(source), cache);

storage::TsFileReader reader;
reader.open(std::move(source));
```

每次范围读取都使用打开时取得的强 ETag。对于 HTTP 206，读取器会核对起止偏移和对象总大小。
若服务返回 HTTP 200，读取器跳过目标区间之前的字节，取得所需数据后即可结束传输。
使用 `ENABLE_THREADS=OFF` 构建时，预读同步执行。顺序预读按配置增长（最多额外 64 块），并受缓存容量和单次传输上限约束。
使用自定义端点或 S3 传输加速端点进行签名时，请显式指定存储桶所在区域。HTTP 408 和 429 可重试，其他 4xx 响应会立即结束该请求。

打开阶段的签名和 HTTP 错误通过 `error` 返回；`read()` 会按 `max_retries`
重试瞬时失败，重试耗尽后返回读取错误。块缓存层对远程源强烈建议启用；块大小、
缓存容量与预读量见 `ReadCacheOptions`。

---

## 使用 TsFile

你可以在 `./examples/cpp_examples` 目录下的 `demo_read.cpp` 和 `demo_write.cpp` 中查看读写数据的示例。

在 `./examples/c_examples` 目录下，还提供了使用 C 风格 API 在 C 环境中读写数据的示例。

在 `./examples` 目录下执行：

```bash
bash build.sh
```

即可在 `./examples/build/Debug` 目录下生成可执行文件（`build.sh` 默认使用 Debug；
如需 Release，请修改脚本中的 `build_type`）。

### 文件级 Properties

`TsFileWriter` 和 `TsFileTableWriter` 可以在 writer 打开期间新增或覆盖二进制
property。传入的数据会立即复制，调用 `flush()` 后仍可继续修改；文件关闭后不能修改。

```cpp
std::vector<uint8_t> value = {0x01, 0x00, 0xFF};
writer.add_tsfile_property("binary-property", value);

// nullptr 且长度为 0 表示 null；空 vector 表示非 null 的零长度值。
writer.add_tsfile_property("null-property", nullptr, 0);
writer.add_tsfile_property("empty-property", std::vector<uint8_t>());

storage::TsFileProperties properties = reader.get_tsfile_properties();
```

新文件会忽略 `encryptLevel`、`encryptType` 和 `encryptKey` 三个保留属性，
包括从旧文件复制的同名属性。C++ 写入器仅支持明文。将旧配置 `encrypt_flag_`
设为 true 时，写入器初始化会返回 `E_NOT_SUPPORT`，绑定已打开的恢复写入器时也会检查此配置。
`TsFileTreeWriter` 会在注册、写入、刷新和关闭时返回初始化错误。
`open()` 或 `init()` 失败后，尚未完成初始化的 `TsFileWriter` 调用 `flush()` 和
`close()` 会返回 `E_FILE_WRITE_ERR`，调用方可以重试初始化。

Property value 本身不保存数据类型。整数、浮点数或结构体应由应用使用明确、可跨语言的
字节编码进行转换。
