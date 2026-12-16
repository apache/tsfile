---
sidebar: false
toc: false
---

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

# 发行版本

| 版本 | 依赖引用 | 源代码 | SHA512 | ASC | 版本特性 | IoTDB 适配版本 |
| --- | --- | --- | --- | --- | --- | --- |
| 2.5.1 | [pom](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/2.5.1) | [源代码](https://www.apache.org/dyn/closer.lua/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip) | [sha512](https://downloads.apache.org/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip.sha512) | [asc](https://downloads.apache.org/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip.asc) | [Releases](https://github.com/apache/tsfile/releases/tag/v2.5.1) | IoTDB V2.x |
| 1.1.4 | [pom](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/1.1.4) | [源代码](https://www.apache.org/dyn/closer.lua/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip) | [sha512](https://downloads.apache.org/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip.sha512) | [asc](https://downloads.apache.org/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip.asc) | [Releases](https://github.com/apache/tsfile/releases/tag/v1.1.4) | IoTDB V1.x |

最新发布 **2.5.1**（2026-12-15） · [历史版本](https://github.com/apache/tsfile/releases) · [源码验签指南](https://www.apache.org/info/verification.html) · [TsFile 发布公钥](https://downloads.apache.org/tsfile/KEYS)

## 快速安装

<InstallOptions>
<template #default="{ packages, select, openCpp }">

::: tabs

@tab Java#java

<span v-if="isActive" :id="value" @vue:mounted="select(value)"></span>

在项目的 `pom.xml` 中添加以下 Maven 依赖。

```xml
<dependency>
  <groupId>org.apache.tsfile</groupId>
  <artifactId>tsfile</artifactId>
  <version>2.5.1</version>
</dependency>
```

[Maven Central](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/2.5.1) · [Java 示例](../UserGuide/latest/QuickStart/QuickStart.md#写入示例)

@tab Python#python

<span v-if="isActive" :id="value" @vue:mounted="select(value)"></span>

支持 Python 3.9–3.14。预编译的 wheel 已包含 C++ 运行库。

```bash:no-line-numbers
python -m pip install tsfile
```

[PyPI](https://pypi.org/project/tsfile/) · [Python 示例](../UserGuide/latest/QuickStart/QuickStart-PYTHON.md#写入示例)

@tab C/C++#cpp

<span v-if="isActive" :id="value" @vue:mounted="select(value)"></span>

<component :is="packages" :group="value" />

@tab Go#go

<span v-if="isActive" :id="value" @vue:mounted="select(value)"></span>

使用 Go 1.22+，安装 <a href="#cpp-packages" @click.prevent="openCpp">C/C++ 开发包</a>。按 [Go 快速上手](../UserGuide/latest/QuickStart/QuickStart-GO.md) 配置 cgo 后，在含有 `go.mod` 的项目目录中运行以下命令。

```bash:no-line-numbers
go get github.com/apache/tsfile/go@ac4183efe511
```

@tab CLI#cli

<span v-if="isActive" :id="value" @vue:mounted="select(value)"></span>

<component :is="packages" :group="value" />

:::

</template>

<template #native="{ group, method, option, linux, selectLinux }">

| 平台 | x86_64 | ARM64 | 安装方式 |
| --- | --- | --- | --- |
| Linux <select aria-label="Linux 发行版" :value="linux" @change="selectLinux($event.target.value)"><option value="ubuntu">Ubuntu</option><option value="alma">AlmaLinux</option><option value="other">其他</option></select> | <span v-show="linux === 'ubuntu'">[tar.gz][sdk-ubuntu22.04-amd64]</span><span v-show="linux === 'alma'">[tar.gz][sdk-almalinux9-x86_64]</span><span v-show="linux === 'other'">[tar.gz][sdk-manylinux_2_28-x86_64]</span> | <span v-show="linux === 'ubuntu'">[tar.gz][sdk-ubuntu22.04-arm64]</span><span v-show="linux === 'alma'">[tar.gz][sdk-almalinux9-aarch64]</span><span v-show="linux === 'other'">[tar.gz][sdk-manylinux_2_28-aarch64]</span> | <span v-show="linux === 'ubuntu'"><button v-bind="option('apt')">APT</button> · <button v-bind="option('ubuntu')">DEB</button></span><span v-show="linux === 'alma'"><button v-bind="option('rpm')">RPM</button></span><span v-show="linux === 'other'"><button v-bind="option('sdk')">Bash</button></span> |
| macOS 12+ | [tar.gz][sdk-macos12-x86_64] | [tar.gz][sdk-macos12-arm64] | <button v-bind="option('macos')">Bash</button> · <button v-bind="option('homebrew')">Homebrew</button> |
| Windows (MSVC) | [ZIP][zip-windows-msvc-x86_64] · [tar.gz][sdk-windows-msvc-x86_64] | [ZIP][zip-windows-msvc-arm64] · [tar.gz][sdk-windows-msvc-arm64] | <button v-bind="option('windows')">PowerShell</button> |

<div v-if="group === 'cli'" v-show="!method">

在解压目录中运行 `.\bin\tsfile-cli.exe --version`（Windows）或 `./bin/tsfile-cli --version`（Linux、macOS）。

</div>

<div :id="group + '-apt'" v-show="method === 'apt'">

**Ubuntu 22.04 / 24.04 · APT**

首次安装前添加 TsFile 软件源（需 `curl` 和 `ca-certificates`）

```bash:no-line-numbers
base=https://packages.apache.org/artifactory/tsfile-debian/pool/release/all
deb=apache-tsfile-apt-source_2.5.1-1_all.deb
sha=2c3211218f1b65a99c41912f2046af8c613c7d1b83d9457943722aab73f9b86e
curl -fsSLO "$base/$deb" &&
echo "$sha  $deb" | sha256sum -c - &&
sudo apt install "./$deb" && sudo apt update
```

<template v-if="group === 'cli'">

安装命令行工具

```bash:no-line-numbers
sudo apt install tsfile-tools
```

</template>
<template v-else>

安装开发包（自动安装运行库）

```bash:no-line-numbers
sudo apt install tsfile-dev
```

</template>

</div>

<div :id="group + '-ubuntu'" v-show="method === 'ubuntu'">

**Ubuntu 22.04 / 24.04 · DEB**

<template v-if="group === 'cli'">

在空目录中运行。脚本按系统架构下载、校验并安装运行库和命令行工具。

```bash:no-line-numbers
(
  set -e
  arch=$(dpkg --print-architecture)
  base=https://packages.apache.org/artifactory/tsfile-debian/pool/release
  suffix=2.5.1-1_$arch.deb
  for file in tsfile_$suffix tsfile-tools_$suffix; do
    url="$base/ubuntu22.04-$arch/$file"
    curl -fsSLO "$url"
    sha=$(curl -fsSL "$url.sha256")
    echo "$sha  $file" | sha256sum -c -
  done
  sudo apt install ./tsfile_$suffix ./tsfile-tools_$suffix
)
```

</template>
<template v-else>

在空目录中运行。脚本按系统架构下载、校验并安装运行库和开发包。

```bash:no-line-numbers
(
  set -e
  arch=$(dpkg --print-architecture)
  base=https://packages.apache.org/artifactory/tsfile-debian/pool/release
  suffix=2.5.1-1_$arch.deb
  for file in tsfile_$suffix tsfile-dev_$suffix; do
    url="$base/ubuntu22.04-$arch/$file"
    curl -fsSLO "$url"
    sha=$(curl -fsSL "$url.sha256")
    echo "$sha  $file" | sha256sum -c -
  done
  sudo apt install ./tsfile_$suffix ./tsfile-dev_$suffix
)
```

</template>

</div>

<div :id="group + '-rpm'" v-show="method === 'rpm'">

**AlmaLinux 9 · RPM**

首次安装前添加 TsFile 软件源

```bash:no-line-numbers
repo=https://packages.apache.org/artifactory/tsfile-rpm/release/el9/noarch
sudo dnf install "$repo/apache-tsfile-release-2.5.1-1.el9.noarch.rpm"
```

<template v-if="group === 'cli'">

安装命令行工具

```bash:no-line-numbers
sudo dnf install tsfile-tools
```

</template>
<template v-else>

安装开发包（自动安装运行库）

```bash:no-line-numbers
sudo dnf install tsfile-devel
```

仅安装运行库

```bash:no-line-numbers
sudo dnf install tsfile
```

</template>

</div>

<div :id="group + '-homebrew'" v-show="method === 'homebrew'">

**macOS (Homebrew)**

适用于 macOS 26（Apple Silicon）和 macOS 15（Intel）。

以下命令会在当前终端将 `TSFILE_HOME` 设为安装目录，并将 `$TSFILE_HOME/bin` 加入 `PATH`。

```bash:no-line-numbers
tap=local/tsfile251
base=https://packages.apache.org/artifactory/tsfile/homebrew/release
url=$base/versions/2.5.1/Formula/tsfile.rb
{ brew tap | grep -Fxq "$tap" || brew tap-new --no-git "$tap"; } &&
  formula="$(brew --repository "$tap")/Formula/tsfile.rb" &&
  curl -fsSL "$url" -o "$formula" &&
  sha=$(curl -fsSL "$url.sha256") &&
  printf '%s  %s\n' "$sha" "$formula" | shasum -a 256 -c - &&
  brew trust --formula "$tap/tsfile" &&
  brew install --force-bottle "$tap/tsfile" &&
  export TSFILE_HOME="$(brew --prefix "$tap/tsfile")" &&
  export PATH="$TSFILE_HOME/bin:$PATH"
```

<template v-if="group === 'cli'">

运行 `tsfile-cli --version` 查看版本。

</template>

<details>
<summary>在新终端中自动设置环境变量（可选）</summary>

使用 zsh 时，将以下两行添加到 `~/.zshrc`，然后打开新终端。

```bash:no-line-numbers
export TSFILE_HOME="$(brew --prefix)/opt/tsfile"
export PATH="$TSFILE_HOME/bin:$PATH"
```

</details>

</div>

<div :id="group + (method === 'macos' ? '-macos' : '-sdk')" v-show="method === 'sdk' || method === 'macos'">

<strong v-if="method === 'macos'">macOS 12+ · Bash</strong>
<strong v-else>其他 Linux 发行版（glibc 2.28+） · Bash</strong>

在空目录中运行。校验通过后，SDK 会解压到 `tsfile-sdk`。

<div v-show="method === 'macos'">

```bash:no-line-numbers
sdk=macos12-$(uname -m)
base=https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1
url="$base/$sdk/tsfile-sdk-$sdk-2.5.1.tar.gz"
curl -fsSL "$url" -o tsfile.tar.gz && sha=$(curl -fsSL "$url.sha256") &&
echo "$sha  tsfile.tar.gz" | shasum -a 256 -c - &&
mkdir tsfile-sdk && tar -xzf tsfile.tar.gz -C tsfile-sdk --strip-components=1
```

</div>

<div v-show="method === 'sdk'">

```bash:no-line-numbers
sdk=manylinux_2_28-$(uname -m)
base=https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1
url="$base/$sdk/tsfile-sdk-$sdk-2.5.1.tar.gz"
curl -fsSL "$url" -o tsfile.tar.gz && sha=$(curl -fsSL "$url.sha256") &&
echo "$sha  tsfile.tar.gz" | sha256sum -c - &&
mkdir tsfile-sdk && tar -xzf tsfile.tar.gz -C tsfile-sdk --strip-components=1
```

</div>

<template v-if="group === 'cli'">

运行 `./tsfile-sdk/bin/tsfile-cli --version` 查看版本。

</template>

</div>

<div :id="group + '-windows'" v-show="method === 'windows'">

**Windows (PowerShell)**

在空目录中运行。脚本自动选择架构，并在当前窗口设置 `TSFILE_HOME` 和 `PATH`。

```powershell:no-line-numbers
& {
  $ErrorActionPreference = 'Stop'
  $cpu = [Runtime.InteropServices.RuntimeInformation]::OSArchitecture
  $arch = @{ X64 = 'x86_64'; Arm64 = 'arm64' }["$cpu"]
  if (!$arch) { throw "Unsupported architecture: $cpu" }
  $name = "tsfile-2.5.1-windows-$arch"
  $base = 'https://packages.apache.org/artifactory/tsfile/windows/release'
  $url = "$base/versions/2.5.1/$name.zip"
  Invoke-WebRequest -UseBasicParsing $url -OutFile "$name.zip"
  $sha = (Invoke-RestMethod -UseBasicParsing "$url.sha256").Trim()
  if ((Get-FileHash "$name.zip").Hash -ne $sha) { throw 'SHA-256 mismatch' }
  Expand-Archive "$name.zip" -DestinationPath .
  $env:TSFILE_HOME = (Resolve-Path $name).Path
  $env:Path = "$env:TSFILE_HOME\bin;$env:Path"
}
```

<template v-if="group === 'cli'">

运行 `tsfile-cli --version` 查看版本。

</template>
<template v-else>

使用与 SDK 架构一致的 MSVC 和 CMake 3.15+（`Release`、`/MT`）。部署时，将 `bin\tsfile.dll` 与应用程序放在同一目录。

</template>

</div>

<template v-if="group === 'cli'">

[CLI 使用指南](../UserGuide/latest/Tools/Tsfile-CLI.md#快速开始)

</template>
<template v-else>

[C 示例](../UserGuide/latest/QuickStart/QuickStart-C.md#写入流程) · [C++ 示例](../UserGuide/latest/QuickStart/QuickStart-CPP.md#写入流程)

</template>

</template>

</InstallOptions>

[sdk-almalinux9-aarch64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/almalinux9-aarch64/tsfile-sdk-almalinux9-aarch64-2.5.1.tar.gz
[sdk-almalinux9-x86_64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/almalinux9-x86_64/tsfile-sdk-almalinux9-x86_64-2.5.1.tar.gz
[sdk-macos12-arm64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/macos12-arm64/tsfile-sdk-macos12-arm64-2.5.1.tar.gz
[sdk-macos12-x86_64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/macos12-x86_64/tsfile-sdk-macos12-x86_64-2.5.1.tar.gz
[sdk-manylinux_2_28-aarch64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/manylinux_2_28-aarch64/tsfile-sdk-manylinux_2_28-aarch64-2.5.1.tar.gz
[sdk-manylinux_2_28-x86_64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/manylinux_2_28-x86_64/tsfile-sdk-manylinux_2_28-x86_64-2.5.1.tar.gz
[sdk-ubuntu22.04-amd64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/ubuntu22.04-amd64/tsfile-sdk-ubuntu22.04-amd64-2.5.1.tar.gz
[sdk-ubuntu22.04-arm64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/ubuntu22.04-arm64/tsfile-sdk-ubuntu22.04-arm64-2.5.1.tar.gz
[sdk-windows-msvc-arm64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/windows-msvc-arm64/tsfile-sdk-windows-msvc-arm64-2.5.1.tar.gz
[sdk-windows-msvc-x86_64]: https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1/windows-msvc-x86_64/tsfile-sdk-windows-msvc-x86_64-2.5.1.tar.gz
[zip-windows-msvc-arm64]: https://packages.apache.org/artifactory/tsfile/windows/release/versions/2.5.1/tsfile-2.5.1-windows-arm64.zip
[zip-windows-msvc-x86_64]: https://packages.apache.org/artifactory/tsfile/windows/release/versions/2.5.1/tsfile-2.5.1-windows-x86_64.zip

<script setup>
import InstallOptions from '@source/.vuepress/components/InstallOptions'
import '@source/.vuepress/styles/download.scss'
</script>
