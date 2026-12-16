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

# Releases

| Version | Maven | Source | SHA512 | ASC | Release notes | IoTDB |
| --- | --- | --- | --- | --- | --- | --- |
| 2.5.1 | [pom](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/2.5.1) | [Source](https://www.apache.org/dyn/closer.lua/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip) | [sha512](https://downloads.apache.org/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip.sha512) | [asc](https://downloads.apache.org/tsfile/2.5.1/apache-tsfile-2.5.1-source-release.zip.asc) | [Releases](https://github.com/apache/tsfile/releases/tag/v2.5.1) | IoTDB V2.x |
| 1.1.4 | [pom](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/1.1.4) | [Source](https://www.apache.org/dyn/closer.lua/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip) | [sha512](https://downloads.apache.org/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip.sha512) | [asc](https://downloads.apache.org/tsfile/1.1.4/apache-tsfile-1.1.4-source-release.zip.asc) | [Releases](https://github.com/apache/tsfile/releases/tag/v1.1.4) | IoTDB V1.x |

Latest release **2.5.1** (Dec 15, 2026) · [GitHub Releases](https://github.com/apache/tsfile/releases) · [Verify source archives](https://www.apache.org/info/verification.html) · [Signing keys](https://downloads.apache.org/tsfile/KEYS)

## Quick install

::: tabs

@tab Java

Add this Maven dependency to your project’s `pom.xml`.

```xml
<dependency>
  <groupId>org.apache.tsfile</groupId>
  <artifactId>tsfile</artifactId>
  <version>2.5.1</version>
</dependency>
```

[Maven Central](https://central.sonatype.com/artifact/org.apache.tsfile/tsfile/2.5.1) · [Java example](../UserGuide/latest/QuickStart/QuickStart.md#writing-process)

@tab Python

For Python 3.9–3.14, the prebuilt wheels include the C++ runtime.

```bash:no-line-numbers
python -m pip install tsfile
```

[PyPI](https://pypi.org/project/tsfile/) · [Python example](../UserGuide/latest/QuickStart/QuickStart-PYTHON.md#writing-process)

@tab C/C++

On Ubuntu 22.04 or 24.04, [add the APT repository](#ubuntu-22-04-24-04-apt) first.

```bash:no-line-numbers
sudo apt install tsfile-dev
```

On AlmaLinux 9, [add the RPM repository](#almalinux-9-rpm) first.

```bash:no-line-numbers
sudo dnf install tsfile-devel
```

Installing the development package also installs the runtime.

[macOS](#macos-12-bash) · [Windows](#windows-powershell) · [Other installation methods](#c-c-sdk-cli)

[C example](../UserGuide/latest/QuickStart/QuickStart-C.md#writing-process) · [C++ example](../UserGuide/latest/QuickStart/QuickStart-CPP.md#writing-process)

@tab Go

Use Go 1.22+ and the [C/C++ development package](#c-c-sdk-cli). Configure cgo as shown in the [Go quick start](../UserGuide/latest/QuickStart/QuickStart-GO.md), then run this command in your project directory containing `go.mod`.

```bash:no-line-numbers
go get github.com/apache/tsfile/go@ac4183efe511
```

@tab CLI

On Ubuntu 22.04 or 24.04, [add the APT repository](#ubuntu-22-04-24-04-apt) first.

```bash:no-line-numbers
sudo apt install tsfile-tools
```

On AlmaLinux 9, [add the RPM repository](#almalinux-9-rpm) first.

```bash:no-line-numbers
sudo dnf install tsfile-tools
```

Run `tsfile-cli --version` to check the version.

[macOS](#macos-12-bash) · [Windows](#windows-powershell) · [Other installation methods](#c-c-sdk-cli)

[CLI guide](../UserGuide/latest/Tools/Tsfile-CLI.md#quick-start)

:::

<a id="cpp-checksums"></a><a id="cli-checksums"></a>
<a id="cpp-packages"></a><a id="cli-packages"></a>

## C/C++ SDK & CLI

| Platform | x86_64 | ARM64 | Install |
| --- | --- | --- | --- |
| Ubuntu 22.04 / 24.04 | [tar.gz][sdk-ubuntu22.04-amd64] | [tar.gz][sdk-ubuntu22.04-arm64] | [APT](#ubuntu-22-04-24-04-apt) · [DEB](#ubuntu-22-04-24-04-deb) |
| AlmaLinux 9 | [tar.gz][sdk-almalinux9-x86_64] | [tar.gz][sdk-almalinux9-aarch64] | [RPM](#almalinux-9-rpm) |
| Other Linux (glibc 2.28+) | [tar.gz][sdk-manylinux_2_28-x86_64] | [tar.gz][sdk-manylinux_2_28-aarch64] | [Bash](#linux-glibc-2-28) |
| macOS 12+ | [tar.gz][sdk-macos12-x86_64] | [tar.gz][sdk-macos12-arm64] | [Bash](#macos-12-bash) · [Homebrew](#macos-homebrew) |
| Windows (MSVC) | [ZIP][zip-windows-msvc-x86_64] · [tar.gz][sdk-windows-msvc-x86_64] | [ZIP][zip-windows-msvc-arm64] · [tar.gz][sdk-windows-msvc-arm64] | [PowerShell](#windows-powershell) |

For manual downloads, append `.sha256` to the download URL to get the SHA-256 checksum.

<a id="cpp-apt"></a><a id="cli-apt"></a>

### Ubuntu 22.04 / 24.04 (APT)

Add the TsFile repository before the first install. This requires `curl` and `ca-certificates`.

```bash:no-line-numbers
base=https://packages.apache.org/artifactory/tsfile-debian/pool/release/all
deb=apache-tsfile-apt-source_2.5.1-1_all.deb
sha=2c3211218f1b65a99c41912f2046af8c613c7d1b83d9457943722aab73f9b86e
curl -fsSLO "$base/$deb" &&
echo "$sha  $deb" | sha256sum -c - &&
sudo apt install "./$deb" && sudo apt update
```

- Development package `sudo apt install tsfile-dev`
- CLI `sudo apt install tsfile-tools`

<a id="cpp-rpm"></a><a id="cli-rpm"></a>

### AlmaLinux 9 (RPM)

Add the TsFile repository before the first install.

```bash:no-line-numbers
repo=https://packages.apache.org/artifactory/tsfile-rpm/release/el9/noarch
sudo dnf install "$repo/apache-tsfile-release-2.5.1-1.el9.noarch.rpm"
```

- Development package `sudo dnf install tsfile-devel`
- CLI `sudo dnf install tsfile-tools`

Install the runtime only

```bash:no-line-numbers
sudo dnf install tsfile
```

<a id="cpp-macos"></a><a id="cli-macos"></a>

### macOS 12+ (Bash)

Run in an empty directory. The script verifies the SDK and extracts it to `tsfile-sdk`.

```bash:no-line-numbers
sdk=macos12-$(uname -m)
base=https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1
url="$base/$sdk/tsfile-sdk-$sdk-2.5.1.tar.gz"
curl -fsSL "$url" -o tsfile.tar.gz && sha=$(curl -fsSL "$url.sha256") &&
echo "$sha  tsfile.tar.gz" | shasum -a 256 -c - &&
mkdir tsfile-sdk && tar -xzf tsfile.tar.gz -C tsfile-sdk --strip-components=1
```

<a id="cpp-homebrew"></a><a id="cli-homebrew"></a>

### macOS (Homebrew)

For macOS 26 on Apple Silicon or macOS 15 on Intel.

These commands set `TSFILE_HOME` to the installation directory and add `$TSFILE_HOME/bin` to `PATH` for the current shell.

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

<details>
<summary>Set environment variables for new terminals (optional)</summary>

For zsh, add these lines to `~/.zshrc`, then open a new terminal.

```bash:no-line-numbers
export TSFILE_HOME="$(brew --prefix)/opt/tsfile"
export PATH="$TSFILE_HOME/bin:$PATH"
```

</details>

<a id="cpp-windows"></a><a id="cli-windows"></a>

### Windows (PowerShell)

Run in an empty directory. The script detects your architecture and sets `TSFILE_HOME` and `PATH` for the current session.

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

Use MSVC for the SDK architecture and CMake 3.15+ with `Release` and `/MT`. When deploying your application, place `bin\tsfile.dll` next to the executable.

<a id="cpp-sdk"></a><a id="cli-sdk"></a>

### Linux (glibc 2.28+)

Run in an empty directory. The script verifies the SDK and extracts it to `tsfile-sdk`.

```bash:no-line-numbers
sdk=manylinux_2_28-$(uname -m)
base=https://packages.apache.org/artifactory/tsfile/sdk/release/versions/2.5.1
url="$base/$sdk/tsfile-sdk-$sdk-2.5.1.tar.gz"
curl -fsSL "$url" -o tsfile.tar.gz && sha=$(curl -fsSL "$url.sha256") &&
echo "$sha  tsfile.tar.gz" | sha256sum -c - &&
mkdir tsfile-sdk && tar -xzf tsfile.tar.gz -C tsfile-sdk --strip-components=1
```

<a id="cpp-ubuntu"></a><a id="cli-ubuntu"></a>

### Ubuntu 22.04 / 24.04 (DEB)

Run the script for your package in an empty directory to download and verify the files for your architecture.

**C/C++ development package and runtime**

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

**CLI and runtime**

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
