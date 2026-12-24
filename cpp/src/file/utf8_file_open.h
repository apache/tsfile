/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <fcntl.h>

#include <cerrno>
#include <climits>
#include <string>

#ifdef _WIN32
#include <io.h>
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace storage {
namespace file_internal {

#ifdef _WIN32
inline bool utf8_to_wide(const std::string& path, std::wstring& wide_path) {
    if (path.find('\0') != std::string::npos || path.size() > INT_MAX) {
        errno = EINVAL;
        return false;
    }
    if (path.empty()) {
        errno = ENOENT;
        return false;
    }
    const int size =
        MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path.data(),
                            static_cast<int>(path.size()), nullptr, 0);
    if (size <= 0) {
        errno = EINVAL;
        return false;
    }
    wide_path.resize(static_cast<size_t>(size));
    if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, path.data(),
                            static_cast<int>(path.size()), &wide_path[0],
                            size) != size) {
        errno = EINVAL;
        return false;
    }
    return true;
}
#endif

inline int open_utf8(const std::string& path, int flags, int mode = 0) {
#ifdef _WIN32
    std::wstring wide_path;
    if (!utf8_to_wide(path, wide_path)) {
        return -1;
    }
    // _wopen() drops a trailing separator, so "name/" would create a regular
    // file "name". POSIX open() rejects such a request; fail it with EISDIR, as
    // Linux does, whenever the open could create or modify the file.
    const wchar_t last = wide_path.back();
    if ((last == L'/' || last == L'\\') &&
        (flags & (_O_WRONLY | _O_RDWR | _O_CREAT | _O_TRUNC | _O_APPEND))) {
        errno = EISDIR;
        return -1;
    }
    return ::_wopen(wide_path.c_str(), flags, mode);
#else
    return ::open(path.c_str(), flags, mode);
#endif
}

}  // namespace file_internal
}  // namespace storage
