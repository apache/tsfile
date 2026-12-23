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

#include "source/uri_source.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <vector>

#include "cli/exit_codes.h"
#include "file/cached_random_access_read_file.h"
#include "file/local_random_access_read_file.h"
#include "file/s3_random_access_read_file.h"
#include "format/output_format.h"
#include "reader/tsfile_reader.h"
#include "utils/errno_define.h"

#if defined(TSFILE_ENABLE_S3)
#include <curl/curl.h>
#ifdef IN
#undef IN
#endif
#ifdef OUT
#undef OUT
#endif
#endif

namespace tsfile_cli {
namespace {

std::string ascii_lower(const std::string& s) {
    std::string out = s;
    for (size_t i = 0; i < out.size(); ++i) {
        out[i] =
            static_cast<char>(std::tolower(static_cast<unsigned char>(out[i])));
    }
    return out;
}

std::string uri_scheme(const std::string& path) {
    const size_t pos = path.find("://");
    if (pos == std::string::npos || pos == 0) {
        return std::string();
    }
    return ascii_lower(path.substr(0, pos));
}

std::string get_env_str(const char* name) {
    const char* val = std::getenv(name);
    return val != nullptr ? std::string(val) : std::string();
}

std::string first_non_empty(const std::string& a, const std::string& b,
                            const std::string& c = std::string(),
                            const std::string& d = std::string()) {
    if (!a.empty()) return a;
    if (!b.empty()) return b;
    if (!c.empty()) return c;
    return d;
}

#if defined(TSFILE_ENABLE_S3)

std::once_flag g_http_curl_once;

void http_curl_init() { curl_global_init(CURL_GLOBAL_DEFAULT); }

bool parse_nonneg_i64(const char* begin, const char* end, int64_t& out) {
    if (begin >= end || *begin < '0' || *begin > '9') {
        return false;
    }
    int64_t value = 0;
    const char* p = begin;
    while (p < end && *p >= '0' && *p <= '9') {
        const int digit = *p - '0';
        if (value > (std::numeric_limits<int64_t>::max() - digit) / 10) {
            return false;
        }
        value = value * 10 + digit;
        ++p;
    }
    if (p != end) {
        return false;
    }
    out = value;
    return true;
}

struct HttpTransferCtx {
    char* buffer = nullptr;
    int64_t skip = 0;
    int64_t want = 0;
    int64_t copied = 0;
    int64_t file_size = -1;
    int64_t offset = 0;
    CURL* handle = nullptr;
    long status = 0;
    int64_t content_length = -1;
    std::string etag;
    bool completed_prefix = false;
};

size_t http_write_cb(char* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* ctx = static_cast<HttpTransferCtx*>(userdata);
    const size_t total = size * nmemb;
    if (ctx->status == 0 &&
        curl_easy_getinfo(ctx->handle, CURLINFO_RESPONSE_CODE, &ctx->status) !=
            CURLE_OK) {
        return 0;
    }
    size_t start = 0;
    if (ctx->skip > 0 && ctx->status == 200) {
        const size_t skip = static_cast<size_t>(
            std::min<int64_t>(ctx->skip, static_cast<int64_t>(total)));
        ctx->skip -= static_cast<int64_t>(skip);
        start = skip;
    }
    if (start < total && ctx->buffer != nullptr) {
        const int64_t room = ctx->want - ctx->copied;
        const size_t available = total - start;
        const size_t take = static_cast<size_t>(
            std::min<int64_t>(static_cast<int64_t>(available), room));
        if (take > 0) {
            std::memcpy(ctx->buffer + ctx->copied, ptr + start, take);
            ctx->copied += static_cast<int64_t>(take);
        }
    }
    if (ctx->status == 200 && ctx->copied == ctx->want &&
        ctx->file_size >= 0 && ctx->want < ctx->file_size - ctx->offset) {
        ctx->completed_prefix = true;
        return 0;
    }
    return total;
}

size_t http_header_cb(char* buffer, size_t size, size_t nitems,
                      void* userdata) {
    auto* ctx = static_cast<HttpTransferCtx*>(userdata);
    const size_t len = size * nitems;
    if (len >= 5 && std::strncmp(buffer, "HTTP/", 5) == 0) {
        ctx->status = 0;
        ctx->content_length = -1;
        ctx->etag.clear();
        return len;
    }
    std::string line(buffer, len);
    while (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
        line.pop_back();
    }
    const size_t colon = line.find(':');
    if (colon != std::string::npos) {
        const std::string key = ascii_lower(line.substr(0, colon));
        size_t val_start = colon + 1;
        while (val_start < line.size() &&
               (line[val_start] == ' ' || line[val_start] == '\t')) {
            ++val_start;
        }
        const std::string val = line.substr(val_start);
        if (key == "content-length") {
            int64_t parsed = -1;
            if (parse_nonneg_i64(val.data(), val.data() + val.size(), parsed)) {
                ctx->content_length = parsed;
            }
        } else if (key == "etag") {
            ctx->etag = val;
        }
    }
    return len;
}

uint64_t fnv1a_u64(const std::string& value) {
    uint64_t hash = 14695981039346656037ULL;
    for (size_t i = 0; i < value.size(); ++i) {
        hash ^= static_cast<unsigned char>(value[i]);
        hash *= 1099511628211ULL;
    }
    return hash;
}

// Generic HTTP/HTTPS range-read backend for plain web servers and presigned
// URLs (does not require strong ETag or S3 bucket/key layout).
class HttpRandomAccessReadFile : public storage::RandomAccessReadFile {
   public:
    explicit HttpRandomAccessReadFile(const std::string& url)
        : url_(url), file_size_(0), fingerprint_(0), closed_(false) {
        std::call_once(g_http_curl_once, http_curl_init);
    }

    ~HttpRandomAccessReadFile() override { HttpRandomAccessReadFile::close(); }

    int open(std::string* error_message) {
        CURL* handle = acquire_handle();
        if (handle == nullptr) {
            if (error_message != nullptr) {
                *error_message = "failed to initialize libcurl handle";
            }
            return common::E_OOM;
        }
        HttpTransferCtx ctx;
        ctx.handle = handle;
        configure_handle(handle, &ctx, true, 0, 0);
        CURLcode code = curl_easy_perform(handle);
        if (code == CURLE_OK) {
            curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &ctx.status);
        }
        release_handle(handle);
        if (code != CURLE_OK) {
            if (error_message != nullptr) {
                *error_message = std::string("HTTP HEAD failed: ") +
                                 curl_easy_strerror(code);
            }
            return common::E_FILE_OPEN_ERR;
        }
        if (ctx.status < 200 || ctx.status >= 300) {
            if (error_message != nullptr) {
                *error_message =
                    "HTTP HEAD returned status " + std::to_string(ctx.status);
            }
            return common::E_FILE_OPEN_ERR;
        }
        if (ctx.content_length < 0) {
            if (error_message != nullptr) {
                *error_message =
                    "HTTP server did not provide Content-Length for " + url_;
            }
            return common::E_FILE_OPEN_ERR;
        }
        file_size_ = ctx.content_length;
        etag_ = ctx.etag;
        fingerprint_ = fnv1a_u64(url_ + "|" + etag_ + "|" +
                                 std::to_string(file_size_));
        return common::E_OK;
    }

    bool is_opened() const override { return !closed_.load(); }
    int64_t file_size() const override { return file_size_; }
    const std::string& file_path() const override { return url_; }

    int generation(uint64_t& size, uint64_t& fingerprint) const override {
        size = static_cast<uint64_t>(file_size_);
        fingerprint = fingerprint_;
        return common::E_OK;
    }

    int read(int64_t offset, char* buffer, int32_t size,
             int32_t& read_size) override {
        read_size = 0;
        if (closed_.load() || offset < 0 || size < 0) {
            return common::E_INVALID_ARG;
        }
        if (size == 0 || offset >= file_size_) {
            return common::E_OK;
        }
        const int32_t want = static_cast<int32_t>(
            std::min<int64_t>(size, file_size_ - offset));

        for (int attempt = 0; attempt < 3; ++attempt) {
            CURL* handle = acquire_handle();
            if (handle == nullptr) {
                return common::E_OOM;
            }
            HttpTransferCtx ctx;
            ctx.buffer = buffer;
            ctx.skip = offset;
            ctx.want = want;
            ctx.file_size = file_size_;
            ctx.offset = offset;
            ctx.handle = handle;
            configure_handle(handle, &ctx, false, offset, want);
            CURLcode code = curl_easy_perform(handle);
            if (code == CURLE_WRITE_ERROR && ctx.completed_prefix) {
                code = CURLE_OK;
            }
            if (code == CURLE_OK) {
                curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &ctx.status);
            }
            release_handle(handle);

            if (code == CURLE_OK && (ctx.status == 206 || ctx.status == 200) &&
                ctx.copied == want) {
                read_size = want;
                return common::E_OK;
            }
            if (ctx.status >= 400 && ctx.status < 500 && ctx.status != 408 &&
                ctx.status != 429) {
                break;
            }
        }
        return common::E_FILE_READ_ERR;
    }

    void close() override {
        bool expected = false;
        if (!closed_.compare_exchange_strong(expected, true)) {
            return;
        }
        std::vector<CURL*> handles;
        {
            std::lock_guard<std::mutex> lock(pool_mutex_);
            handles.swap(pool_);
        }
        for (size_t i = 0; i < handles.size(); ++i) {
            curl_easy_cleanup(handles[i]);
        }
    }

   private:
    CURL* acquire_handle() {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        if (!pool_.empty()) {
            CURL* h = pool_.back();
            pool_.pop_back();
            curl_easy_reset(h);
            return h;
        }
        return curl_easy_init();
    }

    void release_handle(CURL* handle) {
        if (handle == nullptr) return;
        std::lock_guard<std::mutex> lock(pool_mutex_);
        if (closed_.load() || pool_.size() >= 8) {
            curl_easy_cleanup(handle);
            return;
        }
        pool_.push_back(handle);
    }

    void configure_handle(CURL* handle, HttpTransferCtx* ctx, bool head_only,
                          int64_t offset, int32_t want) {
        curl_easy_setopt(handle, CURLOPT_URL, url_.c_str());
        curl_easy_setopt(handle, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(handle, CURLOPT_FOLLOWLOCATION, 1L);
        curl_easy_setopt(handle, CURLOPT_MAXREDIRS, 5L);
        curl_easy_setopt(handle, CURLOPT_CONNECTTIMEOUT_MS, 5000L);
        curl_easy_setopt(handle, CURLOPT_TIMEOUT_MS, 60000L);
        curl_easy_setopt(handle, CURLOPT_WRITEFUNCTION, http_write_cb);
        curl_easy_setopt(handle, CURLOPT_WRITEDATA, ctx);
        curl_easy_setopt(handle, CURLOPT_HEADERFUNCTION, http_header_cb);
        curl_easy_setopt(handle, CURLOPT_HEADERDATA, ctx);
        if (head_only) {
            curl_easy_setopt(handle, CURLOPT_NOBODY, 1L);
        } else {
            curl_easy_setopt(handle, CURLOPT_NOBODY, 0L);
            char range_buf[64];
            std::snprintf(range_buf, sizeof(range_buf), "%lld-%lld",
                          static_cast<long long>(offset),
                          static_cast<long long>(offset + want - 1));
            curl_easy_setopt(handle, CURLOPT_RANGE, range_buf);
        }
    }

    std::string url_;
    std::string etag_;
    int64_t file_size_;
    uint64_t fingerprint_;
    std::atomic<bool> closed_;
    std::mutex pool_mutex_;
    std::vector<CURL*> pool_;
};

#endif  // TSFILE_ENABLE_S3

}  // namespace

bool is_s3_uri(const std::string& path) {
    const std::string scheme = uri_scheme(path);
    return scheme == "s3" || scheme == "oss";
}

bool is_http_uri(const std::string& path) {
    const std::string scheme = uri_scheme(path);
    return scheme == "http" || scheme == "https";
}

bool is_remote_uri(const std::string& path) {
    return is_s3_uri(path) || is_http_uri(path);
}

bool parse_s3_uri(const std::string& uri, std::string& scheme,
                  std::string& bucket, std::string& key,
                  std::string* error_message) {
    const size_t sep = uri.find("://");
    if (sep == std::string::npos) {
        if (error_message != nullptr) {
            *error_message = "invalid object URI: " + uri;
        }
        return false;
    }
    scheme = ascii_lower(uri.substr(0, sep));
    if (scheme != "s3" && scheme != "oss") {
        if (error_message != nullptr) {
            *error_message = "expected s3:// or oss:// URI: " + uri;
        }
        return false;
    }
    const std::string rest = uri.substr(sep + 3);
    const size_t slash = rest.find('/');
    if (slash == std::string::npos || slash == 0 || slash + 1 >= rest.size()) {
        if (error_message != nullptr) {
            *error_message =
                "object URI must include bucket and key (e.g. "
                "s3://bucket/path/file.tsfile): " +
                uri;
        }
        return false;
    }
    bucket = rest.substr(0, slash);
    key = rest.substr(slash + 1);
    return true;
}

bool resolve_s3_options(const std::string& uri, const SourceOptions& opts,
                        storage::S3Options& out_options,
                        std::string* error_message) {
    std::string scheme;
    std::string bucket;
    std::string key;
    if (!parse_s3_uri(uri, scheme, bucket, key, error_message)) {
        return false;
    }

    const std::string region =
        first_non_empty(opts.s3_region, get_env_str("TSFILE_S3_REGION"),
                        get_env_str("AWS_REGION"),
                        get_env_str("AWS_DEFAULT_REGION"));
    std::string endpoint =
        first_non_empty(opts.s3_endpoint, get_env_str("TSFILE_S3_ENDPOINT"),
                        get_env_str("AWS_ENDPOINT_URL_S3"),
                        get_env_str("AWS_ENDPOINT_URL"));
    if (endpoint.empty() && !region.empty()) {
        if (scheme == "oss") {
            endpoint = "https://s3.oss-" + region + ".aliyuncs.com";
        } else {
            const bool is_cn = region.size() >= 3 && region.compare(0, 3, "cn-") == 0;
            endpoint = "https://s3." + region +
                       (is_cn ? ".amazonaws.com.cn" : ".amazonaws.com");
        }
    }
    if (endpoint.empty()) {
        if (error_message != nullptr) {
            *error_message =
                "S3 endpoint is required: pass --s3-endpoint, or set "
                "TSFILE_S3_ENDPOINT / AWS_ENDPOINT_URL_S3 / AWS_REGION";
        }
        return false;
    }

    const std::string access_key = get_env_str("AWS_ACCESS_KEY_ID");
    const std::string secret_key = get_env_str("AWS_SECRET_ACCESS_KEY");
    const std::string session_token = get_env_str("AWS_SESSION_TOKEN");
    if (access_key.empty() != secret_key.empty() ||
        (!session_token.empty() && access_key.empty())) {
        if (error_message != nullptr) {
            *error_message =
                "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set "
                "together";
        }
        return false;
    }

    out_options = storage::S3Options();
    out_options.endpoint = endpoint;
    out_options.bucket = bucket;
    out_options.key = key;
    out_options.region = region;
    out_options.access_key_id = access_key;
    out_options.secret_access_key = secret_key;
    out_options.session_token = session_token;
    if (opts.s3_path_style < 0) {
        out_options.path_style = (scheme != "oss");
    } else {
        out_options.path_style = (opts.s3_path_style != 0);
    }
    return true;
}

int open_read_file(const std::string& path_or_uri, const SourceOptions& opts,
                   std::unique_ptr<storage::RandomAccessReadFile>& out_file,
                   int64_t* out_file_size, std::ostream& err) {
    out_file.reset();
    if (out_file_size != nullptr) {
        *out_file_size = -1;
    }

    if (is_s3_uri(path_or_uri)) {
        if (!storage::s3_support_available()) {
            err << "Error: native S3/OSS support is not enabled in this build "
                   "(rebuild with libcurl available)\n";
            return kExitRuntime;
        }
        storage::S3Options s3_opts;
        std::string s3_err;
        if (!resolve_s3_options(path_or_uri, opts, s3_opts, &s3_err)) {
            err << "Error: " << s3_err << "\n";
            return kExitUsage;
        }
        std::unique_ptr<storage::RandomAccessReadFile> raw =
            storage::open_s3_read_file(s3_opts, &s3_err);
        if (!raw) {
            err << "Error: cannot open " << path_or_uri << ": "
                << (s3_err.empty() ? "S3 open failed" : s3_err) << "\n";
            return kExitFile;
        }
        storage::ReadCacheOptions cache_opts;
        cache_opts.block_size = opts.cache_block_size;
        cache_opts.capacity_bytes = opts.cache_capacity_bytes;
        cache_opts.max_readahead_blocks = opts.cache_max_readahead_blocks;
        cache_opts.prefetch_threads = opts.cache_prefetch_threads;
        out_file = storage::make_cached_read_file(std::move(raw), cache_opts);
        if (out_file_size != nullptr && out_file) {
            *out_file_size = out_file->file_size();
        }
        return kExitOk;
    }

    if (is_http_uri(path_or_uri)) {
#if defined(TSFILE_ENABLE_S3)
        std::unique_ptr<HttpRandomAccessReadFile> raw(
            new HttpRandomAccessReadFile(path_or_uri));
        std::string http_err;
        if (raw->open(&http_err) != common::E_OK) {
            err << "Error: cannot open " << path_or_uri << ": "
                << (http_err.empty() ? "HTTP open failed" : http_err) << "\n";
            return kExitFile;
        }
        storage::ReadCacheOptions cache_opts;
        cache_opts.block_size = opts.cache_block_size;
        cache_opts.capacity_bytes = opts.cache_capacity_bytes;
        cache_opts.max_readahead_blocks = opts.cache_max_readahead_blocks;
        cache_opts.prefetch_threads = opts.cache_prefetch_threads;
        out_file = storage::make_cached_read_file(
            std::unique_ptr<storage::RandomAccessReadFile>(raw.release()),
            cache_opts);
        if (out_file_size != nullptr && out_file) {
            *out_file_size = out_file->file_size();
        }
        return kExitOk;
#else
        err << "Error: HTTP/HTTPS range reads are not enabled in this build "
               "(rebuild with libcurl available)\n";
        return kExitRuntime;
#endif
    }

    std::unique_ptr<storage::LocalRandomAccessReadFile> local(
        new storage::LocalRandomAccessReadFile());
    const int open_ret = local->open(path_or_uri);
    if (open_ret != common::E_OK) {
        err << "Error: cannot open " << path_or_uri << ": "
            << error_code_message(open_ret) << " (code " << open_ret << ")\n";
        return kExitFile;
    }
    if (out_file_size != nullptr) {
        *out_file_size = local->file_size();
    }
    out_file.reset(local.release());
    return kExitOk;
}

int open_tsfile_reader(const std::string& path_or_uri,
                       const SourceOptions& opts, storage::TsFileReader& reader,
                       int64_t* out_file_size, std::ostream& err) {
    if (!is_remote_uri(path_or_uri)) {
        const int open_ret = reader.open(path_or_uri);
        if (open_ret != 0) {
            err << "Error: cannot open " << path_or_uri << ": "
                << error_code_message(open_ret) << " (code " << open_ret
                << ")\n";
            return kExitFile;
        }
        if (out_file_size != nullptr) {
            storage::LocalRandomAccessReadFile lf;
            if (lf.open(path_or_uri) == common::E_OK) {
                *out_file_size = lf.file_size();
                lf.close();
            } else {
                *out_file_size = -1;
            }
        }
        return kExitOk;
    }

    std::unique_ptr<storage::RandomAccessReadFile> source;
    int64_t size = -1;
    const int src_ret =
        open_read_file(path_or_uri, opts, source, &size, err);
    if (src_ret != kExitOk) {
        return src_ret;
    }
    const int open_ret = reader.open(std::move(source));
    if (open_ret != common::E_OK) {
        err << "Error: cannot open " << path_or_uri << ": "
            << error_code_message(open_ret) << " (code " << open_ret << ")\n";
        return kExitFile;
    }
    if (out_file_size != nullptr) {
        *out_file_size = size;
    }
    return kExitOk;
}

}  // namespace tsfile_cli
