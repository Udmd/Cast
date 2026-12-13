// 基于 WFHttpServer 的静态文件 Server，托管 web/dist（前端 pnpm build 产物），带 SPA 回退。

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <string>

#include "logging.h"
#include "net/http_server_lite.h"
#include "wf_runtime.h"

using zvcast::net::HttpMethod;
using zvcast::net::HttpServerLite;
using zvcast::net::RequestContextPtr;
using zvcast::net::finish_http;

namespace {

enum class ArgsParseResult { kOk, kHelp, kError };

void PrintUsage(const char* prog) {
    std::fprintf(stderr,
                 "用法: %s [--port <端口>] [--doc-root <目录>] "
                 "[port] [doc_root]\n"
                 "  -p, --port       指定 HTTP 监听端口 (默认 9001)\n"
                 "  -d, --doc-root   指定静态文件目录 (默认 ./web/dist)\n",
                 prog);
}

bool ParsePortValue(const std::string& value, uint16_t* port) {
    char* end = nullptr;
    long parsed = std::strtol(value.c_str(), &end, 10);
    if (end == value.c_str() || *end != '\0' || parsed < 0 || parsed > 65535) {
        return false;
    }
    *port = static_cast<uint16_t>(parsed);
    return true;
}

ArgsParseResult ParseArgs(int argc, char* argv[], uint16_t* port,
                          std::string* doc_root) {
    bool port_set = false;
    bool doc_root_set = false;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "-p" || arg == "--port") {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s 需要一个端口参数\n", arg.c_str());
                return ArgsParseResult::kError;
            }
            if (!ParsePortValue(argv[++i], port)) {
                std::fprintf(stderr, "非法端口号: %s\n", argv[i]);
                return ArgsParseResult::kError;
            }
            port_set = true;
        } else if (arg == "-d" || arg == "--doc-root") {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s 需要一个目录参数\n", arg.c_str());
                return ArgsParseResult::kError;
            }
            *doc_root = argv[++i];
            doc_root_set = true;
        } else if (arg == "-h" || arg == "--help") {
            return ArgsParseResult::kHelp;
        } else if (!arg.empty() && arg[0] == '-') {
            std::fprintf(stderr, "未知参数: %s\n", arg.c_str());
            return ArgsParseResult::kError;
        } else {
            if (!port_set) {
                if (!ParsePortValue(arg, port)) {
                    std::fprintf(stderr, "非法端口号: %s\n", arg.c_str());
                    return ArgsParseResult::kError;
                }
                port_set = true;
            } else if (!doc_root_set) {
                *doc_root = arg;
                doc_root_set = true;
            } else {
                std::fprintf(stderr, "多余的位置参数: %s\n", arg.c_str());
                return ArgsParseResult::kError;
            }
        }
    }
    return ArgsParseResult::kOk;
}

std::string GuessContentType(const std::string& path) {
    auto ends_with = [&](const char* s) {
        size_t n = std::strlen(s);
        return path.size() >= n && path.compare(path.size() - n, n, s) == 0;
    };
    if (ends_with(".html")) return "text/html; charset=utf-8";
    if (ends_with(".js") || ends_with(".mjs"))
        return "application/javascript; charset=utf-8";
    if (ends_with(".css")) return "text/css; charset=utf-8";
    if (ends_with(".json") || ends_with(".map"))
        return "application/json; charset=utf-8";
    if (ends_with(".svg")) return "image/svg+xml";
    if (ends_with(".png")) return "image/png";
    if (ends_with(".jpg") || ends_with(".jpeg")) return "image/jpeg";
    if (ends_with(".webp")) return "image/webp";
    if (ends_with(".ico")) return "image/x-icon";
    if (ends_with(".woff2")) return "font/woff2";
    if (ends_with(".woff")) return "font/woff";
    if (ends_with(".txt")) return "text/plain; charset=utf-8";
    if (ends_with(".mp4")) return "video/mp4";
    return "application/octet-stream";
}

// SPA 回退：前端路由（/chat、/rooms/1001、旧版 chatroom.html?room_id= 等）
// 不对应磁盘文件，统一返回 index.html；/assets/ 下缺失的构建产物仍返回 404。
bool ShouldFallbackToIndex(const std::string& path) {
    return path.rfind("/assets/", 0) != 0;
}

// Vite 产物文件名带内容哈希，可长期缓存；index.html 每次校验，保证发版后立即生效。
std::string CacheControlFor(const std::string& path) {
    if (path.rfind("/assets/", 0) == 0) return "public, max-age=31536000, immutable";
    return "no-cache";
}

bool ParseUnsigned(const std::string& value, uint64_t* out) {
    if (!out || value.empty()) return false;
    char* end = nullptr;
    unsigned long long parsed = std::strtoull(value.c_str(), &end, 10);
    if (end == value.c_str() || *end != '\0') return false;
    *out = static_cast<uint64_t>(parsed);
    return true;
}

bool ParseRangeHeader(const std::string& header, uint64_t file_size,
                      uint64_t* range_start, uint64_t* range_end) {
    static const std::string kPrefix = "bytes=";
    std::string normalized = header;
    normalized.erase(
        normalized.begin(),
        std::find_if(normalized.begin(), normalized.end(),
                     [](unsigned char c) { return !std::isspace(c); }));
    normalized.erase(
        std::find_if(normalized.rbegin(), normalized.rend(),
                     [](unsigned char c) { return !std::isspace(c); })
            .base(),
        normalized.end());
    if (normalized.compare(0, kPrefix.size(), kPrefix) != 0 || file_size == 0) {
        return false;
    }

    const std::string spec = normalized.substr(kPrefix.size());
    if (spec.empty() || spec.find(',') != std::string::npos) return false;
    const auto dash = spec.find('-');
    if (dash == std::string::npos) return false;

    const std::string first = spec.substr(0, dash);
    const std::string last = spec.substr(dash + 1);
    uint64_t start = 0;
    uint64_t end = file_size - 1;

    if (first.empty()) {
        uint64_t suffix_length = 0;
        if (!ParseUnsigned(last, &suffix_length) || suffix_length == 0)
            return false;
        suffix_length = std::min(suffix_length, file_size);
        start = file_size - suffix_length;
    } else {
        if (!ParseUnsigned(first, &start) || start >= file_size) return false;
        if (!last.empty() && (!ParseUnsigned(last, &end) || end < start)) {
            return false;
        }
        end = std::min(end, file_size - 1);
    }

    *range_start = start;
    *range_end = end;
    return true;
}

std::string JoinPath(const std::string& root, const std::string& rel) {
    if (root.empty()) return rel;
    if (rel.empty()) return root;
    if (root.back() == '/') {
        return rel.front() == '/' ? fmt::format("{}{}", root, rel.substr(1))
                                  : fmt::format("{}{}", root, rel);
    }
    return rel.front() == '/' ? fmt::format("{}{}", root, rel)
                              : fmt::format("{}/{}", root, rel);
}

}  // namespace

class StaticFileHandler {
   public:
    explicit StaticFileHandler(const std::string& doc_root)
        : doc_root_(doc_root) {}

    void onRequest(const RequestContextPtr& ctx) {
        if (ctx->method != HttpMethod::kGet &&
            ctx->method != HttpMethod::kHead) {
            finish_http(ctx, 400, "text/plain; charset=utf-8",
                        "Method Not Allowed");
            return;
        }

        std::string path = ctx->path;
        if (path.empty() || path == "/") path = "/index.html";

        if (path.find("..") != std::string::npos) {
            finish_http(ctx, 400, "text/plain; charset=utf-8", "Forbidden");
            return;
        }

        std::string rel = path;
        if (!rel.empty() && rel.front() == '/') rel.erase(0, 1);

        std::string full_path = JoinPath(doc_root_, rel);
        std::ifstream ifs(full_path, std::ios::binary);
        if (!ifs.good() && ShouldFallbackToIndex(path)) {
            path = "/index.html";
            full_path = JoinPath(doc_root_, "index.html");
            ifs = std::ifstream(full_path, std::ios::binary);
        }
        if (!ifs.good()) {
            LOG_WARN("File not found: {}", full_path);
            finish_http(ctx, 404, "text/plain; charset=utf-8", "Not Found");
            return;
        }

        ifs.seekg(0, std::ios::end);
        const std::streamoff file_end = ifs.tellg();
        if (file_end < 0) {
            finish_http(ctx, 500, "text/plain; charset=utf-8",
                        "Failed to read file");
            return;
        }
        const uint64_t file_size = static_cast<uint64_t>(file_end);
        const std::string content_type = GuessContentType(full_path);
        std::vector<std::pair<std::string, std::string>> headers = {
            {"Accept-Ranges", "bytes"},
            {"Cache-Control", CacheControlFor(path)},
        };

        const std::string range_header = ctx->header("Range");
        uint64_t range_start = 0;
        uint64_t range_end = file_size == 0 ? 0 : file_size - 1;
        const bool has_range = !range_header.empty();
        if (has_range && !ParseRangeHeader(range_header, file_size,
                                           &range_start, &range_end)) {
            headers.emplace_back("Content-Range",
                                 fmt::format("bytes */{}", file_size));
            finish_http(ctx, 416, content_type, "", std::move(headers));
            return;
        }

        int status = 200;
        if (has_range) {
            status = 206;
            headers.emplace_back(
                "Content-Range",
                fmt::format("bytes {}-{}/{}", range_start, range_end,
                            file_size));
        }

        if (ctx->method == HttpMethod::kHead) {
            const uint64_t content_size =
                file_size == 0 ? 0 : range_end - range_start + 1;
            headers.emplace_back("Content-Length",
                                 std::to_string(content_size));
            finish_http(ctx, status, content_type, "", std::move(headers));
            return;
        }
        if (file_size == 0) {
            finish_http(ctx, status, content_type, "", std::move(headers));
            return;
        }

        const uint64_t content_size = range_end - range_start + 1;
        if (content_size >
            static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
            finish_http(ctx, 500, "text/plain; charset=utf-8",
                        "File is too large");
            return;
        }

        std::string content(static_cast<size_t>(content_size), '\0');
        ifs.clear();
        ifs.seekg(static_cast<std::streamoff>(range_start), std::ios::beg);
        ifs.read(content.data(), static_cast<std::streamsize>(content.size()));
        if (static_cast<size_t>(ifs.gcount()) != content.size()) {
            finish_http(ctx, 500, "text/plain; charset=utf-8",
                        "Failed to read file");
            return;
        }
        finish_http(ctx, status, content_type, std::move(content),
                    std::move(headers));
    }

   private:
    std::string doc_root_;
};

int main(int argc, char* argv[]) {
    zvcast::InitWorkflowRuntime();
    zvcast::Logging logging("web_demo", {.also_stdout = true});

    uint16_t port = 9001;
    std::string doc_root = "./web/dist";

    ArgsParseResult parse_result = ParseArgs(argc, argv, &port, &doc_root);
    if (parse_result == ArgsParseResult::kHelp) {
        PrintUsage(argv[0]);
        return 0;
    }
    if (parse_result == ArgsParseResult::kError) {
        PrintUsage(argv[0]);
        return 1;
    }

    LOG_INFO("Starting web_demo_server on port {}, doc_root={}", port, doc_root);

    HttpServerLite server(port, "web_demo_server");
    StaticFileHandler handler(doc_root);
    server.setHttpCallback(
        [&handler](const RequestContextPtr& ctx) { handler.onRequest(ctx); });
    server.run();
    return 0;
}
