#include "http_server_lite.h"

#include "logging.h"
#include "wf_runtime.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include "workflow/HttpMessage.h"
#include "workflow/HttpUtil.h"
#include "workflow/WFHttpServer.h"
#include "workflow/Workflow.h"

#include <algorithm>
#include <cctype>
#include <cstring>
#include <strings.h>
#include <utility>

namespace zvcast::net {
namespace {

std::string ToLower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return s;
}

HttpMethod MapMethod(const char* m) {
    if (!m) return HttpMethod::kInvalid;
    if (strcasecmp(m, "GET") == 0) return HttpMethod::kGet;
    if (strcasecmp(m, "POST") == 0) return HttpMethod::kPost;
    if (strcasecmp(m, "HEAD") == 0) return HttpMethod::kHead;
    if (strcasecmp(m, "PUT") == 0) return HttpMethod::kPut;
    if (strcasecmp(m, "DELETE") == 0) return HttpMethod::kDelete;
    if (strcasecmp(m, "OPTIONS") == 0) return HttpMethod::kOptions;
    return HttpMethod::kInvalid;
}

void FillRequest(WFHttpTask* task, RequestContext* ctx) {
    auto* http_req = task->get_req();
    ctx->method = MapMethod(http_req->get_method());
    std::string path;
    const char* uri = http_req->get_request_uri();
    if (uri) path = uri;
    if (path.empty()) path = "/";
    auto qpos = path.find('?');
    if (qpos != std::string::npos) path.resize(qpos);
    ctx->path = std::move(path);
    const void* body = nullptr;
    size_t len = 0;
    if (http_req->get_parsed_body(&body, &len) && body && len > 0) {
        ctx->body.assign(static_cast<const char*>(body), len);
    }
    // 记录直接对端 IP；X-Forwarded-For 由业务层按 trusted_proxies 决定是否采信。
    {
        sockaddr_storage ss{};
        socklen_t slen = sizeof(ss);
        if (task->get_peer_addr(reinterpret_cast<sockaddr*>(&ss), &slen) == 0) {
            char buf[INET6_ADDRSTRLEN]{};
            if (ss.ss_family == AF_INET) {
                const auto* sin = reinterpret_cast<const sockaddr_in*>(&ss);
                if (inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf))) {
                    ctx->peer_ip = buf;
                }
            } else if (ss.ss_family == AF_INET6) {
                const auto* sin6 = reinterpret_cast<const sockaddr_in6*>(&ss);
                if (inet_ntop(AF_INET6, &sin6->sin6_addr, buf, sizeof(buf))) {
                    ctx->peer_ip = buf;
                }
            }
        }
    }
    // process 返回后 HttpMessage 缓冲可能失效；只拷业务用到的头，避免扫全部。
    protocol::HttpHeaderCursor cursor(http_req);
    const char* kNeed[] = {"Authorization", "Range", "Origin", "Content-Type",
                           "X-Forwarded-For"};
    for (const char* name : kNeed) {
        protocol::HttpMessageHeader h;
        h.name = name;
        h.name_len = std::strlen(name);
        cursor.rewind();
        if (cursor.find(&h) && h.value && h.value_len > 0) {
            ctx->headers.emplace_back(
                name, std::string(static_cast<const char*>(h.value), h.value_len));
        }
    }
}

}  // namespace

std::string RequestContext::header(const std::string& name) const {
    const std::string lname = ToLower(name);
    for (const auto& kv : headers) {
        if (ToLower(kv.first) == lname) return kv.second;
    }
    return {};
}

void finish_http(const RequestContextPtr& ctx, int status,
                 const std::string& content_type, std::string body,
                 std::vector<std::pair<std::string, std::string>> extra_headers) {
    if (!ctx || !ctx->task || ctx->response_committed) return;
    ctx->response_committed = true;
    ctx->status_code = status > 0 ? status : 200;
    auto* http_resp = ctx->task->get_resp();
    http_resp->set_status_code(std::to_string(ctx->status_code));
    if (!content_type.empty()) {
        http_resp->add_header_pair("Content-Type", content_type.c_str());
    }
    for (const auto& h : extra_headers) {
        if (!h.first.empty()) {
            http_resp->add_header_pair(h.first.c_str(), h.second.c_str());
        }
    }
    http_resp->clear_output_body();
    if (!body.empty()) {
        http_resp->append_output_body(body.c_str(), body.size());
    }
}

struct HttpServerLite::Impl {
    uint16_t port{0};
    std::string name;  // 日志里区分 logic HTTP / job metrics 等
    HttpCallback callback;
    std::unique_ptr<WFHttpServer> server;
    bool started{false};
    bool joined{false};  // wait_finish 只调一次
    int max_concurrency{512};

    void OnTask(WFHttpTask* task) {
        auto ctx = std::make_shared<RequestContext>();
        ctx->task = task;
        FillRequest(task, ctx.get());
        // shared_ptr 捕获保证 series 结束前 ctx 仍活着；不要在结束回调里写 resp。
        series_of(task)->set_callback([ctx](const SeriesWork*) {});
        if (callback) {
            callback(ctx);
        } else {
            finish_http(ctx, 500, "text/plain; charset=utf-8",
                        "http callback not set");
        }
    }
};

HttpServerLite::HttpServerLite(uint16_t port, const std::string& name)
    : impl_(new Impl()) {
    impl_->port = port;
    impl_->name = name;
}

HttpServerLite::~HttpServerLite() { stop(); }

void HttpServerLite::setHttpCallback(HttpCallback cb) {
    impl_->callback = std::move(cb);
}

void HttpServerLite::setMaxConcurrency(int n) {
    if (n >= 0) impl_->max_concurrency = n;
}

bool HttpServerLite::start() {
    if (impl_->started) return true;
    InitWorkflowRuntime();

    WFServerParams params = HTTP_SERVER_PARAMS_DEFAULT;
    params.keep_alive_timeout = 60 * 1000;
    if (impl_->max_concurrency > 0) {
        params.max_connections =
            static_cast<size_t>(std::max(impl_->max_concurrency, 2000));
    }
    auto* raw = impl_.get();
    impl_->server = std::make_unique<WFHttpServer>(
        &params, [raw](WFHttpTask* task) { raw->OnTask(task); });
    if (impl_->server->start(impl_->port) != 0) {
        LOG_ERROR("HttpServerLite Start failed on 0.0.0.0:{}", impl_->port);
        impl_->server.reset();
        return false;
    }
    impl_->started = true;
    impl_->joined = false;
    LOG_INFO("HttpServerLite {} listening on 0.0.0.0:{}", impl_->name,
             impl_->port);
    return true;
}

void HttpServerLite::join() {
    if (!impl_ || !impl_->started || impl_->joined || !impl_->server) return;
    impl_->server->wait_finish();
    impl_->joined = true;
}

void HttpServerLite::run() {
    if (start()) join();
}

void HttpServerLite::stop() {
    if (!impl_ || !impl_->started) return;
    if (impl_->server) impl_->server->shutdown();
    join();
    impl_->server.reset();
    impl_->started = false;
}

}  // namespace zvcast::net
