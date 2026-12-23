#pragma once

// HTTP：WFHttpServer 在 handler 线程跑业务回调，IO 用 series push_back。

#include "workflow/WFHttpServer.h"
#include "workflow/Workflow.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace zvcast::net {

enum class HttpMethod { kInvalid, kGet, kPost, kHead, kPut, kDelete, kOptions };

// 请求上下文挂在 series 上，handler 用 shared_ptr 捕获。body/path 必须拷贝：
// process 返回后原始 HttpMessage 缓冲可能失效。
struct RequestContext {
    WFHttpTask* task{nullptr};  // 所属 HTTP 任务；写响应必须用 task->get_resp()
    HttpMethod method{HttpMethod::kInvalid};
    std::string path;   // 不含 query；process 返回后原始 URI 可能失效，所以拷出来
    std::string body;   // 请求体拷贝
    std::string peer_ip;    // 直接 TCP 对端 IP
    std::string client_ip;  // 按 trusted_proxies 解析后的客户端 IP
    std::vector<std::pair<std::string, std::string>> headers;  // 业务用到的少量头
    bool response_committed{false};  // finish_http 只生效一次
    int status_code{200};

    SeriesWork* series() const { return task ? series_of(task) : nullptr; }
    std::string header(const std::string& name) const;
};

using RequestContextPtr = std::shared_ptr<RequestContext>;

inline SeriesWork* request_series(const RequestContextPtr& ctx) {
    return ctx ? ctx->series() : nullptr;
}

// 必须在 process / IO 回调里写透 task->get_resp()。WFServerTask 是 series
// 最后一个任务，series 结束回调再写已经晚了（会出现 Content-Length 0）。
// 同一请求 finish_* 只生效一次（response_committed）。
void finish_http(
    const RequestContextPtr& ctx, int status, const std::string& content_type,
    std::string body,
    std::vector<std::pair<std::string, std::string>> extra_headers = {});

using HttpCallback = std::function<void(const RequestContextPtr&)>;

class HttpServerLite {
   public:
    struct Impl;

    HttpServerLite(uint16_t port, const std::string& name);
    ~HttpServerLite();

    HttpServerLite(const HttpServerLite&) = delete;
    HttpServerLite& operator=(const HttpServerLite&) = delete;

    void setHttpCallback(HttpCallback cb);
    void setMaxConcurrency(int n);

    // start() 非阻塞；join() 等待退出；run() 保留为 start()+join()。
    bool start();
    void join();
    void run();
    void stop();

   private:
    std::unique_ptr<Impl> impl_;  // 端口、回调、WFHttpServer 都放这里
};

}  // namespace zvcast::net
