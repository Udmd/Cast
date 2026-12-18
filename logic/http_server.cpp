#include "http_server.h"

#include <cstring>
#include <fstream>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "http_server_internal.h"
#include "json_util.h"
#include "logging.h"
#include "model.h"

namespace zvcast {

using ::zvcast::net::finish_http;
using ::zvcast::net::HttpMethod;
using ::zvcast::net::request_series;
using RequestContextPtr = ::zvcast::net::RequestContextPtr;

namespace detail {

std::string g_cors_allow_origin = "*";

std::vector<std::pair<std::string, std::string>> CorsHeaders() {
    return {
        {"Access-Control-Allow-Origin", g_cors_allow_origin},
        {"Access-Control-Allow-Methods", "GET, POST, OPTIONS"},
        {"Access-Control-Allow-Headers", "Content-Type, Authorization"},
        {"Access-Control-Max-Age", "86400"},
    };
}

bool ParseJsonObject(const std::string& body, JsonDoc* out) {
    if (!out || body.empty()) return false;
    return JsonParse(body, out) && out->IsObject();
}

std::string GenerateSecureToken() {
    static constexpr int kTokenBytes = 24;
    unsigned char buf[kTokenBytes];
    std::ifstream urandom("/dev/urandom", std::ios::binary);
    if (urandom.good()) {
        urandom.read(reinterpret_cast<char*>(buf), kTokenBytes);
    } else {
        std::random_device rd;
        for (int i = 0; i < kTokenBytes; i += 4) {
            uint32_t val = rd();
            std::memcpy(buf + i, &val, std::min(4, kTokenBytes - i));
        }
    }
    static const char hex[] = "0123456789abcdef";
    std::string token;
    token.reserve(kTokenBytes * 2);
    for (int i = 0; i < kTokenBytes; ++i) {
        token.push_back(hex[buf[i] >> 4]);
        token.push_back(hex[buf[i] & 0x0f]);
    }
    return token;
}

void finish_json(const RequestContextPtr& ctx, int code,
                 const std::string& message, const std::string& data_json,
                 int http_code) {
    JsonObj body;
    body.I64("code", code).Str("message", message);
    JsonDoc data;
    if (JsonParse(data_json, &data)) {
        JsonPutVal(&body.Raw(), "data", std::move(data));
    } else {
        body.Str("data", data_json);
    }
    finish_http(ctx, http_code, "application/json; charset=utf-8", body.Dump(),
                CorsHeaders());
}

void finish_json_val(const RequestContextPtr& ctx, int code,
                     const std::string& message, JsonVal data, int http_code) {
    JsonObj body;
    body.I64("code", code).Str("message", message);
    JsonPutVal(&body.Raw(), "data", std::move(data));
    finish_http(ctx, http_code, "application/json; charset=utf-8", body.Dump(),
                CorsHeaders());
}

void finish_json_raw(const RequestContextPtr& ctx, int code,
                     const std::string& message, const std::string& data_raw,
                     int http_code) {
    std::string body;
    body.reserve(data_raw.size() + message.size() + 48);
    body += "{\"code\":";
    body += std::to_string(code);
    body += ",\"message\":\"";
    body += JsonEscape(message);
    body += "\",\"data\":";
    body += data_raw.empty() ? "{}" : data_raw;
    body += "}";
    finish_http(ctx, http_code, "application/json; charset=utf-8",
                std::move(body), CorsHeaders());
}

void finish_error(const RequestContextPtr& ctx, int code,
                  const std::string& message) {
    // 业务码直接当 HTTP 状态码用（400/401/403/404/405/409/500）。
    finish_json(ctx, code, message, "{}", code > 0 ? code : 500);
}

}  // namespace detail

using detail::finish_error;
using detail::finish_json;

HttpApiServer::HttpApiServer(uint16_t port, Deps deps, const Config& config)
    : deps_(deps),
      sync_max_messages_(config.sync_max_messages > 0 ? config.sync_max_messages : 100),
      server_(port, "logic_http_server") {
    detail::g_cors_allow_origin = config.cors_allow_origin;
    server_.setMaxConcurrency(config.http_max_concurrency);
    server_.setHttpCallback([this](const RequestContextPtr& c) { onRequest(c); });
}

void HttpApiServer::onRequest(const RequestContextPtr& ctx) {
    if (!ctx) return;
    if (ctx->method == HttpMethod::kOptions) {
        finish_http(ctx, 200, "text/plain; charset=utf-8", "",
                    detail::CorsHeaders());
        return;
    }
    if (ctx->path == "/health") {
        // 只说明进程活着，不是 Redis / MySQL 探活。
        finish_http(ctx, 200, "application/json; charset=utf-8",
                    R"({"status":"ok"})", detail::CorsHeaders());
        return;
    }

    static const std::unordered_map<std::string, Handler> kRoutes = {
        {"/api/register", &HttpApiServer::handleRegister},
        {"/api/login", &HttpApiServer::handleLogin},
        {"/api/session/list_single", &HttpApiServer::handleSingleSessionList},
        {"/api/session/history", &HttpApiServer::handleHistory},
        {"/api/session/mark_read", &HttpApiServer::handleMarkRead},
        {"/api/session/unread", &HttpApiServer::handleUnread},
        {"/api/sync", &HttpApiServer::handleSync},
    };
    const auto it = kRoutes.find(ctx->path);
    if (it == kRoutes.end()) {
        finish_error(ctx, 404, "unknown path");
        return;
    }
    if (ctx->method != HttpMethod::kPost) {
        finish_error(ctx, 405, "only POST allowed");
        return;
    }
    co::Spawn((this->*(it->second))(ctx));
}

co::Task<int64_t> HttpApiServer::Authenticate(RequestContextPtr ctx) {
    std::string token;
    const std::string auth = ctx->header("Authorization");
    if (auth.size() > 7 && auth.compare(0, 7, "Bearer ") == 0) {
        token = auth.substr(7);
    }
    if (token.empty()) {
        finish_error(ctx, 401, "authentication required: Authorization: Bearer <token>");
        co_return 0;
    }
    const int64_t uid =
        co_await deps_.redis->GetUserIdByToken(request_series(ctx), token);
    if (uid <= 0) {
        finish_error(ctx, 401, "invalid or expired token");
        co_return 0;
    }
    co_return uid;
}

bool HttpApiServer::CheckSessionAccess(const RequestContextPtr& ctx,
                                       int64_t user_id,
                                       const std::string& session_id) {
    const auto peers = ParseSingleSessionPeers(session_id);
    if (!peers) {
        finish_error(ctx, 400, "invalid session_id format");
        return false;
    }
    const UserId self{user_id};
    if (self != peers->low && self != peers->high) {
        finish_error(ctx, 403, "forbidden: not a session member");
        return false;
    }
    return true;
}

co::Task<void> HttpApiServer::IssueToken(RequestContextPtr ctx, int64_t user_id,
                                         std::string name) {
    const std::string token = detail::GenerateSecureToken();
    const bool saved = co_await deps_.redis->SetToken(request_series(ctx), token,
                                                      user_id, 24 * 3600);
    if (!saved) {
        finish_error(ctx, 500, "save token to redis failed");
        co_return;
    }
    JsonObj data;
    data.I64("user_id", user_id).Str("token", token).Str("name", name);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
