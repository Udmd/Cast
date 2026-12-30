#include "http_server.h"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <sstream>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "http_server_internal.h"
#include "ip_utils.h"
#include "json_util.h"
#include "logging.h"
#include "rate_limit.h"
#include "message_dao.h"
#include "model.h"
#include "password_hash.h"
#include "redis_store.h"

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

co::Task<bool> LoadHiddenMap(RedisStore* redis, MessageDao* messages,
                             SeriesWork* series, int64_t user_id,
                             RedisStore::HiddenMap* out) {
    if (!redis || !messages || !out) co_return false;
    auto cached = co_await redis->GetHiddenCache(series, user_id);
    if (cached) {
        *out = std::move(*cached);
        co_return true;
    }
    auto [ok, rows, err] =
        co_await co::Await<bool, std::vector<std::pair<std::string, int64_t>>,
                           std::string>([&](auto done) {
            messages->ListHiddenForUser(series, user_id, std::move(done));
        });
    if (!ok) {
        LOG_WARN("ListHiddenForUser failed uid={} err={}", user_id, err);
        co_return false;
    }
    out->clear();
    for (const auto& [sid, seq] : rows) {
        if (!sid.empty() && seq > 0) (*out)[sid].insert(seq);
    }
    co_await redis->SaveHiddenCache(series, user_id, *out);
    co_return true;
}

void finish_error(const RequestContextPtr& ctx, int code,
                  const std::string& message) {
    // 业务码直接当 HTTP 状态码用（400/401/403/404/405/409/500）。
    finish_json(ctx, code, message, "{}", code > 0 ? code : 500);
}

void finish_rate_limited(const RequestContextPtr& ctx, int64_t retry_after_ms,
                         const std::string& message) {
    const int retry_after = RetryAfterSeconds(retry_after_ms);
    JsonObj body;
    body.I64("code", 1007).Str("message", message);
    JsonVal data = JsonVal::Object();
    JsonPutVal(&body.Raw(), "data", std::move(data));
    auto headers = CorsHeaders();
    headers.emplace_back("Retry-After", std::to_string(retry_after));
    finish_http(ctx, 429, "application/json; charset=utf-8", body.Dump(),
                std::move(headers));
}

}  // namespace detail

using detail::finish_error;
using detail::finish_json;

HttpApiServer::HttpApiServer(uint16_t port, Deps deps, const Config& config)
    : deps_(deps),
      conversations_(deps.redis, deps.messages, config.session_recent_keep,
                     deps.sessions, deps.states),
      sync_max_messages_(config.sync_max_messages > 0 ? config.sync_max_messages : 100),
      group_max_members_(config.group_max_members > 0 ? config.group_max_members : 500),
      seq_lease_batch_(config.seq_lease_batch > 0 ? config.seq_lease_batch : 100),
      idemp_pending_ttl_sec_(config.idemp_pending_ttl_sec > 0
                                 ? config.idemp_pending_ttl_sec
                                 : 30),
      idemp_done_ttl_sec_(config.idemp_done_ttl_sec > 0
                              ? config.idemp_done_ttl_sec
                              : 86400),
      group_cache_ttl_ms_(config.group_member_cache_ms > 0
                              ? std::min(config.group_member_cache_ms, 1000)
                              : 1000),
      send_rate_(config),
      password_algorithm_(
          NormalizePasswordAlgorithm(config.password_hash_algorithm)),
      password_iterations_(config.password_pbkdf2_iterations > 0
                               ? config.password_pbkdf2_iterations
                               : kDefaultPbkdf2Iterations),
      rate_limit_enabled_(config.rate_limit_enabled),
      rate_limit_redis_global_(config.rate_limit_redis_global),
      http_rate_limiter_(64),
      trusted_proxies_(config.trusted_proxies),
      login_fail_max_(config.rate_limit_enabled ? config.login_fail_max : 0),
      login_lock_seconds_(config.login_lock_seconds),
      admin_account_(config.admin_account.empty() ? "admin"
                                                 : config.admin_account),
      admin_password_hash_(
          config.admin_password_hash.empty()
              ? "0192023a7bbd73250516f069df18b500"
              : config.admin_password_hash),
      admin_user_id_(config.admin_user_id > 0 ? config.admin_user_id
                                              : 900000001),
      room_fanout_broadcast_(config.room_fanout_broadcast),
      ws_ticket_secret_(config.ws_ticket_secret),
      ws_ticket_ttl_sec_(config.ws_ticket_ttl_sec > 0
                             ? config.ws_ticket_ttl_sec
                             : 30),
      server_(port, "logic_http_server") {
    if (rate_limit_enabled_) {
        rate_rules_ = ParseRateLimitRules(config.rate_limit_rules);
        if (rate_rules_.empty() && !config.rate_limit_rules.empty()) {
            LOG_WARN("rate_limit_rules produced no valid rules: '{}'",
                     config.rate_limit_rules);
        }
    }
    if (password_algorithm_.empty()) {
        LOG_WARN("unsupported password_hash_algorithm '{}', fallback to {}",
                 config.password_hash_algorithm, kDefaultPasswordAlgorithm);
        password_algorithm_ = kDefaultPasswordAlgorithm;
    }
    // 启动时生成一次占位哈希：账号不存在时走同样的慢哈希校验路径，
    // 使“账号不存在”和“密码错误”的响应耗时分布一致。
    std::string dummy_err;
    dummy_password_hash_ = HashPassword(
        "zvcast-dummy-password-for-timing",
        PasswordHashPolicy{password_algorithm_, password_iterations_},
        &dummy_err);
    if (dummy_password_hash_.empty()) {
        LOG_WARN("generate dummy password hash failed: {}", dummy_err);
    }
    {
        std::stringstream ss(config.admin_user_ids);
        std::string item;
        while (std::getline(ss, item, ',')) {
            const auto b = item.find_first_not_of(" \t\r\n");
            const auto e = item.find_last_not_of(" \t\r\n");
            if (b == std::string::npos) continue;
            try {
                const int64_t id = std::stoll(item.substr(b, e - b + 1));
                if (id > 0) admin_ids_.insert(id);
            } catch (...) {
            }
        }
    }
    if (admin_user_id_ > 0) admin_ids_.insert(admin_user_id_);
    {
        std::stringstream ss(config.admin_accounts);
        std::string item;
        while (std::getline(ss, item, ',')) {
            const auto b = item.find_first_not_of(" \t\r\n");
            const auto e = item.find_last_not_of(" \t\r\n");
            if (b == std::string::npos) continue;
            admin_accounts_.insert(item.substr(b, e - b + 1));
        }
    }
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
    ctx->client_ip = ResolveClientIp(ctx->peer_ip,
                                     ctx->header("X-Forwarded-For"),
                                     trusted_proxies_);
    if (ctx->client_ip.empty()) ctx->client_ip = "unknown";

    static const std::unordered_map<std::string, Handler> kRoutes = {
        {"/api/register", &HttpApiServer::handleRegister},
        {"/api/login", &HttpApiServer::handleLogin},
        {"/api/ws_ticket", &HttpApiServer::handleWsTicket},
        {"/api/session/list_single", &HttpApiServer::handleSingleSessionList},
        {"/api/session/history", &HttpApiServer::handleHistory},
        {"/api/session/mark_read", &HttpApiServer::handleMarkRead},
        {"/api/session/unread", &HttpApiServer::handleUnread},
        {"/api/sync", &HttpApiServer::handleSync},
        {"/api/session/message_delete", &HttpApiServer::handleDeleteMessage},
        {"/api/session/delete_message", &HttpApiServer::handleDeleteMessage},
        {"/api/session/hide_message", &HttpApiServer::handleDeleteMessage},
        {"/api/message/send", &HttpApiServer::handleMessageSend},
        {"/api/message/delete", &HttpApiServer::handleDeleteMessage},
        {"/api/message/delete_self", &HttpApiServer::handleDeleteMessage},
        {"/api/session/message/delete", &HttpApiServer::handleDeleteMessage},
        {"/api/session/delete", &HttpApiServer::handleDeleteMessage},
        {"/api/user/info", &HttpApiServer::handleUserInfo},
        {"/api/user/profile", &HttpApiServer::handleUserInfo},
        {"/api/group/create", &HttpApiServer::handleGroupCreate},
        {"/api/group/invite", &HttpApiServer::handleGroupInvite},
        {"/api/group/add_members", &HttpApiServer::handleGroupInvite},
        {"/api/group/join", &HttpApiServer::handleGroupJoin},
        {"/api/group/remove_member", &HttpApiServer::handleGroupRemoveMember},
        {"/api/group/remove", &HttpApiServer::handleGroupRemoveMember},
        {"/api/group/leave", &HttpApiServer::handleGroupLeave},
        {"/api/group/disband", &HttpApiServer::handleGroupDisband},
        {"/api/group/info", &HttpApiServer::handleGroupInfo},
        {"/api/group/members", &HttpApiServer::handleGroupMembers},
        {"/api/group/member_list", &HttpApiServer::handleGroupMembers},
        {"/api/chatroom/create", &HttpApiServer::handleChatroomCreate},
        {"/api/admin/chatroom/create", &HttpApiServer::handleAdminChatroomCreate},
        {"/api/admin/chatroom/list", &HttpApiServer::handleAdminChatroomList},
        {"/api/admin/broadcast", &HttpApiServer::handleAdminBroadcast},
        {"/api/chatroom/join", &HttpApiServer::handleChatroomJoin},
        {"/api/chatroom/unsubscribe", &HttpApiServer::handleChatroomUnsubscribe},
        {"/api/chatroom/list", &HttpApiServer::handleChatroomList},
        {"/api/chatroom/online_count", &HttpApiServer::handleChatroomOnlineCount},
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
    if (rate_limit_enabled_ && !rate_rules_.empty()) {
        const char* method = "POST";
        switch (ctx->method) {
            case HttpMethod::kGet: method = "GET"; break;
            case HttpMethod::kPost: method = "POST"; break;
            case HttpMethod::kPut: method = "PUT"; break;
            case HttpMethod::kDelete: method = "DELETE"; break;
            case HttpMethod::kHead: method = "HEAD"; break;
            default: break;
        }
        std::vector<size_t> matched;
        bool has_user_rule = false;
        for (size_t i = 0; i < rate_rules_.size(); ++i) {
            const auto& rule = rate_rules_[i];
            if (rule.method != "*" && rule.method != method) continue;
            if (rule.path != ctx->path) continue;
            matched.push_back(i);
            if (rule.scope == HttpRateScope::kUser) has_user_rule = true;
        }
        if (!matched.empty()) {
            if (!has_user_rule && !rate_limit_redis_global_) {
                if (!CheckRateRules(ctx, matched, 0)) return;
            } else {
                co::Spawn(DispatchWithUserRateLimit(ctx, it->second,
                                                    std::move(matched)));
                return;
            }
        }
    }
    co::Spawn((this->*(it->second))(ctx));
}

std::string HttpApiServer::RateRuleKey(const RequestContextPtr& ctx,
                                       size_t idx, int64_t user_id) const {
    if (idx >= rate_rules_.size()) return {};
    const HttpRateRule& rule = rate_rules_[idx];
    std::string key;
    key.reserve(48);
    key += 'h';
    key += std::to_string(idx);
    key += ':';
    if (rule.scope == HttpRateScope::kIp) {
        key += "ip:{";
        key += ctx->client_ip;
        key += "}";
    } else if (rule.scope == HttpRateScope::kUser) {
        if (user_id > 0) {
            key += "u:{";
            key += std::to_string(user_id);
            key += "}";
        } else {
            key += "anon:{";
            key += ctx->client_ip;
            key += "}";
        }
    } else {
        key += "{if}";
    }
    return key;
}

bool HttpApiServer::CheckRateRules(const RequestContextPtr& ctx,
                                   const std::vector<size_t>& indices,
                                   int64_t user_id) {
    if (!rate_limit_enabled_) return true;
    const int64_t now_ms = SteadyNowMs();
    for (size_t idx : indices) {
        if (idx >= rate_rules_.size()) continue;
        const HttpRateRule& rule = rate_rules_[idx];
        const std::string key = RateRuleKey(ctx, idx, user_id);
        const RateDecision d = http_rate_limiter_.Allow(key, rule.spec, now_ms);
        if (!d.allowed) {
            detail::finish_rate_limited(ctx, d.retry_after_ms,
                                        "rate limit exceeded");
            return false;
        }
    }
    return true;
}

co::Task<void> HttpApiServer::DispatchWithUserRateLimit(
    RequestContextPtr ctx, Handler handler, std::vector<size_t> indices) {
    int64_t user_id = 0;
    bool need_user = false;
    for (size_t idx : indices) {
        if (idx < rate_rules_.size() &&
            rate_rules_[idx].scope == HttpRateScope::kUser) {
            need_user = true;
            break;
        }
    }
    const std::string auth = ctx->header("Authorization");
    if (need_user && auth.size() > 7 &&
        auth.compare(0, 7, "Bearer ") == 0) {
        const std::string token = auth.substr(7);
        if (!token.empty() && deps_.redis) {
            user_id = co_await deps_.redis->GetUserIdByToken(
                request_series(ctx), token);
        }
    }
    if (rate_limit_redis_global_) {
        // 可选多实例全局桶：Redis Lua 原子补充/扣减。
        for (size_t idx : indices) {
            if (idx >= rate_rules_.size()) continue;
            const HttpRateRule& rule = rate_rules_[idx];
            const std::string key = RateRuleKey(ctx, idx, user_id);
            auto d = co_await deps_.redis->ConsumeRateLimit(
                request_series(ctx), "rl:http:" + key, rule.spec.burst,
                rule.spec.rate_per_sec, 600000);
            if (!d) {
                LOG_WARN("global rate limiter Redis error key={}", key);
                continue;  // fail-open：限流后端异常不阻塞业务
            }
            if (!d->allowed) {
                detail::finish_rate_limited(ctx, d->retry_after_ms,
                                            "rate limit exceeded");
                co_return;
            }
        }
    } else if (!CheckRateRules(ctx, indices, user_id)) {
        co_return;
    }
    co_await (this->*handler)(ctx);
}

co::Task<int64_t> HttpApiServer::RequireAdmin(RequestContextPtr ctx) {
    const int64_t uid = co_await Authenticate(ctx);
    if (uid <= 0) co_return 0;
    if (uid != admin_user_id_) {
        finish_error(ctx, 403, "admin privilege required");
        co_return 0;
    }
    co_return uid;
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

co::Task<bool> HttpApiServer::CheckSessionAccessEx(RequestContextPtr ctx,
                                                   int64_t user_id,
                                                   const std::string& session_id,
                                                   int64_t* join_seq) {
    if (join_seq) *join_seq = 0;
    if (const auto room = ParseRoomSessionId(session_id)) {
        if (!deps_.rooms) {
            finish_error(ctx, 500, "room store unavailable");
            co_return false;
        }
        auto [ok, member, err] =
            co_await co::Await<bool, bool, std::string>([&](auto done) {
                deps_.rooms->IsMember(request_series(ctx), room->value(),
                                      user_id, std::move(done));
            });
        if (!ok) {
            finish_error(ctx, 500,
                         fmt::format("query room member failed: {}", err));
            co_return false;
        }
        if (!member) {
            finish_error(ctx, 403, "forbidden: not a room subscriber");
            co_return false;
        }
        co_return true;
    }
    if (const auto gid = ParseGroupSessionId(session_id)) {
        if (!deps_.groups) {
            finish_error(ctx, 500, "group store unavailable");
            co_return false;
        }
        auto [ok, found, member, err] =
            co_await co::Await<bool, bool, GroupMemberState, std::string>(
                [&](auto done) {
                    deps_.groups->GetMember(request_series(ctx), *gid, user_id,
                                            std::move(done));
                });
        if (!ok) {
            finish_error(ctx, 500,
                         fmt::format("query group member failed: {}", err));
            co_return false;
        }
        if (!found) {
            finish_error(ctx, 403, "forbidden: not a group member");
            co_return false;
        }
        if (join_seq) *join_seq = member.join_seq;
        co_return true;
    }
    const auto peers = ParseSingleSessionPeers(session_id);
    if (!peers) {
        finish_error(ctx, 400, "invalid session_id format");
        co_return false;
    }
    const UserId self{user_id};
    if (self != peers->low && self != peers->high) {
        finish_error(ctx, 403, "forbidden: not a session member");
        co_return false;
    }
    co_return true;
}

co::Task<void> HttpApiServer::IssueToken(RequestContextPtr ctx, int64_t user_id,
                                         std::string name,
                                         const std::string& account) {
    const std::string token = detail::GenerateSecureToken();
    const bool saved = co_await deps_.redis->SetToken(request_series(ctx), token,
                                                      user_id, 24 * 3600);
    if (!saved) {
        finish_error(ctx, 500, "save token to redis failed");
        co_return;
    }
    if (user_id == admin_user_id_ || admin_ids_.count(user_id) > 0 ||
        admin_accounts_.count(account) > 0) {
        co_await deps_.redis->SetAdminFlag(request_series(ctx), user_id);
    }
    JsonObj data;
    data.I64("user_id", user_id).Str("token", token).Str("name", name);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
