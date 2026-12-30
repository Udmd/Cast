// HttpApiServer 认证域：注册 / 登录。登录态是 Redis token:<token> → uid，TTL 24h。
#include <algorithm>
#include <cctype>
#include <chrono>
#include <string>
#include <tuple>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "logging.h"
#include "password_work.h"
#include "ws_ticket.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string LowerAscii(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return s;
}

// password 是前端 MD5 后的值；服务端对其做 PBKDF2-HMAC-SHA256 + 随机盐后存库。
bool ParseAccountPassword(const std::string& body, std::string* account,
                          std::string* password, std::string* name) {
    JsonDoc j;
    if (!ParseJsonObject(body, &j)) return false;
    if (!JsonGetString(j, "account", account) ||
        !JsonGetString(j, "password", password)) {
        return false;
    }
    if (name) JsonGetString(j, "name", name);
    return true;
}

}  // namespace

co::Task<void> HttpApiServer::handleRegister(RequestContextPtr ctx) {
    std::string account, password, name;
    if (!ParseAccountPassword(ctx->body, &account, &password, &name)) {
        finish_error(ctx, 400,
                     R"(invalid json body, expect {"account":"...","password":"..."})");
        co_return;
    }
    if (account.empty() || password.empty()) {
        finish_error(ctx, 400, "account/password are required");
        co_return;
    }
    if (LowerAscii(account) == LowerAscii(admin_account_)) {
        finish_error(ctx, 409, "account already exists");
        co_return;
    }
    if (name.empty()) name = account;

    SeriesWork* series = request_series(ctx);
    auto [found, existing, lookup_err] =
        co_await co::Await<bool, User, std::string>([&](auto done) {
            deps_.users->GetUserByAccount(series, account, std::move(done));
        });
    (void)existing;
    if (found) {
        finish_error(ctx, 409, "account already exists");
        co_return;
    }
    if (!lookup_err.empty() && lookup_err != "user not found") {
        finish_error(ctx, 500, fmt::format("query user failed: {}", lookup_err));
        co_return;
    }

    // 口令慢哈希在 workflow 计算队列执行，不占 HTTP handler 线程。
    const PasswordHashPolicy hash_policy{password_algorithm_,
                                         password_iterations_};
    auto hashed =
        co_await HashPasswordOnCompute(series, password, hash_policy);
    if (!hashed.ok) {
        finish_error(ctx, 500,
                     fmt::format("hash password failed: {}", hashed.error));
        co_return;
    }

    const ParsedPasswordHash hash_fields = ParsePasswordHash(hashed.hash);
    if (!hash_fields.ok) {
        finish_error(ctx, 500, "hash password failed: invalid encoded hash");
        co_return;
    }
    auto [created, user_id, create_err] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.users->CreateUser(series, account, name,
                                    hash_fields.algorithm,
                                    hash_fields.iterations,
                                    hash_fields.salt_hex, hash_fields.hash_hex,
                                    std::move(done));
        });
    if (!created) {
        finish_error(ctx, 500, fmt::format("register user failed: {}", create_err));
        co_return;
    }
    co_await IssueToken(ctx, user_id, name, account);
}

co::Task<void> HttpApiServer::handleLogin(RequestContextPtr ctx) {
    std::string account, password;
    if (!ParseAccountPassword(ctx->body, &account, &password, nullptr)) {
        finish_error(ctx, 400,
                     R"(invalid json body, expect {"account":"...","password":"..."})");
        co_return;
    }
    if (account.empty()) {
        finish_error(ctx, 400, "account is required");
        co_return;
    }

    SeriesWork* series = request_series(ctx);
    const std::string ip = ctx->client_ip.empty()
                               ? (ctx->peer_ip.empty() ? "unknown"
                                                       : ctx->peer_ip)
                               : ctx->client_ip;
    const std::string account_key = LowerAscii(account);
    const bool lock_enabled =
        login_fail_max_ > 0 && login_lock_seconds_ > 0 && deps_.redis;
    if (lock_enabled) {
        // 锁定检查必须在查库与 PBKDF2 之前：锁定期间不做密码哈希。
        auto lock_ms = co_await deps_.redis->GetLoginLockRemaining(
            series, account_key, ip, NowMs());
        if (lock_ms && *lock_ms > 0) {
            detail::finish_rate_limited(
                ctx, *lock_ms, "too many login failures, try again later");
            co_return;
        }
    }

    // 管理员账号走配置校验，直接签发 Redis token，不查询也不写入 user 表。
    if (LowerAscii(account) == LowerAscii(admin_account_)) {
        const bool admin_ok =
            LowerAscii(password) == LowerAscii(admin_password_hash_);
        if (!admin_ok) {
            if (lock_enabled) {
                co_await deps_.redis->RecordLoginFailure(
                    series, account_key, ip, login_fail_max_,
                    login_lock_seconds_, NowMs());
            }
            finish_error(ctx, 401, "invalid account or password");
            co_return;
        }
        if (lock_enabled) {
            co_await deps_.redis->ResetLoginFailures(series, account_key, ip);
        }
        const int64_t admin_uid = admin_user_id_ > 0 ? admin_user_id_ : 900000001;
        co_await IssueToken(ctx, admin_uid, "Admin", admin_account_);
        co_return;
    }

    auto [found, user, err] =
        co_await co::Await<bool, User, std::string>([&](auto done) {
            deps_.users->GetUserByAccount(series, account, std::move(done));
        });
    (void)err;

    // 账号不存在时也用占位哈希跑一次等价 PBKDF2 校验；错误码与提示完全相同，
    // 避免通过响应码或耗时枚举已注册账号。
    // 正常新行直接用分列字段拼出校验串；旧 32 位 MD5 行保持原样走旧格式校验。
    std::string stored_hash = dummy_password_hash_;
    if (found) {
        if (!user.password_salt.empty() &&
            user.password_hash.find('$') == std::string::npos &&
            user.password_iterations > 0 && !user.password_algo.empty()) {
            stored_hash = fmt::format("{}${}${}${}", user.password_algo,
                                      user.password_iterations,
                                      user.password_salt, user.password_hash);
        } else {
            stored_hash = user.password_hash;
        }
    }
    const PasswordHashPolicy verify_policy{password_algorithm_,
                                           password_iterations_};
    PasswordVerification verified = co_await VerifyPasswordOnCompute(
        series, password, stored_hash, verify_policy);
    if (!found || !verified.valid) {
        if (found && !verified.error.empty()) {
            LOG_WARN("verify password failed uid={} err={}", user.id,
                     verified.error);
        }
        if (lock_enabled) {
            co_await deps_.redis->RecordLoginFailure(
                series, account_key, ip, login_fail_max_, login_lock_seconds_,
                NowMs());
        }
        finish_error(ctx, 401, "invalid account or password");
        co_return;
    }

    if (lock_enabled) {
        co_await deps_.redis->ResetLoginFailures(series, account_key, ip);
    }

    // 平滑迁移：旧 32 位 hex / 算法变化 / 迭代次数调高时，按当前策略重新哈希并
    // 回写 algo/iterations/salt/hash 四列；旧 algo$iter$salt$hash 组合串行也顺手拆分回写。
    std::string new_algo;
    int new_iterations = 0;
    std::string new_salt;
    std::string new_hash;
    bool need_db_update = false;
    if (verified.needs_upgrade && !verified.upgraded_hash.empty()) {
        const ParsedPasswordHash parsed_new =
            ParsePasswordHash(verified.upgraded_hash);
        if (parsed_new.ok) {
            new_algo = parsed_new.algorithm;
            new_iterations = parsed_new.iterations;
            new_salt = parsed_new.salt_hex;
            new_hash = parsed_new.hash_hex;
            need_db_update = true;
        }
    } else if (user.password_legacy_format) {
        new_algo = user.password_algo;
        new_iterations = user.password_iterations;
        new_salt = user.password_salt;
        new_hash = user.password_hash;
        need_db_update = true;
    }
    if (need_db_update) {
        auto [uok, uerr] = co_await co::Await<bool, std::string>([&](auto done) {
            deps_.users->UpdatePasswordHash(series, user.id, new_algo,
                                            new_iterations, new_salt, new_hash,
                                            std::move(done));
        });
        if (!uok) {
            LOG_WARN("upgrade password hash failed uid={} err={}", user.id,
                     uerr);
        }
    } else if (verified.error.size() > 0) {
        LOG_WARN("password upgrade skipped uid={} err={}", user.id,
                 verified.error);
    }
    co_await IssueToken(ctx, user.id, user.name, user.account);
}



// 签发 WebSocket 短票：必须带有效 Bearer token；secret 为空返回 503。
co::Task<void> HttpApiServer::handleWsTicket(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    if (ws_ticket_secret_.empty()) {
        finish_error(ctx, 503, "ws ticket unavailable: secret not configured");
        co_return;
    }
    const int ttl = ws_ticket_ttl_sec_ > 0 ? ws_ticket_ttl_sec_ : 30;
    std::string ticket;
    int64_t expires_at = 0;
    if (!IssueWsTicket(ws_ticket_secret_, user_id, ttl, &ticket, &expires_at)) {
        finish_error(ctx, 500, "issue ws ticket failed");
        co_return;
    }
    JsonObj data;
    data.Str("ticket", ticket).I64("expires_at", expires_at);
    finish_json(ctx, 0, "ok", data.Dump());
}

// 查询用户公开信息（用于 Web 显示对方名字）：body {"user_id": 2} 或 {"account":"bob"}
co::Task<void> HttpApiServer::handleUserInfo(RequestContextPtr ctx) {
    const int64_t self_id = co_await Authenticate(ctx);
    if (self_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t user_id = 0;
    std::string account;
    JsonGetInt64Loose(j, "user_id", &user_id);
    JsonGetString(j, "account", &account);
    if (user_id <= 0 && account.empty()) {
        finish_error(ctx, 400, "user_id or account is required");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [found, user, err] =
        co_await co::Await<bool, User, std::string>([&](auto done) {
            if (user_id > 0) {
                deps_.users->GetUserById(series, user_id, std::move(done));
            } else {
                deps_.users->GetUserByAccount(series, account, std::move(done));
            }
        });
    if (!found) {
        if (err == "user not found") {
            finish_error(ctx, 404, "user not found");
        } else {
            LOG_WARN("get user info failed: {}", err);
            finish_error(ctx, 500, fmt::format("query user failed: {}", err));
        }
        co_return;
    }
    JsonObj data;
    data.I64("user_id", user.id).Str("name", user.name);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
