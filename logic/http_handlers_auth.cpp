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

    // PBKDF2 在 workflow 计算队列执行，不占 HTTP handler 线程。
    auto hashed = co_await HashPasswordOnCompute(series, password,
                                                 password_iterations_);
    if (!hashed.ok) {
        finish_error(ctx, 500,
                     fmt::format("hash password failed: {}", hashed.error));
        co_return;
    }

    auto [created, user_id, create_err] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.users->CreateUser(series, account, name, hashed.hash,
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

    auto [found, user, err] =
        co_await co::Await<bool, User, std::string>([&](auto done) {
            deps_.users->GetUserByAccount(series, account, std::move(done));
        });
    (void)err;

    // 账号不存在时也用占位哈希跑一次等价 PBKDF2 校验；错误码与提示完全相同，
    // 避免通过响应码或耗时枚举已注册账号。
    const std::string& stored_hash =
        found ? user.password_hash : dummy_password_hash_;
    PasswordVerification verified =
        co_await VerifyPasswordOnCompute(series, password, stored_hash,
                                         password_iterations_);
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

    // 平滑迁移：旧 32 位 hex 登录成功后升级为 PBKDF2；迭代次数调高后同理。
    if (verified.needs_upgrade && !verified.upgraded_hash.empty()) {
        auto [uok, uerr] = co_await co::Await<bool, std::string>([&](auto done) {
            deps_.users->UpdatePasswordHash(series, user.id,
                                            verified.upgraded_hash,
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
