// HttpApiServer 认证域：注册 / 登录。登录态是 Redis token:<token> → uid，TTL 24h。
#include <string>
#include <tuple>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "logging.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

// password 是前端 MD5 后的值（教学简化，v0.6 改为服务端加盐慢哈希）。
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

    auto [created, user_id, create_err] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.users->CreateUser(series, account, name, password,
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

    auto [found, user, err] =
        co_await co::Await<bool, User, std::string>([&](auto done) {
            deps_.users->GetUserByAccount(request_series(ctx), account,
                                          std::move(done));
        });
    (void)err;
    if (!found) {
        finish_error(ctx, 404, "user not found, please register first");
        co_return;
    }
    if (user.password_hash != password) {
        finish_error(ctx, 401, "invalid password");
        co_return;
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
