// 聊天室管理接口：新建聊天室（普通登录用户 / 管理员路径）。
#include <algorithm>
#include <cctype>
#include <string>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "model.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

std::string Trim(std::string s) {
    size_t b = 0;
    while (b < s.size() && std::isspace(static_cast<unsigned char>(s[b]))) ++b;
    size_t e = s.size();
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) --e;
    return s.substr(b, e - b);
}

}  // namespace

co::Task<void> HttpApiServer::handleChatroomCreate(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    // 管理员路径：/api/admin/chatroom/create 仅管理员可调用。
    if (ctx->path.rfind("/api/admin/", 0) == 0) {
        bool is_admin = admin_ids_.count(user_id) > 0;
        if (!is_admin) {
            is_admin = co_await deps_.redis->GetAdminFlag(request_series(ctx),
                                                          user_id);
        }
        if (!is_admin) {
            finish_error(ctx, 403, "forbidden: admin only");
            co_return;
        }
    }

    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    std::string name;
    std::string description;
    JsonGetString(j, "name", &name);
    name = Trim(name);
    JsonGetString(j, "description", &description);
    description = Trim(description);
    if (name.empty()) {
        finish_error(ctx, 400, "name is required");
        co_return;
    }
    int64_t max_members = 0;
    if (!JsonGetInt64Loose(j, "max_members", &max_members)) {
        JsonGetInt64Loose(j, "maxMembers", &max_members);
    }
    if (max_members < 0) {
        finish_error(ctx, 400, "max_members must be positive");
        co_return;
    }
    if (max_members > 100000) {
        finish_error(ctx, 400, "max_members is too large");
        co_return;
    }
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, room, err] =
        co_await co::Await<bool, Chatroom, std::string>([&](auto done) {
            deps_.rooms->CreateRoom(series, name, description, user_id,
                                    static_cast<int>(max_members),
                                    std::move(done));
        });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("create chatroom failed: {}", err));
        co_return;
    }
    JsonObj data;
    data.I64("room_id", room.room_id)
        .Str("name", room.name)
        .Str("description", room.description)
        .I64("owner_id", room.owner_id)
        .I64("max_members", room.max_members)
        .I64("created_at", room.created_at);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
