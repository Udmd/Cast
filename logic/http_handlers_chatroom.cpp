// 聊天室管理接口：新建聊天室（普通登录用户 / 管理员路径）。
#include <algorithm>
#include <cctype>
#include <string>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "logging.h"
#include "model.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

bool ReadRoomId(const JsonDoc& j, int64_t* room_id) {
    if (!room_id) return false;
    for (const char* key : {"room_id", "roomId", "id"}) {
        int64_t v = 0;
        if (JsonGetInt64Loose(j, key, &v) && v > 0) {
            *room_id = v;
            return true;
        }
    }
    return false;
}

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


co::Task<void> HttpApiServer::handleChatroomJoin(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    int64_t room_id = 0;
    if (!ParseJsonObject(ctx->body, &j) || !ReadRoomId(j, &room_id)) {
        finish_error(ctx, 400, "room_id required");
        co_return;
    }
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, room, err] =
        co_await co::Await<bool, Chatroom, std::string>([&](auto done) {
            deps_.rooms->GetRoomById(series, room_id, std::move(done));
        });
    if (!ok) {
        if (err == "room not found") {
            finish_error(ctx, 404, "room not found");
        } else {
            finish_error(ctx, 500, fmt::format("query room failed: {}", err));
        }
        co_return;
    }
    auto [joined, join_err] =
        co_await co::Await<bool, std::string>([&](auto done) {
            deps_.rooms->JoinRoom(series, room_id, user_id, std::move(done));
        });
    if (!joined) {
        finish_error(ctx, 500, fmt::format("join room failed: {}", join_err));
        co_return;
    }
    JsonObj data;
    data.I64("room_id", room.room_id)
        .Str("name", room.name)
        .I64("owner_id", room.owner_id)
        .Bool("joined", true);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleChatroomUnsubscribe(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    int64_t room_id = 0;
    if (!ParseJsonObject(ctx->body, &j) || !ReadRoomId(j, &room_id)) {
        finish_error(ctx, 400, "room_id required");
        co_return;
    }
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.rooms->LeaveRoom(series, room_id, user_id, std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500,
                     fmt::format("unsubscribe room failed: {}", err));
        co_return;
    }
    JsonObj data;
    data.I64("room_id", room_id).Bool("unsubscribed", true);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleChatroomList(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, rooms, err] = co_await co::Await<bool, std::vector<UserRoomInfo>,
                                               std::string>([&](auto done) {
        deps_.rooms->ListUserRooms(series, user_id, std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("list rooms failed: {}", err));
        co_return;
    }
    JsonObj data;
    auto arr = data.Arr("rooms");
    for (const auto& info : rooms) {
        const Chatroom& r = info.room;
        JsonVal entry = JsonVal::Object();
        JsonPutI64(&entry, "room_id", r.room_id);
        JsonPutI64(&entry, "id", r.room_id);
        JsonPutStr(&entry, "session_id", MakeRoomSessionId(RoomId{r.room_id}));
        JsonPutStr(&entry, "name", r.name);
        JsonPutStr(&entry, "description", r.description);
        JsonPutI64(&entry, "owner_id", r.owner_id);
        JsonPutI64(&entry, "max_members", r.max_members);
        JsonPutI64(&entry, "created_at", r.created_at);
        JsonPutI64(&entry, "last_msg_seq", info.last_msg_seq);
        arr.PushBack(entry);
    }
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleChatroomOnlineCount(
    RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    int64_t room_id = 0;
    if (!ParseJsonObject(ctx->body, &j) || !ReadRoomId(j, &room_id)) {
        finish_error(ctx, 400, "room_id required");
        co_return;
    }
    if (!deps_.redis) {
        finish_error(ctx, 500, "room online count unavailable");
        co_return;
    }
    const auto count = co_await deps_.redis->GetRoomOnlineCount(
        request_series(ctx), room_id);
    if (!count) {
        // 绝不回退成 MySQL 订阅人数：Redis 失败直接 500。
        finish_error(ctx, 500, "query room online count failed");
        co_return;
    }
    JsonObj data;
    data.I64("room_id", room_id).I64("online_count", *count).I64("online",
                                                                *count);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
