// 管理端 HTTP 接口：管理员建房（事务 + owner role=2）、房间分页、全站/房间广播。
#include <algorithm>
#include <cctype>
#include <chrono>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "kafka_producer.h"
#include "logging.h"
#include "model.h"
#include "zvcast.pb.h"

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

std::string Trim(std::string s) {
    size_t b = 0;
    while (b < s.size() && std::isspace(static_cast<unsigned char>(s[b]))) ++b;
    size_t e = s.size();
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) --e;
    return s.substr(b, e - b);
}

std::string RandomHex(size_t bytes) {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    static const char hex[] = "0123456789abcdef";
    std::string out;
    out.reserve(bytes * 2);
    for (size_t i = 0; i < bytes; ++i) {
        const uint32_t v = static_cast<uint32_t>(rng() & 0xff);
        out.push_back(hex[(v >> 4) & 0x0f]);
        out.push_back(hex[v & 0x0f]);
    }
    return out;
}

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

}  // namespace

co::Task<void> HttpApiServer::handleAdminChatroomCreate(RequestContextPtr ctx) {
    const int64_t admin_uid = co_await RequireAdmin(ctx);
    if (admin_uid <= 0) co_return;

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
    int64_t owner_id = admin_uid;
    int64_t parsed_owner = 0;
    if (JsonGetInt64Loose(j, "owner_id", &parsed_owner) && parsed_owner > 0) {
        owner_id = parsed_owner;
    }
    int64_t max_members = 0;
    if (!JsonGetInt64Loose(j, "max_members", &max_members)) {
        JsonGetInt64Loose(j, "maxMembers", &max_members);
    }
    if (max_members < 0 || max_members > 100000) {
        finish_error(ctx, 400, "invalid max_members");
        co_return;
    }
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }

    SeriesWork* series = request_series(ctx);
    auto [ok, room, err] =
        co_await co::Await<bool, Chatroom, std::string>([&](auto done) {
            deps_.rooms->CreateRoomWithOwnerRole(
                series, name, description, owner_id,
                static_cast<int>(max_members), std::move(done));
        });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("create chatroom failed: {}", err));
        co_return;
    }
    JsonObj data;
    data.I64("room_id", room.room_id)
        .Str("name", room.name)
        .I64("owner_id", room.owner_id)
        .I64("max_members", room.max_members);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleAdminChatroomList(RequestContextPtr ctx) {
    const int64_t admin_uid = co_await RequireAdmin(ctx);
    if (admin_uid <= 0) co_return;

    int64_t offset = 0;
    int64_t limit = 20;
    if (!ctx->body.empty()) {
        JsonDoc j;
        if (!ParseJsonObject(ctx->body, &j)) {
            finish_error(ctx, 400, "invalid json body");
            co_return;
        }
        JsonGetInt64Loose(j, "offset", &offset);
        JsonGetInt64Loose(j, "limit", &limit);
    }
    if (offset < 0) offset = 0;
    if (limit <= 0) limit = 20;
    if (limit > 200) limit = 200;
    if (!deps_.rooms) {
        finish_error(ctx, 500, "room store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, rooms, total, err] =
        co_await co::Await<bool, std::vector<Chatroom>, int64_t, std::string>(
            [&](auto done) {
                deps_.rooms->ListRooms(series, offset, static_cast<int>(limit),
                                       std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("list chatrooms failed: {}", err));
        co_return;
    }
    JsonObj data;
    data.I64("total", total).I64("offset", offset).I64("limit", limit);
    auto arr = data.Arr("rooms");
    for (const auto& r : rooms) {
        JsonVal entry = JsonVal::Object();
        JsonPutI64(&entry, "room_id", r.room_id);
        JsonPutI64(&entry, "id", r.room_id);
        JsonPutStr(&entry, "session_id", MakeRoomSessionId(RoomId{r.room_id}));
        JsonPutStr(&entry, "name", r.name);
        JsonPutStr(&entry, "description", r.description);
        JsonPutI64(&entry, "owner_id", r.owner_id);
        JsonPutI64(&entry, "max_members", r.max_members);
        JsonPutI64(&entry, "created_at", r.created_at);
        arr.PushBack(entry);
    }
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleAdminBroadcast(RequestContextPtr ctx) {
    const int64_t admin_uid = co_await RequireAdmin(ctx);
    if (admin_uid <= 0) co_return;

    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    std::string scope;
    JsonGetString(j, "scope", &scope);
    std::string text;
    JsonGetString(j, "text", &text);
    int64_t room_id = 0;
    const bool has_room = ReadRoomId(j, &room_id);
    const bool is_all = (scope == "all");
    const bool is_room = (scope == "chatroom" || scope == "room");
    if (!is_all && !is_room) {
        finish_error(ctx, 400, "scope must be all or chatroom");
        co_return;
    }
    if (text.empty()) {
        finish_error(ctx, 400, "text is required");
        co_return;
    }
    if (is_room && (!has_room || room_id <= 0)) {
        finish_error(ctx, 400, "room_id is required");
        co_return;
    }

    const int64_t now_ms = NowMs();
    const std::string task_id =
        fmt::format("bcast-{}-{}", now_ms, RandomHex(4));

    // 浏览器推送帧：{"type":"system_broadcast","scope":"all|room","room_id"?, "content":{"text":...}}
    JsonObj frame;
    frame.Str("type", "system_broadcast").Str("scope", is_room ? "room" : "all");
    if (is_room) frame.I64("room_id", room_id);
    JsonPutTextObj(&frame.Raw(), text);
    const std::string content_json = frame.Dump();

    SeriesWork* series = request_series(ctx);
    // scope=all 始终走 broadcast_task；scope=chatroom 在扩散模式走 broadcast_task，
    // 定向兼容模式则直接按 room:{rid}:nodes 产 push_only（不落盘、不发号）。
    const bool use_broadcast_topic = is_all || room_fanout_broadcast_;
    if (use_broadcast_topic) {
        if (!deps_.broadcast_producer) {
            finish_error(ctx, 500, "broadcast producer unavailable");
            co_return;
        }
        BroadcastTaskRequest task;
        task.set_task_id(task_id);
        task.set_scope(is_room ? "room" : "all");
        if (is_room) task.set_room_id(room_id);
        task.set_content_json(content_json);
        task.set_text(text);
        std::string payload;
        if (!task.SerializeToString(&payload)) {
            finish_error(ctx, 500, "serialize broadcast failed");
            co_return;
        }
        const bool sent = co_await co::Await<bool>([&](auto done) {
            deps_.broadcast_producer->Produce(series, task_id, payload,
                                              std::move(done));
        });
        if (!sent) {
            finish_error(ctx, 500, "produce broadcast failed");
            co_return;
        }
    } else {
        if (!deps_.producer || !deps_.redis) {
            finish_error(ctx, 500, "broadcast producer unavailable");
            co_return;
        }
        auto nodes = co_await deps_.redis->GetRoomNodes(series, room_id);
        if (!nodes) {
            finish_error(ctx, 500, "query room nodes failed");
            co_return;
        }
        ChatMessage cm;
        cm.set_msg_id(task_id);
        cm.set_session_id("broadcast");
        cm.set_msg_seq(0);
        cm.set_sender_id(0);
        cm.set_timestamp_ms(now_ms);
        cm.set_msg_type(MSG_TYPE_BROADCAST);
        cm.set_content_json(content_json);
        std::vector<KafkaProducer::Record> records;
        records.reserve(nodes->size());
        for (const auto& comet_id : *nodes) {
            if (comet_id.empty()) continue;
            PushToCometRequest req;
            *req.mutable_message() = cm;
            req.set_comet_id(comet_id);
            req.set_scene(SCENE_CHATROOM);
            req.set_room_id(room_id);
            req.set_push_only(true);
            std::string payload;
            if (!req.SerializeToString(&payload)) continue;
            records.emplace_back("broadcast", std::move(payload));
        }
        if (!records.empty()) {
            const bool sent = co_await co::Await<bool>([&](auto done) {
                deps_.producer->ProduceBatch(series, records, std::move(done));
            });
            if (!sent) {
                finish_error(ctx, 500, "produce broadcast failed");
                co_return;
            }
        }
    }

    JsonObj data;
    data.Str("task_id", task_id).Str("scope", is_room ? "room" : "all");
    if (is_room) data.I64("room_id", room_id);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
