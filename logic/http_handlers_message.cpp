// HttpApiServer 会话域：单聊会话列表 / 历史 / 已读 / 未读。全部只读写 MySQL。
#include <string>
#include <vector>

#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "model.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

void WriteHistoryJson(const RequestContextPtr& ctx,
                      const std::vector<Message>& msgs) {
    JsonObj data;
    auto messages = data.Arr("messages");
    for (const auto& m : msgs) {
        JsonVal entry = JsonVal::Object();
        JsonPutStr(&entry, "msg_id", m.msg_id);
        JsonPutStr(&entry, "client_msg_id", m.client_msg_id);
        JsonPutI64(&entry, "msg_seq", m.msg_seq);
        JsonPutI64(&entry, "sender_id", m.sender_id);
        JsonPutI64(&entry, "timestamp_ms", m.timestamp_ms);
        JsonPutStr(&entry, "msg_type", m.msg_type);
        JsonDoc nested;
        if (!m.content_json.empty() && JsonParse(m.content_json, &nested)) {
            JsonPutVal(&entry, "content", std::move(nested));
        } else {
            JsonPutStr(&entry, "content", m.content_json);
        }
        messages.PushBack(entry);
    }
    finish_json(ctx, 0, "ok", data.Dump());
}

// 解析 body 并取出 session_id。失败已回 400。
bool ReadSessionId(const RequestContextPtr& ctx, JsonDoc* j,
                   std::string* session_id) {
    if (!ParseJsonObject(ctx->body, j) ||
        !JsonGetString(*j, "session_id", session_id) || session_id->empty()) {
        finish_error(ctx, 400, "session_id required");
        return false;
    }
    return true;
}

}  // namespace

co::Task<void> HttpApiServer::handleSingleSessionList(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    auto [ok, sessions, err] =
        co_await co::Await<bool, std::vector<Session>, std::string>(
            [&](auto done) {
                deps_.sessions->ListUserSingleSessions(request_series(ctx), user_id,
                                                       std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("list sessions failed: {}", err));
        co_return;
    }
    JsonObj data;
    auto arr = data.Arr("sessions");
    for (const auto& s : sessions) {
        const int64_t peer_id = (s.user1_id == user_id) ? s.user2_id : s.user1_id;
        if (peer_id <= 0) continue;
        JsonVal entry = JsonVal::Object();
        JsonPutStr(&entry, "session_id", s.id);
        JsonPutI64(&entry, "peer_user_id", peer_id);
        JsonPutI64(&entry, "last_msg_seq", s.last_msg_seq);
        arr.PushBack(entry);
    }
    finish_json(ctx, 0, "ok", data.Dump());
}

// 只读 MySQL：消息还在 Kafka / Job 里没落盘时，这里看不到（缺口 G4，v0.3 修）。
co::Task<void> HttpApiServer::handleHistory(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    if (!CheckSessionAccess(ctx, user_id, session_id)) co_return;
    int64_t anchor_seq = 0;
    int limit = 20;
    JsonGetInt64(j, "anchor_seq", &anchor_seq);
    JsonGetInt(j, "limit", &limit);

    auto [ok, msgs, err] =
        co_await co::Await<bool, std::vector<Message>, std::string>(
            [&](auto done) {
                deps_.messages->ListMessages(request_series(ctx), session_id,
                                             anchor_seq, limit, std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("query history failed: {}", err));
        co_return;
    }
    WriteHistoryJson(ctx, msgs);
}

co::Task<void> HttpApiServer::handleMarkRead(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    int64_t read_seq = 0;
    if (!JsonGetInt64(j, "read_seq", &read_seq) || read_seq <= 0) {
        finish_error(ctx, 400, "read_seq must be positive");
        co_return;
    }
    if (!CheckSessionAccess(ctx, user_id, session_id)) co_return;

    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.states->UpsertReadSeq(request_series(ctx), user_id, session_id,
                                    read_seq, std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("mark read failed: {}", err));
        co_return;
    }
    finish_json(ctx, 0, "ok");
}

// 未读 = max(persisted - read_seq, 0)。persisted 是 session.last_msg_seq（已落盘水位），
// 刚发出还在 Kafka 里的号不计。会话列表逐个调用这个接口（N+1，缺口 G8）。
co::Task<void> HttpApiServer::handleUnread(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    if (!CheckSessionAccess(ctx, user_id, session_id)) co_return;

    SeriesWork* series = request_series(ctx);
    auto [rok, read_seq, rerr] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.states->GetReadSeq(series, user_id, session_id, std::move(done));
        });
    if (!rok) {
        finish_error(ctx, 500, fmt::format("get read_seq failed: {}", rerr));
        co_return;
    }
    // 会话行还不存在（第一条消息没落盘）时 ok=false，按 persisted=0 处理。
    auto [sok, session, serr] =
        co_await co::Await<bool, Session, std::string>([&](auto done) {
            deps_.sessions->GetSessionById(series, session_id, std::move(done));
        });
    (void)serr;
    const int64_t persisted = sok ? session.last_msg_seq : 0;
    JsonObj data;
    data.I64("unread", persisted > read_seq ? persisted - read_seq : 0);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
