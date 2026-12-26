// HttpApiServer 会话域：单聊会话列表 / 历史 / 已读 / 未读。全部只读写 MySQL。
#include <algorithm>
#include <functional>
#include <limits>
#include <map>
#include <string>
#include <unordered_map>
#include <vector>

#include "hot_message.h"
#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "kafka_producer.h"
#include "logging.h"
#include "model.h"
#include "recent_window.h"
#include "zvcast.pb.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

void WriteHistoryJson(const RequestContextPtr& ctx,
                      const std::vector<std::string>& messages_raw) {
    std::string data = "{\"messages\":[";
    bool first = true;
    for (const auto& raw : messages_raw) {
        if (!first) data += ",";
        first = false;
        data += raw;
    }
    data += "]}";
    finish_json_raw(ctx, 0, "ok", data);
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

    SeriesWork* series = request_series(ctx);
    auto [ok, sessions, err] =
        co_await co::Await<bool, std::vector<Session>, std::string>(
            [&](auto done) {
                deps_.sessions->ListUserSingleSessions(series, user_id,
                                                       std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("list sessions failed: {}", err));
        co_return;
    }
    std::vector<UserGroupInfo> groups;
    if (deps_.groups) {
        auto [gok, loaded, gerr] =
            co_await co::Await<bool, std::vector<UserGroupInfo>, std::string>(
                [&](auto done) {
                    deps_.groups->ListUserGroups(series, user_id, std::move(done));
                });
        if (!gok) {
            finish_error(ctx, 500,
                         fmt::format("list user groups failed: {}", gerr));
            co_return;
        }
        groups = std::move(loaded);
    }

    struct ListEntry {
        std::string session_id;
        std::string session_type;
        int64_t peer_user_id{0};
        int64_t group_id{0};
        std::string name;
        int64_t last_msg_seq{0};
        int64_t join_seq{0};
    };
    std::vector<ListEntry> entries;
    entries.reserve(sessions.size() + groups.size());
    for (const auto& s : sessions) {
        const int64_t peer_id = (s.user1_id == user_id) ? s.user2_id : s.user1_id;
        if (peer_id <= 0) continue;
        entries.push_back(ListEntry{s.id, "single", peer_id, 0, "", s.last_msg_seq, 0});
    }
    for (const auto& g : groups) {
        entries.push_back(ListEntry{MakeGroupSessionId(g.gid), "group", 0, g.gid,
                                    g.name, g.last_msg_seq, g.join_seq});
    }

    // last_msg_seq = max(MySQL 已落盘水位, 热窗口最大 seq)。
    std::vector<RedisStore::HotQuery> hot_queries;
    hot_queries.reserve(entries.size());
    for (const auto& e : entries) {
        hot_queries.push_back({e.session_id, std::numeric_limits<int64_t>::max()});
    }
    std::map<std::string, RedisStore::HotBatchEntry> hot_map;
    if (!hot_queries.empty()) {
        auto hot_opt = co_await deps_.redis->GetHotBatch(series, hot_queries, 1);
        if (hot_opt) hot_map = std::move(*hot_opt);
    }

    // 批量取单聊对端用户名。
    std::vector<int64_t> peer_ids;
    for (const auto& e : entries) {
        if (e.session_type == "single" && e.peer_user_id > 0) {
            peer_ids.push_back(e.peer_user_id);
        }
    }
    std::unordered_map<int64_t, std::string> names;
    if (!peer_ids.empty()) {
        auto [nok, loaded, nerr] =
            co_await co::Await<bool, std::unordered_map<int64_t, std::string>,
                               std::string>([&](auto done) {
                deps_.users->GetUserNamesByIds(series, std::move(peer_ids),
                                               std::move(done));
            });
        if (nok) names = std::move(loaded);
        else LOG_WARN("list session peer names failed: {}", nerr);
    }

    JsonObj data;
    auto arr = data.Arr("sessions");
    for (const auto& e : entries) {
        int64_t last_seq = e.last_msg_seq;
        if (auto it = hot_map.find(e.session_id); it != hot_map.end()) {
            last_seq = std::max(last_seq, it->second.max_seq);
        }
        JsonVal entry = JsonVal::Object();
        JsonPutStr(&entry, "session_id", e.session_id);
        JsonPutStr(&entry, "session_type", e.session_type);
        JsonPutStr(&entry, "type", e.session_type);
        JsonPutI64(&entry, "peer_user_id", e.peer_user_id);
        std::string display_name = e.name;
        if (e.session_type == "single") {
            if (auto nit = names.find(e.peer_user_id); nit != names.end()) {
                display_name = nit->second;
            }
        }
        JsonPutStr(&entry, "peer_name", display_name);
        if (e.session_type == "group") {
            JsonPutI64(&entry, "group_id", e.group_id);
            JsonPutI64(&entry, "gid", e.group_id);
            JsonPutStr(&entry, "group_name", e.name);
            JsonPutI64(&entry, "join_seq", e.join_seq);
        }
        JsonPutI64(&entry, "last_msg_seq", last_seq);
        arr.PushBack(entry);
    }
    finish_json(ctx, 0, "ok", data.Dump());
}

// 读路径 = MySQL ∪ session:{sid}:recent：ACK 后还没落盘的消息也能在历史里立刻看到（G4）。
co::Task<void> HttpApiServer::handleHistory(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    int64_t join_seq = 0;
    if (!co_await CheckSessionAccessEx(ctx, user_id, session_id, &join_seq)) {
        co_return;
    }
    int64_t anchor_seq = 0;
    int limit = kDefaultHistoryLimit;
    JsonGetInt64(j, "anchor_seq", &anchor_seq);
    JsonGetInt(j, "limit", &limit);
    limit = NormalizeHistoryLimit(limit);

    SeriesWork* series = request_series(ctx);
    RedisStore::HiddenMap hidden;
    if (!co_await detail::LoadHiddenMap(deps_.redis, deps_.messages, series,
                                        user_id, &hidden)) {
        finish_error(ctx, 500, "load hidden messages failed");
        co_return;
    }
    const auto hidden_it = hidden.find(session_id);
    auto is_hidden = [&](int64_t seq) {
        return hidden_it != hidden.end() && hidden_it->second.count(seq) > 0;
    };

    auto hist = co_await conversations_.GetHistory(series, session_id,
                                                   anchor_seq, limit);
    if (!hist.ok) {
        finish_error(ctx, 500,
                     fmt::format("query history failed: {}", hist.err));
        co_return;
    }

    std::map<int64_t, std::string> by_seq;
    for (const auto& m : hist.messages) {
        if (m.msg_seq <= join_seq || is_hidden(m.msg_seq)) continue;
        by_seq[m.msg_seq] = MessageToHttpJson(m);
    }
    // 兼容旧热窗口（hotmsg）：群聊系统消息/未落盘撤回墓碑仍由它即时覆盖。
    auto hot = co_await deps_.redis->GetHotRangeDesc(series, session_id,
                                                     anchor_seq, limit);
    if (hot) {
        for (const auto& rec : hot->messages) {
            if (rec.seq <= join_seq || is_hidden(rec.seq)) continue;
            if (anchor_seq > 0 && rec.seq >= anchor_seq) continue;
            by_seq[rec.seq] = rec.json;
        }
    }
    // 取最新 limit 条，最终按 msg_seq 升序返回。
    std::vector<std::string> merged;
    merged.reserve(std::min<size_t>(by_seq.size(), static_cast<size_t>(limit)));
    for (auto it = by_seq.rbegin();
         it != by_seq.rend() && static_cast<int>(merged.size()) < limit;
         ++it) {
        merged.push_back(it->second);
    }
    std::reverse(merged.begin(), merged.end());
    WriteHistoryJson(ctx, merged);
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
    int64_t join_seq = 0;
    if (!co_await CheckSessionAccessEx(ctx, user_id, session_id, &join_seq)) {
        co_return;
    }

    SeriesWork* series = request_series(ctx);
    auto [old_ok, old_read, old_err] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.states->GetReadSeq(series, user_id, session_id,
                                     std::move(done));
        });
    if (!old_ok) {
        finish_error(ctx, 500, fmt::format("get read_seq failed: {}", old_err));
        co_return;
    }
    // 游标只升不降：没变化就不更新、也不推 read_sync。
    if (read_seq <= old_read) {
        finish_json(ctx, 0, "ok");
        co_return;
    }

    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.states->UpsertReadSeq(series, user_id, session_id, read_seq,
                                    std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("mark read failed: {}", err));
        co_return;
    }
    // 同步更新 Redis 读缓存（失败不影响 MySQL 权威值，下次 sync 会回源）。
    co_await deps_.redis->SetReadCache(series, user_id, session_id, read_seq);

    // 已读游标变化推给本人全部连接（其它端据此清零未读）。
    int64_t persisted = 0;
    auto [sok, session, serr] =
        co_await co::Await<bool, Session, std::string>([&](auto done) {
            deps_.sessions->GetSessionById(series, session_id, std::move(done));
        });
    (void)serr;
    if (sok) persisted = session.last_msg_seq;
    const int64_t hot_latest =
        co_await deps_.redis->GetHotLatest(series, session_id);
    const int64_t latest = std::max(persisted, hot_latest);
    const int64_t effective_read = std::max(read_seq, join_seq);
    int64_t unread =
        latest > effective_read ? latest - effective_read : 0;
    const int64_t special = co_await deps_.redis->CountSpecialSeqsAfter(
        series, session_id, effective_read);
    if (special > 0) unread = std::max<int64_t>(0, unread - special);

    if (deps_.producer) {
        PushToCometRequest record;
        record.set_kind(PUSH_KIND_READ_SYNC);
        record.set_scene(SCENE_SINGLE);
        auto* rs = record.mutable_read_sync();
        rs->set_user_id(user_id);
        rs->set_session_id(session_id);
        rs->set_read_seq(read_seq);
        rs->set_unread(unread);
        record.add_targets()->set_user_id(user_id);
        std::string payload;
        if (record.SerializeToString(&payload)) {
            const bool sent = co_await co::Await<bool>([&](auto done) {
                deps_.producer->Produce(series, session_id, payload,
                                        std::move(done));
            });
            if (!sent) {
                LOG_WARN("read_sync produce failed session={} uid={}",
                         session_id, user_id);
            }
        }

        // 单聊已读回执：只推给会话对端；不影响任何 seq / 未读数。
        int64_t peer_id = 0;
        if (const auto peers = ParseSingleSessionPeers(session_id)) {
            const UserId self{user_id};
            if (self == peers->low) peer_id = peers->high.value();
            else if (self == peers->high) peer_id = peers->low.value();
        }
        if (peer_id > 0 && peer_id != user_id) {
            PushToCometRequest receipt;
            receipt.set_kind(PUSH_KIND_READ_RECEIPT);
            receipt.set_scene(SCENE_SINGLE);
            receipt.set_to_user_id(peer_id);
            auto* rr = receipt.mutable_read_receipt();
            rr->set_reader(user_id);
            rr->set_session_id(session_id);
            rr->set_read_seq(read_seq);
            receipt.add_targets()->set_user_id(peer_id);
            std::string receipt_payload;
            if (receipt.SerializeToString(&receipt_payload)) {
                const bool sent = co_await co::Await<bool>([&](auto done) {
                    deps_.producer->Produce(series, session_id, receipt_payload,
                                            std::move(done));
                });
                if (!sent) {
                    LOG_WARN("read_receipt produce failed session={} reader={}",
                             session_id, user_id);
                }
            }
        }
    }
    finish_json(ctx, 0, "ok");
}

// 仅自己删除：不占序号，只写 user_message_hidden；不影响对方。
co::Task<void> HttpApiServer::handleDeleteMessage(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    int64_t msg_seq = 0;
    if (!JsonGetInt64Loose(j, "msg_seq", &msg_seq) || msg_seq <= 0) {
        finish_error(ctx, 400, "msg_seq must be positive");
        co_return;
    }
    int64_t join_seq = 0;
    if (!co_await CheckSessionAccessEx(ctx, user_id, session_id, &join_seq)) {
        co_return;
    }

    SeriesWork* series = request_series(ctx);
    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.messages->HideForUser(series, user_id, session_id, msg_seq,
                                    std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("delete message failed: {}", err));
        co_return;
    }
    co_await deps_.redis->AddHiddenCache(series, user_id, session_id, msg_seq);
    JsonObj data;
    data.Str("session_id", session_id).I64("msg_seq", msg_seq);
    finish_json(ctx, 0, "ok", data.Dump());
}

// 未读 = max(persisted - read_seq, 0)。persisted 是 session.last_msg_seq（已落盘水位），
// 刚发出还在 Kafka 里的号不计。会话列表逐个调用这个接口（N+1，缺口 G8）。
co::Task<void> HttpApiServer::handleUnread(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    JsonDoc j;
    std::string session_id;
    if (!ReadSessionId(ctx, &j, &session_id)) co_return;
    int64_t join_seq = 0;
    if (!co_await CheckSessionAccessEx(ctx, user_id, session_id, &join_seq)) {
        co_return;
    }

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
    int64_t latest = sok ? session.last_msg_seq : 0;
    // 与 /api/sync 口径一致：ACK 后未落盘的消息也从热窗口计入，避免未读抖动。
    const int64_t hot_latest = co_await deps_.redis->GetHotLatest(series, session_id);
    if (hot_latest > latest) latest = hot_latest;
    const int64_t effective_read = std::max(read_seq, join_seq);
    int64_t unread =
        latest > effective_read ? latest - effective_read : 0;
    // 撤回控制消息与被撤回的原消息不计入未读。
    const int64_t special = co_await deps_.redis->CountSpecialSeqsAfter(
        series, session_id, effective_read);
    if (special > 0) unread = std::max<int64_t>(0, unread - special);
    JsonObj data;
    data.I64("unread", unread);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
