// POST /api/sync：多端/断线增量补拉。
//
// 入参：{session_id: max_seq} 映射（可为空表示首次）。为兼容不同客户端封装，
// 映射既可以放在顶层，也可以放在 {"sessions": {...}} / {"cursors": {...}} 里。
// 出参：data.sessions = [{session_id, latest_seq, read_seq, unread, has_more,
//                         messages: [Message...]}]，只返回有新消息的会话。
//
// 每个会话的 messages 按 msg_seq 升序，最多 N 条（N = sync_max_messages）。
// 超过 N 条时返回的是**最新** N 条并置 has_more=true，客户端用
// /api/session/history 以 messages[0].msg_seq 为 anchor_seq 向前翻页。
//
// 读路径 = Redis 热窗口 ∪ MySQL 合并去重（按 msg_seq），避免 ACK 后落盘延迟
// 导致补拉缺消息。MySQL 侧用一条会话批量查询 + 一条 UNION ALL 消息查询，
// 200 个会话也只有固定的几次往返。
#include <algorithm>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "hot_message.h"
#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "logging.h"
#include "model.h"
#include "redis_store.h"

namespace zvcast {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;
using ::zvcast::net::request_series;
using namespace detail;

namespace {

bool IsOwnSession(const std::string& session_id, int64_t user_id) {
    const auto peers = ParseSingleSessionPeers(session_id);
    if (!peers) return false;
    const UserId self{user_id};
    return self == peers->low || self == peers->high;
}

bool ReadCursorValue(const JsonVal& v, int64_t* out) {
    if (!out) return false;
    int64_t n = 0;
    if (v.NumberAsInt64(&n)) {
        *out = n > 0 ? n : 0;
        return true;
    }
    if (v.IsString() && JsonParseInt64Text(v.AsString(), &n)) {
        *out = n > 0 ? n : 0;
        return true;
    }
    if (v.IsObject()) {
        for (const char* key : {"max_seq", "last_seq", "cursor", "max_cursor"}) {
            if (v.GetInt64Loose(key, &n)) {
                *out = n > 0 ? n : 0;
                return true;
            }
        }
    }
    return false;
}

void PutCursor(const std::string& session_id, int64_t seq, int64_t user_id,
               std::unordered_map<std::string, int64_t>* cursors) {
    if (!cursors || !IsOwnSession(session_id, user_id)) return;
    cursors->emplace(session_id, seq > 0 ? seq : 0);
}

bool ParseCursorMap(const JsonVal& map, int64_t user_id,
                    std::unordered_map<std::string, int64_t>* cursors) {
    if (!map.IsObject()) return false;
    const json_value_t* raw = map.RawPtr();
    const char* name = nullptr;
    const json_value_t* member = nullptr;
    json_object_for_each(name, member, json_value_object(raw)) {
        if (!name) continue;
        const std::string sid(name);
        if (!IsOwnSession(sid, user_id)) continue;
        const JsonVal v = JsonVal::CopyOf(member);
        int64_t seq = 0;
        if (!ReadCursorValue(v, &seq)) continue;
        PutCursor(sid, seq, user_id, cursors);
    }
    return true;
}

bool ParseCursorArray(const JsonVal& arr, int64_t user_id,
                      std::unordered_map<std::string, int64_t>* cursors) {
    if (!arr.IsArray()) return false;
    const json_value_t* item = nullptr;
    json_array_for_each(item, json_value_array(arr.RawPtr())) {
        const JsonVal obj = JsonVal::CopyOf(item);
        if (!obj.IsObject()) continue;
        std::string sid;
        if (!JsonGetString(obj, "session_id", &sid) || sid.empty()) continue;
        int64_t seq = 0;
        for (const char* key :
             {"max_seq", "last_seq", "max_cursor", "cursor"}) {
            if (JsonGetInt64Loose(obj, key, &seq)) break;
        }
        PutCursor(sid, seq, user_id, cursors);
    }
    return true;
}

bool ParseSyncCursors(const std::string& body, int64_t user_id,
                      std::unordered_map<std::string, int64_t>* cursors) {
    if (body.empty()) return true;
    JsonDoc root;
    if (!JsonParse(body, &root) || !root.IsObject()) return false;

    // 兼容 {"sessions": {...}} / {"cursors": {...}} 包装；也接受顶层直接是映射。
    for (const char* key : {"sessions", "cursors", "max_seqs",
                            "session_max_seqs"}) {
        if (!root.Has(key)) continue;
        const JsonVal v = root.Get(key);
        if (v.IsObject()) return ParseCursorMap(v, user_id, cursors);
        if (v.IsArray()) return ParseCursorArray(v, user_id, cursors);
    }
    return ParseCursorMap(root, user_id, cursors);
}

struct SyncCandidate {
    int64_t persisted{0};
    int64_t read_seq{0};
    int64_t join_seq{0};  // 群聊入群水位：更早历史不可见
};

struct SyncChanged {
    std::string session_id;
    int64_t cursor{0};
    int64_t persisted{0};
    int64_t read_seq{0};
    int64_t latest{0};
    int64_t join_seq{0};
};

// 热窗口是否已经完整覆盖需要的增量（从而免掉 MySQL 回源）。
// 返回的消息是 ZREVRANGEBYSCORE 的降序结果：必须从 latest 连续递减；
// 数量不足 fetch_limit 时表示热窗口里 >cursor 的消息已全部拿到，还需恰好覆盖
// (cursor, latest] 全部 seq；数量等于 fetch_limit 时最新 N+1 条连续即可。
bool HotCoversIncrement(const std::vector<RedisStore::HotMessageJson>& msgs,
                        int64_t hot_max, int64_t cursor, int64_t latest,
                        int fetch_limit) {
    if (hot_max != latest) return false;
    if (latest <= cursor) return true;
    const size_t count = msgs.size();
    if (count == 0) return false;
    if (msgs.front().seq != latest) return false;
    for (size_t i = 1; i < count; ++i) {
        if (msgs[i].seq != msgs[i - 1].seq - 1) return false;
    }
    if (static_cast<int>(count) == fetch_limit) return true;
    return static_cast<int64_t>(count) == latest - cursor;
}

}  // namespace

co::Task<void> HttpApiServer::handleSync(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;

    std::unordered_map<std::string, int64_t> cursors;
    if (!ParseSyncCursors(ctx->body, user_id, &cursors)) {
        finish_error(ctx, 400,
                     R"(invalid sync body, expect {session_id: max_seq})");
        co_return;
    }

    SeriesWork* series = request_series(ctx);

    // 1. 已读游标 + 仅自己删除集合：同一 HASH read:<uid> 一次 Redis 往返读回；
    // 哪部分首次未加载就各自从 MySQL 回填一次。
    std::unordered_map<std::string, int64_t> reads;
    RedisStore::HiddenMap hidden;
    bool groups_loaded = false;
    std::vector<int64_t> cached_group_gids;
    auto cached = co_await deps_.redis->GetSyncCache(series, user_id);
    if (cached) {
        reads = std::move(cached->reads);
        hidden = std::move(cached->hidden);
        groups_loaded = cached->groups_loaded;
        cached_group_gids = std::move(cached->group_gids);
        if (!cached->reads_loaded || !cached->hidden_loaded) {
            // markers 可能单独缺失，下面按需回填。
            if (!cached->reads_loaded) {
                auto [rok, db_reads, rerr] =
                    co_await co::Await<bool,
                                       std::unordered_map<std::string, int64_t>,
                                       std::string>([&](auto done) {
                        deps_.states->ListReadSeqs(series, user_id,
                                                   std::move(done));
                    });
                if (!rok) {
                    finish_error(ctx, 500,
                                 fmt::format("list read seqs failed: {}", rerr));
                    co_return;
                }
                reads = std::move(db_reads);
                co_await deps_.redis->SaveReadCache(series, user_id, reads);
            }
            if (!cached->hidden_loaded) {
                auto [hok, rows, herr] =
                    co_await co::Await<bool,
                                       std::vector<std::pair<std::string, int64_t>>,
                                       std::string>([&](auto done) {
                        deps_.messages->ListHiddenForUser(series, user_id,
                                                          std::move(done));
                    });
                if (!hok) {
                    finish_error(ctx, 500,
                                 fmt::format("load hidden messages failed: {}", herr));
                    co_return;
                }
                hidden.clear();
                for (const auto& [sid, seq] : rows) {
                    if (!sid.empty() && seq > 0) hidden[sid].insert(seq);
                }
                co_await deps_.redis->SaveHiddenCache(series, user_id, hidden);
            }
        }
    } else {
        auto [rok, db_reads, rerr] =
            co_await co::Await<bool, std::unordered_map<std::string, int64_t>,
                               std::string>([&](auto done) {
                deps_.states->ListReadSeqs(series, user_id, std::move(done));
            });
        if (!rok) {
            finish_error(ctx, 500,
                         fmt::format("list read seqs failed: {}", rerr));
            co_return;
        }
        reads = std::move(db_reads);
        co_await deps_.redis->SaveReadCache(series, user_id, reads);
        auto [hok, rows, herr] =
            co_await co::Await<bool,
                               std::vector<std::pair<std::string, int64_t>>,
                               std::string>([&](auto done) {
                deps_.messages->ListHiddenForUser(series, user_id,
                                                  std::move(done));
            });
        if (!hok) {
            finish_error(ctx, 500,
                         fmt::format("load hidden messages failed: {}", herr));
            co_return;
        }
        for (const auto& [sid, seq] : rows) {
            if (!sid.empty() && seq > 0) hidden[sid].insert(seq);
        }
        co_await deps_.redis->SaveHiddenCache(series, user_id, hidden);
    }

    const int max_msgs =
        sync_max_messages_ > 0 ? sync_max_messages_ : 100;
    const int fetch_limit = max_msgs + 1;  // 多取一条判断 has_more

    std::map<std::string, SyncCandidate> candidates;
    auto merge_sessions = [&](const std::vector<Session>& sessions) {
        for (const auto& s : sessions) {
            int64_t read = 0;
            if (auto it = reads.find(s.id); it != reads.end()) read = it->second;
            auto it = candidates.find(s.id);
            if (it == candidates.end()) {
                candidates[s.id] = SyncCandidate{s.last_msg_seq, read};
            } else {
                it->second.persisted = s.last_msg_seq;
                it->second.read_seq = read;
            }
        }
    };
    auto query_mysql_sessions =
        [&](std::vector<Session>* out) -> co::Task<bool> {
        auto [sok, sessions, serr] =
            co_await co::Await<bool, std::vector<Session>, std::string>(
                [&](auto done) {
                    deps_.sessions->ListUserSingleSessions(series, user_id,
                                                           std::move(done));
                });
        if (!sok) {
            LOG_ERROR("sync list sessions failed uid={} err={}", user_id, serr);
            co_return false;
        }
        *out = std::move(sessions);
        co_return true;
    };

    // 2. 热会话索引：覆盖还没落盘的新会话（session 行尚未创建）与刚发出的消息。
    auto hot_sessions = co_await deps_.redis->GetHotSessions(series, user_id);
    std::vector<std::string> hot_sids;
    if (!hot_sessions) {
        LOG_WARN("sync GetHotSessions failed uid={}", user_id);
    } else {
        for (const auto& sid : *hot_sessions) {
            if (sid.empty() || !IsOwnSession(sid, user_id)) continue;
            int64_t read = 0;
            if (auto it = reads.find(sid); it != reads.end()) read = it->second;
            candidates[sid] = SyncCandidate{0, read};
            hot_sids.push_back(sid);
        }
    }

    // 群会话：持久成员关系保证离线成员也能在同步里发现群；join_seq 限制可见历史。
    // 用户无群时命中空缓存直接跳过 MySQL（避免 200 会话单聊用户多一次查询）。
    if (deps_.groups && (!groups_loaded || !cached_group_gids.empty())) {
        auto [gok, groups, gerr] =
            co_await co::Await<bool, std::vector<UserGroupInfo>, std::string>(
                [&](auto done) {
                    deps_.groups->ListUserGroups(series, user_id,
                                                 std::move(done));
                });
        if (!gok) {
            finish_error(ctx, 500,
                         fmt::format("list user groups failed: {}", gerr));
            co_return;
        }
        if (!groups_loaded) {
            std::vector<int64_t> gids;
            gids.reserve(groups.size());
            for (const auto& g : groups) {
                if (g.gid > 0) gids.push_back(g.gid);
            }
            co_await deps_.redis->SaveUserGroups(series, user_id, gids);
        }
        for (const auto& g : groups) {
            if (g.gid <= 0) continue;
            const std::string sid = MakeGroupSessionId(g.gid);
            int64_t read = 0;
            if (auto it = reads.find(sid); it != reads.end()) read = it->second;
            auto it = candidates.find(sid);
            if (it == candidates.end()) {
                candidates[sid] = SyncCandidate{g.last_msg_seq, read, g.join_seq};
            } else {
                it->second.persisted =
                    std::max(it->second.persisted, g.last_msg_seq);
                it->second.read_seq = read;
                it->second.join_seq = g.join_seq;
            }
        }
    }

    bool did_mysql_sessions = false;
    {
        bool need_mysql = hot_sids.empty();
        if (!need_mysql) {
            for (const auto& [sid, _] : cursors) {
                if (!candidates.count(sid)) {
                    need_mysql = true;
                    break;
                }
            }
        }
        if (need_mysql) {
            std::vector<Session> sessions;
            if (!co_await query_mysql_sessions(&sessions)) {
                finish_error(ctx, 500, "list sessions failed");
                co_return;
            }
            merge_sessions(sessions);
            did_mysql_sessions = true;
        }
    }

    auto make_hot_queries = [&]() {
        std::vector<RedisStore::HotQuery> qs;
        qs.reserve(candidates.size());
        for (const auto& [sid, c] : candidates) {
            int64_t cursor = 0;
            if (auto it = cursors.find(sid); it != cursors.end()) {
                cursor = it->second;
            }
            // 群聊入群前历史不可见：从 max(本地 cursor, join_seq) 之后开始拉。
            cursor = std::max(cursor, c.join_seq);
            qs.push_back({sid, cursor});
        }
        return qs;
    };
    std::map<std::string, RedisStore::HotBatchEntry> hot_map;
    auto fetch_hot = [&]() -> co::Task<bool> {
        auto qs = make_hot_queries();
        hot_map.clear();
        if (qs.empty()) co_return true;
        auto hot_opt =
            co_await deps_.redis->GetHotBatch(series, qs, fetch_limit);
        if (!hot_opt) {
            LOG_WARN("sync GetHotBatch failed uid={} sessions={}", user_id,
                     qs.size());
            co_return false;
        }
        hot_map = std::move(*hot_opt);
        co_return true;
    };
    co_await fetch_hot();

    // 热索引里的会话若热消息 key 丢失（脏索引 / Redis 部分丢失），回源 MySQL 水位。
    if (!did_mysql_sessions) {
        bool missing = false;
        for (const auto& sid : hot_sids) {
            auto it = hot_map.find(sid);
            if (it == hot_map.end() || it->second.max_seq <= 0) {
                missing = true;
                break;
            }
        }
        if (missing) {
            std::vector<Session> sessions;
            if (!co_await query_mysql_sessions(&sessions)) {
                finish_error(ctx, 500, "list sessions failed");
                co_return;
            }
            merge_sessions(sessions);
            co_await fetch_hot();
        }
    }

    // 4. 计算每个候选会话的水位；只保留 cursor 之后有新消息的会话。
    std::vector<SyncChanged> changed;
    changed.reserve(candidates.size());
    for (const auto& [sid, c] : candidates) {
        int64_t cursor = 0;
        if (auto it = cursors.find(sid); it != cursors.end()) {
            cursor = it->second;
        }
        int64_t hot_max = 0;
        if (auto it = hot_map.find(sid); it != hot_map.end()) {
            hot_max = it->second.max_seq;
        }
        const int64_t effective_cursor = std::max(cursor, c.join_seq);
        const int64_t latest = std::max(c.persisted, hot_max);
        if (latest <= effective_cursor) continue;
        changed.push_back(
            {sid, effective_cursor, c.persisted, c.read_seq, latest, c.join_seq});
    }

    // 5. 只对「热窗口没有完整覆盖」的会话查 MySQL（单条 UNION ALL）。
    // 常见补拉（断线期间消息仍在热窗口内）完全不打 MySQL 消息表。
    std::vector<std::pair<std::string, int64_t>> db_queries;
    for (const auto& ch : changed) {
        if (ch.persisted <= ch.cursor) continue;
        int64_t hot_max = 0;
        if (auto it = hot_map.find(ch.session_id); it != hot_map.end()) {
            hot_max = it->second.max_seq;
        }
        const auto& hot_entry = hot_map[ch.session_id];
        if (HotCoversIncrement(hot_entry.messages, hot_max, ch.cursor,
                               ch.latest, fetch_limit)) {
            continue;
        }
        db_queries.emplace_back(ch.session_id, ch.cursor);
    }
    std::vector<Message> db_msgs;
    if (!db_queries.empty()) {
        auto [mok, msgs, merr] =
            co_await co::Await<bool, std::vector<Message>, std::string>(
                [&](auto done) {
                    deps_.messages->ListMessagesAfterBatch(
                        series, db_queries, fetch_limit, std::move(done));
                });
        if (!mok) {
            finish_error(ctx, 500,
                         fmt::format("query incremental messages failed: {}",
                                     merr));
            co_return;
        }
        db_msgs = std::move(msgs);
    }
    std::map<std::string, std::vector<Message>> db_by_session;
    for (auto& m : db_msgs) {
        db_by_session[m.session_id].push_back(std::move(m));
    }

    // 有撤回的会话：未读需扣除被撤回原消息与撤回控制消息（它们不占未读）。
    std::unordered_set<std::string> recall_sessions;
    if (!changed.empty()) {
        auto recall_opt =
            co_await deps_.redis->GetRecallSessions(series, user_id);
        if (recall_opt) {
            recall_sessions.insert(recall_opt->begin(), recall_opt->end());
        }
    }

    // 6. 合并热窗口 ∪ MySQL，按 msg_seq 升序返回最新至多 N 条。
    // 直接拼响应 JSON：热记录与 DB 消息都已序列化为 Message JSON，避免二次 parse。
    std::string data_json = "{\"sessions\":[";
    bool first_session = true;
    for (const auto& ch : changed) {
        const auto hidden_it = hidden.find(ch.session_id);
        auto is_hidden = [&](int64_t seq) {
            return hidden_it != hidden.end() && hidden_it->second.count(seq) > 0;
        };
        std::map<int64_t, std::string> by_seq;
        if (auto it = db_by_session.find(ch.session_id);
            it != db_by_session.end()) {
            for (const auto& m : it->second) {
                if (m.msg_seq > ch.cursor && !is_hidden(m.msg_seq)) {
                    by_seq.emplace(m.msg_seq, MessageToHttpJson(m));
                }
            }
        }
        if (auto it = hot_map.find(ch.session_id); it != hot_map.end()) {
            for (const auto& rec : it->second.messages) {
                if (rec.seq <= ch.cursor || is_hidden(rec.seq)) continue;
                // 热窗口优先于 MySQL：撤回后的 recalled JSON 覆盖库里的旧原文。
                by_seq[rec.seq] = rec.json;
            }
        }

        std::vector<const std::string*> ordered;
        ordered.reserve(by_seq.size());
        for (const auto& [seq, raw] : by_seq) ordered.push_back(&raw);
        bool has_more = static_cast<int>(ordered.size()) > max_msgs;
        if (has_more) {
            ordered.erase(ordered.begin(),
                          ordered.begin() +
                              (static_cast<int>(ordered.size()) - max_msgs));
        }
        const int64_t effective_read = std::max(ch.read_seq, ch.join_seq);
        int64_t unread =
            ch.latest > effective_read ? ch.latest - effective_read : 0;
        if (recall_sessions.count(ch.session_id)) {
            const int64_t special = co_await deps_.redis->CountSpecialSeqsAfter(
                series, ch.session_id, effective_read);
            if (special > 0) unread = std::max<int64_t>(0, unread - special);
        }

        if (!first_session) data_json += ",";
        first_session = false;
        data_json += "{\"session_id\":";
        data_json += JsonQuoted(ch.session_id);
        data_json += ",\"latest_seq\":" + std::to_string(ch.latest);
        data_json += ",\"read_seq\":" + std::to_string(ch.read_seq);
        data_json += ",\"unread\":" + std::to_string(unread);
        data_json += has_more ? ",\"has_more\":true" : ",\"has_more\":false";
        data_json += ",\"messages\":[";
        bool first_msg = true;
        for (const std::string* raw : ordered) {
            if (!first_msg) data_json += ",";
            first_msg = false;
            data_json += *raw;
        }
        data_json += "]}";
    }
    data_json += "]}";
    finish_json_raw(ctx, 0, "ok", data_json);
}

}  // namespace zvcast
