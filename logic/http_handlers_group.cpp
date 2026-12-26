// 群聊管理接口：建群 / 邀请 / 移除 / 退群 / 解散 / 群资料 / 成员游标分页。
#include <algorithm>
#include <chrono>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "hot_message.h"
#include "http_server.h"
#include "http_server_internal.h"
#include "json_util.h"
#include "kafka_producer.h"
#include "logging.h"
#include "model.h"
#include "seq_allocator.h"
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

bool ReadGroupId(const JsonDoc& j, int64_t* gid) {
    if (!gid) return false;
    if (JsonGetInt64Loose(j, "group_id", gid) && *gid > 0) return true;
    if (JsonGetInt64Loose(j, "gid", gid) && *gid > 0) return true;
    return false;
}

bool ReadUserIdValue(const JsonVal& v, int64_t* uid) {
    if (!uid) return false;
    int64_t id = 0;
    if (v.NumberAsInt64(&id)) {
        if (id > 0) *uid = id;
        return id > 0;
    }
    if (v.IsString() && JsonParseInt64Text(v.AsString(), &id) && id > 0) {
        *uid = id;
        return true;
    }
    if (v.IsObject()) {
        for (const char* key : {"user_id", "id", "uid"}) {
            if (v.GetInt64Loose(key, &id) && id > 0) {
                *uid = id;
                return true;
            }
        }
    }
    return false;
}

void AppendUserIds(const JsonVal& v, std::vector<int64_t>* out) {
    if (v.IsNull()) return;
    if (v.IsArray()) {
        const json_value_t* item = nullptr;
        json_array_for_each(item, json_value_array(v.RawPtr())) {
            const JsonVal elem = JsonVal::CopyOf(item);
            int64_t uid = 0;
            if (ReadUserIdValue(elem, &uid)) out->push_back(uid);
        }
        return;
    }
    int64_t uid = 0;
    if (ReadUserIdValue(v, &uid)) out->push_back(uid);
}

std::vector<int64_t> ParseUserIds(const JsonDoc& j) {
    std::vector<int64_t> ids;
    for (const char* key : {"member_ids", "members", "user_ids", "uids"}) {
        if (j.Has(key)) AppendUserIds(j.Get(key), &ids);
    }
    for (const char* key : {"user_id", "member_id", "target_user_id"}) {
        int64_t uid = 0;
        if (JsonGetInt64Loose(j, key, &uid) && uid > 0) ids.push_back(uid);
    }
    return ids;
}

bool ReadTargetUserId(const JsonDoc& j, int64_t* uid) {
    for (const char* key : {"user_id", "member_id", "target_user_id", "uid"}) {
        if (JsonGetInt64Loose(j, key, uid) && *uid > 0) return true;
    }
    return false;
}

}  // namespace

co::Task<void> HttpApiServer::BroadcastGroupSystemMessage(
    SeriesWork* series, int64_t gid, int64_t actor_user_id,
    const std::string& actor_name, const std::string& event,
    const std::vector<int64_t>& targets) {
    if (!deps_.producer || gid <= 0 || targets.empty()) co_return;
    const std::string session_id = MakeGroupSessionId(gid);
    const int64_t msg_seq = co_await AllocateSessionSeq(
        series, deps_.redis, deps_.sessions, session_id, seq_lease_batch_);
    if (msg_seq <= 0) {
        LOG_WARN("group system notice incr seq failed session={}", session_id);
        co_return;
    }
    const int64_t now_ms = NowMs();
    const std::string msg_id = fmt::format("{}-{}", session_id, msg_seq);
    const std::string text =
        event == "member_join"
            ? fmt::format("{} 加入了群聊", actor_name)
            : fmt::format("{} 退出了群聊", actor_name);
    JsonObj content;
    content.Str("type", "group_system")
        .Str("event", event)
        .Str("session_id", session_id)
        .Str("msg_id", msg_id)
        .I64("msg_seq", msg_seq)
        .I64("group_id", gid)
        .I64("user_id", actor_user_id)
        .Str("user_name", actor_name)
        .Str("text", text)
        .I64("create_time", now_ms)
        .I64("timestamp_ms", now_ms);
    ChatMessage cm;
    cm.set_msg_id(msg_id);
    cm.set_session_id(session_id);
    cm.set_msg_seq(msg_seq);
    cm.set_sender_id(0);
    cm.set_timestamp_ms(now_ms);
    cm.set_msg_type(MSG_TYPE_SYSTEM);
    cm.set_content_json(content.Dump());

    PushToCometRequest record;
    record.set_kind(PUSH_KIND_MESSAGE);
    *record.mutable_message() = cm;
    record.set_scene(SCENE_GROUP);
    record.set_to_user_id(0);
    for (int64_t uid : targets) {
        if (uid > 0) record.add_targets()->set_user_id(uid);
    }
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        LOG_WARN("group system notice serialize failed session={}", session_id);
        co_return;
    }
    const bool sent = co_await co::Await<bool>([&](auto done) {
        deps_.producer->Produce(series, session_id, payload, std::move(done));
    });
    if (!sent) {
        LOG_WARN("group system notice produce failed session={} seq={}",
                 session_id, msg_seq);
        co_return;
    }
    if (!co_await deps_.redis->AddHotMessage(
            series, session_id, msg_seq, HotMessageToJson(cm), 0, 0, now_ms)) {
        LOG_WARN("group system notice hot failed session={} seq={}", session_id,
                 msg_seq);
    }
    // 系统消息不计未读：登记 special 序号，并标记所有目标成员有该特殊会话。
    co_await deps_.redis->RecordRecallSeqs(series, session_id, targets,
                                           msg_seq, msg_seq);
}

co::Task<void> HttpApiServer::handleGroupCreate(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    std::string name;
    JsonGetString(j, "name", &name);
    if (name.empty()) name = "群聊";
    std::vector<int64_t> ids = ParseUserIds(j);
    ids.push_back(user_id);
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    if (static_cast<int>(ids.size()) > group_max_members_) {
        finish_error(ctx, 400,
                     fmt::format("group member limit exceeded (max {})",
                                 group_max_members_));
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [cok, gid, cerr] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.groups->CreateGroupInfo(series, name, user_id, std::move(done));
        });
    if (!cok || gid <= 0) {
        finish_error(ctx, 500, fmt::format("create group failed: {}", cerr));
        co_return;
    }
    {
        std::vector<std::pair<int64_t, int>> members;
        members.reserve(ids.size());
        for (int64_t uid : ids) {
            members.emplace_back(uid, uid == user_id ? 1 : 0);
        }
        auto [mok, merr] =
            co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->InsertMembers(series, gid, members, 0,
                                            std::move(done));
            });
        if (!mok) {
            finish_error(ctx, 500,
                         fmt::format("add group members failed: {}", merr));
            co_return;
        }
    }
    const std::string session_id = MakeGroupSessionId(gid);
    auto [sok, serr] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->UpsertGroupSession(series, session_id, gid,
                                         std::move(done));
    });
    if (!sok) {
        finish_error(ctx, 500,
                     fmt::format("create group session failed: {}", serr));
        co_return;
    }
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, ids);
    JsonObj data;
    data.I64("group_id", gid)
        .I64("gid", gid)
        .Str("session_id", session_id)
        .Str("name", name)
        .I64("owner_id", user_id)
        .I64("member_count", static_cast<int64_t>(ids.size()));
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleGroupInvite(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    std::vector<int64_t> ids = ParseUserIds(j);
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    ids.erase(std::remove(ids.begin(), ids.end(), user_id), ids.end());
    if (ids.empty()) {
        finish_error(ctx, 400, "member_ids required");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [lok, lfound, lmember, lerr] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>(
            [&](auto done) {
                deps_.groups->GetMember(series, gid, user_id, std::move(done));
            });
    if (!lok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", lerr));
        co_return;
    }
    if (!lfound) {
        finish_error(ctx, 403, "forbidden: not a group member");
        co_return;
    }
    auto [cok, count, cerr] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.groups->CountMembers(series, gid, std::move(done));
        });
    if (!cok) {
        finish_error(ctx, 500, fmt::format("count group members failed: {}", cerr));
        co_return;
    }
    if (count + static_cast<int64_t>(ids.size()) > group_max_members_) {
        finish_error(ctx, 400,
                     fmt::format("group member limit exceeded (max {})",
                                 group_max_members_));
        co_return;
    }
    const std::string session_id = MakeGroupSessionId(gid);
    const int64_t join_seq =
        co_await deps_.redis->GetSessionSeq(series, session_id);

    // 先算出真正的新成员（INSERT IGNORE 会忽略已在群里的用户），只为新成员广播入群消息。
    std::vector<int64_t> existing_ids;
    {
        auto [eok, ex, eerr] =
            co_await co::Await<bool, std::vector<int64_t>, std::string>(
                [&](auto done) {
                    deps_.groups->ListMemberIds(series, gid, std::move(done));
                });
        if (eok) {
            existing_ids = std::move(ex);
        } else {
            LOG_WARN("invite list existing members failed gid={} err={}", gid,
                     eerr);
        }
    }
    std::set<int64_t> existing_set(existing_ids.begin(), existing_ids.end());
    std::vector<int64_t> new_ids;
    for (int64_t uid : ids) {
        if (!existing_set.count(uid)) new_ids.push_back(uid);
    }
    {
        std::vector<std::pair<int64_t, int>> members;
        members.reserve(ids.size());
        for (int64_t uid : ids) members.emplace_back(uid, 0);
        auto [mok, merr] =
            co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->InsertMembers(series, gid, members, join_seq,
                                            std::move(done));
            });
        if (!mok) {
            finish_error(ctx, 500,
                         fmt::format("invite group members failed: {}", merr));
            co_return;
        }
    }
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, ids);

    // 给新成员和被邀请进入的群广播 system 系统消息：推送给群内所有成员（含新成员本人）。
    if (!new_ids.empty() && deps_.producer && deps_.groups) {
        std::vector<int64_t> targets;
        auto [lok, current, lerr] =
            co_await co::Await<bool, std::vector<int64_t>, std::string>(
                [&](auto done) {
                    deps_.groups->ListMemberIds(series, gid, std::move(done));
                });
        if (lok) {
            targets = std::move(current);
        } else {
            LOG_WARN("invite notice list members failed gid={} err={}", gid,
                     lerr);
            targets = existing_ids;
            targets.insert(targets.end(), ids.begin(), ids.end());
            std::sort(targets.begin(), targets.end());
            targets.erase(std::unique(targets.begin(), targets.end()),
                          targets.end());
        }
        std::unordered_map<int64_t, std::string> names;
        if (deps_.users) {
            auto [nok, loaded, nerr] =
                co_await co::Await<bool, std::unordered_map<int64_t, std::string>,
                                   std::string>([&](auto done) {
                    deps_.users->GetUserNamesByIds(series, new_ids,
                                                   std::move(done));
                });
            if (nok) names = std::move(loaded);
            else LOG_WARN("invite notice load names failed gid={} err={}", gid,
                          nerr);
        }
        for (int64_t new_uid : new_ids) {
            std::string name = fmt::format("用户 {}", new_uid);
            if (auto it = names.find(new_uid);
                it != names.end() && !it->second.empty()) {
                name = it->second;
            }
            co_await BroadcastGroupSystemMessage(series, gid, new_uid, name,
                                                 "member_join", targets);
        }
    }

    JsonObj data;
    data.I64("group_id", gid).I64("gid", gid).I64("join_seq", join_seq);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleGroupJoin(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [iok, ifound, info, ierr] =
        co_await co::Await<bool, bool, GroupInfo, std::string>([&](auto done) {
            deps_.groups->GetGroupInfo(series, gid, std::move(done));
        });
    if (!iok) {
        finish_error(ctx, 500, fmt::format("query group failed: {}", ierr));
        co_return;
    }
    if (!ifound) {
        finish_error(ctx, 404, "group not found");
        co_return;
    }

    auto [mok, mfound, member, merr] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>(
            [&](auto done) {
                deps_.groups->GetMember(series, gid, user_id, std::move(done));
            });
    if (!mok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", merr));
        co_return;
    }
    if (mfound) {
        JsonObj data;
        data.I64("group_id", gid)
            .I64("gid", gid)
            .Str("session_id", MakeGroupSessionId(gid))
            .I64("join_seq", member.join_seq)
            .Bool("already_member", true);
        finish_json(ctx, 0, "ok", data.Dump());
        co_return;
    }

    auto [cok, count, cerr] =
        co_await co::Await<bool, int64_t, std::string>([&](auto done) {
            deps_.groups->CountMembers(series, gid, std::move(done));
        });
    if (!cok) {
        finish_error(ctx, 500, fmt::format("count group members failed: {}", cerr));
        co_return;
    }
    if (count + 1 > group_max_members_) {
        finish_error(ctx, 400,
                     fmt::format("group member limit exceeded (max {})",
                                 group_max_members_));
        co_return;
    }

    const std::string session_id = MakeGroupSessionId(gid);
    const int64_t join_seq =
        co_await deps_.redis->GetSessionSeq(series, session_id);
    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->InsertMember(series, gid, user_id, 0, join_seq,
                                   std::move(done));
    });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("join group failed: {}", err));
        co_return;
    }
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, {user_id});

    // 广播入群系统消息给群内所有成员（包括刚加入的用户本人）。
    if (deps_.producer) {
        std::vector<int64_t> targets;
        auto [lok, ids, lerr] =
            co_await co::Await<bool, std::vector<int64_t>, std::string>(
                [&](auto done) {
                    deps_.groups->ListMemberIds(series, gid, std::move(done));
                });
        if (!lok) {
            LOG_WARN("join notice list members failed gid={} err={}", gid, lerr);
        } else if (!ids.empty()) {
            targets = std::move(ids);
            std::string name = fmt::format("用户 {}", user_id);
            if (deps_.users) {
                auto [uok, u, uerr] =
                    co_await co::Await<bool, User, std::string>([&](auto done) {
                        deps_.users->GetUserById(series, user_id,
                                                 std::move(done));
                    });
                if (uok && !u.name.empty()) name = u.name;
            }
            co_await BroadcastGroupSystemMessage(series, gid, user_id, name,
                                                 "member_join", targets);
        }
    }

    JsonObj data;
    data.I64("group_id", gid)
        .I64("gid", gid)
        .Str("session_id", session_id)
        .I64("join_seq", join_seq)
        .Bool("already_member", false);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleGroupRemoveMember(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    int64_t target = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    if (!ReadTargetUserId(j, &target)) {
        finish_error(ctx, 400, "user_id required");
        co_return;
    }
    if (target == user_id) {
        finish_error(ctx, 400, "use /api/group/leave to leave yourself");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, found, caller, err] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>(
            [&](auto done) {
                deps_.groups->GetMember(series, gid, user_id, std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", err));
        co_return;
    }
    if (!found) {
        finish_error(ctx, 403, "forbidden: not a group member");
        co_return;
    }
    if (caller.role < 1) {
        finish_error(ctx, 403, "forbidden: only owner can remove members");
        co_return;
    }
    auto [tok, tfound, tmember, terr] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>([&](auto done) {
            deps_.groups->GetMember(series, gid, target, std::move(done));
        });
    if (!tok) {
        finish_error(ctx, 500, fmt::format("query target member failed: {}", terr));
        co_return;
    }
    if (!tfound) {
        finish_error(ctx, 404, "group member not found");
        co_return;
    }
    if (tmember.role >= 1) {
        finish_error(ctx, 403, "cannot remove group owner");
        co_return;
    }
    auto [dok, derr] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->RemoveMember(series, gid, target, std::move(done));
    });
    if (!dok) {
        finish_error(ctx, 500, fmt::format("remove group member failed: {}", derr));
        co_return;
    }
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, {target});
    finish_json(ctx, 0, "ok");
}

co::Task<void> HttpApiServer::handleGroupLeave(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [ok, found, member, err] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>(
            [&](auto done) {
                deps_.groups->GetMember(series, gid, user_id, std::move(done));
            });
    if (!ok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", err));
        co_return;
    }
    if (!found) {
        finish_error(ctx, 403, "forbidden: not a group member");
        co_return;
    }
    const std::string session_id = MakeGroupSessionId(gid);
    bool group_alive = true;
    if (member.role >= 1) {
        auto [fok, ffound, next_owner, ferr] =
            co_await co::Await<bool, bool, int64_t, std::string>([&](auto done) {
                deps_.groups->FindOldestOtherMember(series, gid, user_id,
                                                    std::move(done));
            });
        if (!fok) {
            finish_error(ctx, 500, fmt::format("query next owner failed: {}", ferr));
            co_return;
        }
        if (ffound) {
            auto [uok, uerr] = co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->UpdateOwner(series, gid, next_owner, std::move(done));
            });
            if (!uok) {
                finish_error(ctx, 500, fmt::format("transfer owner failed: {}", uerr));
                co_return;
            }
            auto [rok, rerr] = co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->UpdateMemberRole(series, gid, next_owner, 1,
                                               std::move(done));
            });
            if (!rok) {
                finish_error(ctx, 500, fmt::format("update member role failed: {}", rerr));
                co_return;
            }
            auto [dok, derr] = co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->RemoveMember(series, gid, user_id, std::move(done));
            });
            if (!dok) {
                finish_error(ctx, 500, fmt::format("leave group failed: {}", derr));
                co_return;
            }
        } else {
            group_alive = false;
            auto [dok, derr] = co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->DeleteAllMembers(series, gid, std::move(done));
            });
            if (!dok) {
                finish_error(ctx, 500, fmt::format("delete members failed: {}", derr));
                co_return;
            }
            auto [iok, ierr] = co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->DeleteGroupInfo(series, gid, std::move(done));
            });
            if (!iok) {
                finish_error(ctx, 500, fmt::format("delete group failed: {}", ierr));
                co_return;
            }
            (void)co_await co::Await<bool, std::string>([&](auto done) {
                deps_.groups->DeleteGroupSession(series, session_id, std::move(done));
            });
        }
    } else {
        auto [dok, derr] = co_await co::Await<bool, std::string>([&](auto done) {
            deps_.groups->RemoveMember(series, gid, user_id, std::move(done));
        });
        if (!dok) {
            finish_error(ctx, 500, fmt::format("leave group failed: {}", derr));
            co_return;
        }
    }
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, {user_id});

    // 主动退群：向剩余群成员广播一条 system 系统消息（群主踢人 /api/group/remove_member
    // 不产生通告）。消息正常占群会话序号并走 Kafka → Push/Persist，离线成员通过 sync 补拉；
    // 该序号登记为 special（不计未读），避免退群通告增加未读角标。
    if (group_alive && deps_.producer && deps_.groups) {
        auto [mok, remaining, merr] =
            co_await co::Await<bool, std::vector<int64_t>, std::string>(
                [&](auto done) {
                    deps_.groups->ListMemberIds(series, gid, std::move(done));
                });
        if (!mok) {
            LOG_WARN("leave notice list members failed gid={} err={}", gid, merr);
        } else if (!remaining.empty()) {
            std::string display_name = fmt::format("用户 {}", user_id);
            if (deps_.users) {
                auto [uok, u, uerr] =
                    co_await co::Await<bool, User, std::string>([&](auto done) {
                        deps_.users->GetUserById(series, user_id,
                                                 std::move(done));
                    });
                if (uok && !u.name.empty()) display_name = u.name;
            }
            co_await BroadcastGroupSystemMessage(series, gid, user_id,
                                                 display_name, "member_leave",
                                                 remaining);
        }
    }
    finish_json(ctx, 0, "ok");
}

co::Task<void> HttpApiServer::handleGroupDisband(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [iok, ifound, info, ierr] =
        co_await co::Await<bool, bool, GroupInfo, std::string>([&](auto done) {
            deps_.groups->GetGroupInfo(series, gid, std::move(done));
        });
    if (!iok) {
        finish_error(ctx, 500, fmt::format("query group failed: {}", ierr));
        co_return;
    }
    if (!ifound) {
        finish_error(ctx, 404, "group not found");
        co_return;
    }
    if (info.owner_id != user_id) {
        finish_error(ctx, 403, "forbidden: only owner can disband group");
        co_return;
    }
    std::vector<int64_t> member_ids;
    {
        auto [mok, ids, merr] =
            co_await co::Await<bool, std::vector<int64_t>, std::string>(
                [&](auto done) {
                    deps_.groups->ListMemberIds(series, gid, std::move(done));
                });
        if (mok) member_ids = std::move(ids);
        (void)merr;
    }
    auto [dok, derr] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->DeleteAllMembers(series, gid, std::move(done));
    });
    if (!dok) {
        finish_error(ctx, 500, fmt::format("delete members failed: {}", derr));
        co_return;
    }
    auto [gok, gerr] = co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->DeleteGroupInfo(series, gid, std::move(done));
    });
    if (!gok) {
        finish_error(ctx, 500, fmt::format("delete group failed: {}", gerr));
        co_return;
    }
    (void)co_await co::Await<bool, std::string>([&](auto done) {
        deps_.groups->DeleteGroupSession(series, MakeGroupSessionId(gid),
                                         std::move(done));
    });
    if (deps_.group_cache) deps_.group_cache->Invalidate(gid);
    co_await deps_.redis->InvalidateUserGroupCache(series, member_ids);
    finish_json(ctx, 0, "ok");
}

co::Task<void> HttpApiServer::handleGroupInfo(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [mok, mfound, member, merr] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>([&](auto done) {
            deps_.groups->GetMember(series, gid, user_id, std::move(done));
        });
    if (!mok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", merr));
        co_return;
    }
    if (!mfound) {
        finish_error(ctx, 403, "forbidden: not a group member");
        co_return;
    }
    auto [iok, ifound, info, ierr] =
        co_await co::Await<bool, bool, GroupInfo, std::string>([&](auto done) {
            deps_.groups->GetGroupInfo(series, gid, std::move(done));
        });
    if (!iok) {
        finish_error(ctx, 500, fmt::format("query group failed: {}", ierr));
        co_return;
    }
    if (!ifound) {
        finish_error(ctx, 404, "group not found");
        co_return;
    }
    JsonObj data;
    data.I64("group_id", info.gid)
        .I64("gid", info.gid)
        .Str("name", info.name)
        .I64("owner_id", info.owner_id)
        .I64("member_count", info.member_count)
        .I64("created_at", info.created_at);
    finish_json(ctx, 0, "ok", data.Dump());
}

co::Task<void> HttpApiServer::handleGroupMembers(RequestContextPtr ctx) {
    const int64_t user_id = co_await Authenticate(ctx);
    if (user_id <= 0) co_return;
    JsonDoc j;
    if (!ParseJsonObject(ctx->body, &j)) {
        finish_error(ctx, 400, "invalid json body");
        co_return;
    }
    int64_t gid = 0;
    if (!ReadGroupId(j, &gid)) {
        finish_error(ctx, 400, "group_id required");
        co_return;
    }
    int64_t cursor = 0;
    int limit = 50;
    JsonGetInt64Loose(j, "cursor", &cursor);
    JsonGetInt(j, "limit", &limit);
    if (cursor < 0) cursor = 0;
    if (limit <= 0) limit = 50;
    if (limit > 200) limit = 200;
    if (!deps_.groups) {
        finish_error(ctx, 500, "group store unavailable");
        co_return;
    }
    SeriesWork* series = request_series(ctx);
    auto [mok, mfound, member, merr] =
        co_await co::Await<bool, bool, GroupMemberState, std::string>(
            [&](auto done) {
                deps_.groups->GetMember(series, gid, user_id, std::move(done));
            });
    if (!mok) {
        finish_error(ctx, 500, fmt::format("query group member failed: {}", merr));
        co_return;
    }
    if (!mfound) {
        finish_error(ctx, 403, "forbidden: not a group member");
        co_return;
    }
    auto [lok, members, lerr] = co_await co::Await<
        bool, std::vector<GroupMemberInfo>, std::string>([&](auto done) {
        deps_.groups->ListMembers(series, gid, cursor, limit + 1,
                                  std::move(done));
    });
    if (!lok) {
        finish_error(ctx, 500, fmt::format("list group members failed: {}", lerr));
        co_return;
    }
    bool has_more = static_cast<int>(members.size()) > limit;
    if (has_more) members.resize(limit);
    const int64_t next_cursor =
        has_more && !members.empty() ? members.back().user_id : 0;
    JsonObj data;
    auto arr = data.Arr("members");
    for (const auto& m : members) {
        JsonVal entry = JsonVal::Object();
        JsonPutI64(&entry, "user_id", m.user_id);
        JsonPutStr(&entry, "name", m.name.empty()
                                       ? fmt::format("用户 {}", m.user_id)
                                       : m.name);
        JsonPutI64(&entry, "role", m.role);
        JsonPutI64(&entry, "join_seq", m.join_seq);
        arr.PushBack(entry);
    }
    data.Bool("has_more", has_more).I64("next_cursor", next_cursor);
    finish_json(ctx, 0, "ok", data.Dump());
}

}  // namespace zvcast
