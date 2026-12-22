// 群聊管理接口：建群 / 邀请 / 移除 / 退群 / 解散 / 群资料 / 成员游标分页。
#include <algorithm>
#include <set>
#include <string>
#include <utility>
#include <vector>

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
    JsonObj data;
    data.I64("group_id", gid).I64("gid", gid).I64("join_seq", join_seq);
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
