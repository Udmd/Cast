#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "wf_mysql.h"

namespace zvcast {

struct GroupInfo {
    int64_t gid{0};
    std::string name;
    int64_t owner_id{0};
    int64_t created_at{0};
    int64_t member_count{0};
};

struct GroupMemberState {
    int role{0};         // 0=member, 1=owner
    int64_t join_seq{0};
};

struct GroupMemberInfo {
    int64_t user_id{0};
    std::string name;
    int role{0};
    int64_t join_seq{0};
};

struct UserGroupInfo {
    int64_t gid{0};
    std::string name;
    int64_t join_seq{0};
    int64_t last_msg_seq{0};
};

// 群资料 / 成员 / 成员缓存的 MySQL DAO。
class GroupDao {
   public:
    explicit GroupDao(std::string mysql_url) : mysql_url_(std::move(mysql_url)) {}

    using Done = std::function<void(bool ok, std::string err)>;
    using IdDone = std::function<void(bool ok, int64_t id, std::string err)>;
    using InfoDone =
        std::function<void(bool ok, bool found, GroupInfo info, std::string err)>;
    using MemberDone = std::function<void(bool ok, bool found,
                                          GroupMemberState member,
                                          std::string err)>;
    using CountDone = std::function<void(bool ok, int64_t count, std::string err)>;
    using IdsDone =
        std::function<void(bool ok, std::vector<int64_t> ids, std::string err)>;
    using MemberListDone = std::function<void(
        bool ok, std::vector<GroupMemberInfo> members, std::string err)>;
    using UserGroupsDone = std::function<void(
        bool ok, std::vector<UserGroupInfo> groups, std::string err)>;

    void CreateGroupInfo(SeriesWork* cur, const std::string& name,
                         int64_t owner_id, IdDone cb);
    void InsertMember(SeriesWork* cur, int64_t gid, int64_t user_id, int role,
                      int64_t join_seq, Done cb);
    // 批量插入（建群/批量邀请，一条多行 INSERT IGNORE）。
    void InsertMembers(SeriesWork* cur, int64_t gid,
                       const std::vector<std::pair<int64_t, int>>& users,
                       int64_t join_seq, Done cb);
    void GetGroupInfo(SeriesWork* cur, int64_t gid, InfoDone cb);
    void GetMember(SeriesWork* cur, int64_t gid, int64_t user_id,
                   MemberDone cb);
    void CountMembers(SeriesWork* cur, int64_t gid, CountDone cb);
    void ListMemberIds(SeriesWork* cur, int64_t gid, IdsDone cb);
    void ListMembers(SeriesWork* cur, int64_t gid, int64_t cursor, int limit,
                     MemberListDone cb);
    void ListUserGroups(SeriesWork* cur, int64_t user_id, UserGroupsDone cb);
    void RemoveMember(SeriesWork* cur, int64_t gid, int64_t user_id, Done cb);
    void UpdateMemberRole(SeriesWork* cur, int64_t gid, int64_t user_id,
                          int role, Done cb);
    void UpdateOwner(SeriesWork* cur, int64_t gid, int64_t owner_id, Done cb);
    void DeleteAllMembers(SeriesWork* cur, int64_t gid, Done cb);
    void DeleteGroupInfo(SeriesWork* cur, int64_t gid, Done cb);
    void UpsertGroupSession(SeriesWork* cur, const std::string& session_id,
                            int64_t gid, Done cb);
    void DeleteGroupSession(SeriesWork* cur, const std::string& session_id,
                            Done cb);
    void FindOldestOtherMember(
        SeriesWork* cur, int64_t gid, int64_t exclude_uid,
        std::function<void(bool ok, bool found, int64_t user_id, std::string err)> cb);

   private:
    std::string mysql_url_;
};

// Logic 进程内群成员缓存：TTL ≤ 1s，写路径（邀请/移除/退群/解散）主动失效。
class GroupCache {
   public:
    std::optional<std::vector<int64_t>> GetFresh(int64_t gid) const {
        std::lock_guard<std::mutex> lock(mu_);
        const auto it = entries_.find(gid);
        if (it == entries_.end()) return std::nullopt;
        if (std::chrono::steady_clock::now() >= it->second.expire_at) {
            entries_.erase(it);
            return std::nullopt;
        }
        return it->second.members;
    }

    void Put(int64_t gid, std::vector<int64_t> members, int ttl_ms) {
        if (gid <= 0) return;
        int ttl = ttl_ms > 0 ? ttl_ms : 1000;
        if (ttl > 1000) ttl = 1000;  // 硬约束：TTL ≤ 1s
        std::lock_guard<std::mutex> lock(mu_);
        entries_[gid] = Entry{std::move(members),
                              std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(ttl)};
    }

    void Invalidate(int64_t gid) {
        std::lock_guard<std::mutex> lock(mu_);
        entries_.erase(gid);
    }

   private:
    struct Entry {
        std::vector<int64_t> members;
        std::chrono::steady_clock::time_point expire_at;
    };
    mutable std::mutex mu_;
    mutable std::map<int64_t, Entry> entries_;
};

}  // namespace zvcast
