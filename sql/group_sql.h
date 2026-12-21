#pragma once

#include <string>
#include <vector>

#include "fmt.h"
#include "wf_mysql.h"

// 群资料 / 群成员 SQL。
namespace zvcast {
namespace sql {
namespace group {

inline std::string InsertInfo(const std::string& name, int64_t owner_id) {
    return fmt::format("INSERT INTO group_info(name, owner_id) VALUES ({}, {})",
                       SqlQuote(name), owner_id);
}

inline std::string SelectInfo(int64_t gid) {
    return fmt::format(
        "SELECT gid, name, owner_id, UNIX_TIMESTAMP(created_at), "
        "(SELECT COUNT(*) FROM group_member WHERE gid=group_info.gid) "
        "FROM group_info WHERE gid={} LIMIT 1",
        gid);
}

inline std::string InsertMember(int64_t gid, int64_t user_id, int role,
                                int64_t join_seq) {
    return fmt::format(
        "INSERT IGNORE INTO group_member(gid, user_id, role, join_seq) "
        "VALUES ({}, {}, {}, {})",
        gid, user_id, role, join_seq);
}

inline std::string InsertMembers(int64_t gid,
                                 const std::vector<std::pair<int64_t, int>>& users,
                                 int64_t join_seq) {
    if (users.empty()) return {};
    std::string values;
    for (size_t i = 0; i < users.size(); ++i) {
        if (i > 0) values += ", ";
        values += fmt::format("({}, {}, {}, {})", gid, users[i].first,
                              users[i].second, join_seq);
    }
    return fmt::format(
        "INSERT IGNORE INTO group_member(gid, user_id, role, join_seq) "
        "VALUES {}",
        values);
}

inline std::string SelectMember(int64_t gid, int64_t user_id) {
    return fmt::format(
        "SELECT role, join_seq FROM group_member WHERE gid={} AND user_id={} "
        "LIMIT 1",
        gid, user_id);
}

inline std::string SelectMemberIds(int64_t gid) {
    return fmt::format(
        "SELECT user_id FROM group_member WHERE gid={} ORDER BY user_id",
        gid);
}

inline std::string CountMembers(int64_t gid) {
    return fmt::format("SELECT COUNT(*) FROM group_member WHERE gid={}", gid);
}

inline std::string ListMembers(int64_t gid, int64_t cursor, int limit) {
    return fmt::format(
        "SELECT gm.user_id, COALESCE(u.name,''), gm.role, gm.join_seq "
        "FROM group_member gm LEFT JOIN `user` u ON u.id=gm.user_id "
        "WHERE gm.gid={} AND gm.user_id>{} ORDER BY gm.user_id ASC LIMIT {}",
        gid, cursor, limit);
}

inline std::string ListUserGroups(int64_t user_id) {
    return fmt::format(
        "SELECT gi.gid, gi.name, gm.join_seq, COALESCE(s.last_msg_seq, 0) "
        "FROM group_member gm "
        "JOIN group_info gi ON gi.gid=gm.gid "
        "LEFT JOIN `session` s ON s.session_id=CONCAT('group:', gm.gid) "
        "WHERE gm.user_id={} ORDER BY gi.gid",
        user_id);
}

inline std::string DeleteMember(int64_t gid, int64_t user_id) {
    return fmt::format(
        "DELETE FROM group_member WHERE gid={} AND user_id={}", gid, user_id);
}

inline std::string UpdateMemberRole(int64_t gid, int64_t user_id, int role) {
    return fmt::format(
        "UPDATE group_member SET role={} WHERE gid={} AND user_id={}", role,
        gid, user_id);
}

inline std::string UpdateOwner(int64_t gid, int64_t owner_id) {
    return fmt::format("UPDATE group_info SET owner_id={} WHERE gid={}",
                       owner_id, gid);
}

inline std::string DeleteAllMembers(int64_t gid) {
    return fmt::format("DELETE FROM group_member WHERE gid={}", gid);
}

inline std::string DeleteInfo(int64_t gid) {
    return fmt::format("DELETE FROM group_info WHERE gid={}", gid);
}

inline std::string SelectOldestOtherMember(int64_t gid, int64_t exclude_uid) {
    return fmt::format(
        "SELECT user_id FROM group_member WHERE gid={} AND user_id<>{} "
        "ORDER BY joined_at ASC, user_id ASC LIMIT 1",
        gid, exclude_uid);
}

}  // namespace group
}  // namespace sql
}  // namespace zvcast
