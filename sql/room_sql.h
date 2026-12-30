#pragma once

#include <string>

#include "fmt.h"
#include "wf_mysql.h"

// 聊天室表 `room` / `room_member` 的 SQL。
namespace zvcast {
namespace sql {
namespace room {

inline std::string InsertRoom(const std::string& name,
                              const std::string& description,
                              int64_t owner_id, int max_members) {
    return fmt::format(
        "INSERT INTO room(name, description, owner_id, max_members) "
        "VALUES ({}, {}, {}, {})",
        SqlQuote(name), SqlQuote(description), owner_id, max_members);
}

inline std::string SelectRoomById(int64_t room_id) {
    return fmt::format(
        "SELECT id, name, description, owner_id, max_members, "
        "UNIX_TIMESTAMP(created_at) FROM room WHERE id={} LIMIT 1",
        room_id);
}

inline std::string InsertMember(int64_t room_id, int64_t user_id) {
    return fmt::format(
        "INSERT IGNORE INTO room_member(room_id, user_id) VALUES ({}, {})",
        room_id, user_id);
}

// 管理员创建聊天室：同一事务内用 LAST_INSERT_ID() 引用刚插入的 room.id，
// 将 owner 以 role=2 写入 room_member。
inline std::string InsertOwnerMemberByLastInsertId(int64_t user_id, int role) {
    return fmt::format(
        "INSERT INTO room_member(room_id, user_id, role) "
        "VALUES (LAST_INSERT_ID(), {}, {}) "
        "ON DUPLICATE KEY UPDATE role=VALUES(role)",
        user_id, role);
}

inline std::string InsertMemberWithRole(int64_t room_id, int64_t user_id,
                                        int role) {
    return fmt::format(
        "INSERT INTO room_member(room_id, user_id, role) VALUES ({}, {}, {}) "
        "ON DUPLICATE KEY UPDATE role=VALUES(role)",
        room_id, user_id, role);
}

inline std::string ListRooms(int64_t offset, int limit) {
    return fmt::format(
        "SELECT id, name, description, owner_id, max_members, "
        "UNIX_TIMESTAMP(created_at) FROM room ORDER BY id ASC "
        "LIMIT {} OFFSET {}",
        limit, offset);
}

inline std::string CountRooms() {
    return "SELECT COUNT(*) FROM room";
}

inline std::string DeleteMember(int64_t room_id, int64_t user_id) {
    return fmt::format(
        "DELETE FROM room_member WHERE room_id={} AND user_id={}",
        room_id, user_id);
}

inline std::string SelectMember(int64_t room_id, int64_t user_id) {
    return fmt::format(
        "SELECT 1 FROM room_member WHERE room_id={} AND user_id={} LIMIT 1",
        room_id, user_id);
}

inline std::string ListUserRooms(int64_t user_id) {
    return fmt::format(
        "SELECT r.id, r.name, r.description, r.owner_id, r.max_members, "
        "UNIX_TIMESTAMP(r.created_at), COALESCE(s.last_msg_seq, 0) "
        "FROM room_member rm JOIN room r ON r.id=rm.room_id "
        "LEFT JOIN `session` s ON s.session_id=CONCAT('room:', r.id) "
        "WHERE rm.user_id={} ORDER BY r.id ASC",
        user_id);
}

}  // namespace room
}  // namespace sql
}  // namespace zvcast
