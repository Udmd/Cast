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

}  // namespace room
}  // namespace sql
}  // namespace zvcast
