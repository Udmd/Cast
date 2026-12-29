#pragma once

#include <string>
#include <string_view>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `session` 的文本 SQL；建表语句见 sql/schema.sql。
namespace zvcast {
namespace sql {
namespace session {

inline constexpr std::string_view kCols =
    "session_id, type, user1_id, user2_id, room_id, last_msg_seq";

inline std::string SelectById(const std::string& session_id) {
    return fmt::format("SELECT {} FROM `session` WHERE session_id={} LIMIT 1",
                       kCols, SqlQuote(session_id));
}

inline std::string UpsertSingle(const std::string& session_id, int64_t user1,
                                int64_t user2, int64_t last_msg_seq) {
    return fmt::format(
        "INSERT INTO `session` ({}) VALUES ({}, 0, {}, {}, 0, {}) "
        "ON DUPLICATE KEY UPDATE "
        "last_msg_seq=GREATEST(last_msg_seq, VALUES(last_msg_seq))",
        kCols, SqlQuote(session_id), user1, user2, last_msg_seq);
}

inline std::string UpsertGroup(const std::string& session_id, int64_t gid,
                               int64_t last_msg_seq) {
    return fmt::format(
        "INSERT INTO `session` ({}) VALUES ({}, 1, 0, 0, {}, {}) "
        "ON DUPLICATE KEY UPDATE "
        "last_msg_seq=GREATEST(last_msg_seq, VALUES(last_msg_seq))",
        kCols, SqlQuote(session_id), gid, last_msg_seq);
}

inline std::string UpsertRoom(const std::string& session_id, int64_t room_id,
                              int64_t last_msg_seq) {
    return fmt::format(
        "INSERT INTO `session` ({}) VALUES ({}, 2, 0, 0, {}, {}) "
        "ON DUPLICATE KEY UPDATE "
        "last_msg_seq=GREATEST(last_msg_seq, VALUES(last_msg_seq))",
        kCols, SqlQuote(session_id), room_id, last_msg_seq);
}

inline std::string DeleteGroupSession(const std::string& session_id) {
    return fmt::format("DELETE FROM `session` WHERE session_id={}",
                       SqlQuote(session_id));
}

inline std::string ListUserSingle(int64_t user_id) {
    return fmt::format(
        "SELECT {0} FROM `session` WHERE type=0 AND user1_id={1} "
        "UNION SELECT {0} FROM `session` WHERE type=0 AND user2_id={1}",
        kCols, user_id);
}

}  // namespace session
}  // namespace sql
}  // namespace zvcast
