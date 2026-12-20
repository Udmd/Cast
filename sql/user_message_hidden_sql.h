#pragma once

#include <string>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `user_message_hidden`：仅自己删除，不影响对方。
namespace zvcast {
namespace sql {
namespace user_message_hidden {

inline std::string InsertIgnore(int64_t user_id, const std::string& session_id,
                                int64_t msg_seq) {
    return fmt::format(
        "INSERT IGNORE INTO user_message_hidden(user_id, session_id, msg_seq) "
        "VALUES ({}, {}, {})",
        user_id, SqlQuote(session_id), msg_seq);
}

inline std::string ListByUser(int64_t user_id) {
    return fmt::format(
        "SELECT session_id, msg_seq FROM user_message_hidden WHERE user_id={}",
        user_id);
}

}  // namespace user_message_hidden
}  // namespace sql
}  // namespace zvcast
