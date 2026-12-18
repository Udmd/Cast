#pragma once

#include <string>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `user_session_state` 的文本 SQL；建表语句见 sql/schema.sql。
namespace zvcast {
namespace sql {
namespace user_session_state {

inline std::string UpsertReadSeq(int64_t user_id, const std::string& session_id,
                                 int64_t read_seq) {
    return fmt::format(
        "INSERT INTO user_session_state(user_id, session_id, read_seq) "
        "VALUES({}, {}, {}) ON DUPLICATE KEY UPDATE "
        "read_seq=GREATEST(read_seq, VALUES(read_seq)), "
        "last_visit_at=CURRENT_TIMESTAMP",
        user_id, SqlQuote(session_id), read_seq);
}

inline std::string SelectReadSeq(int64_t user_id,
                                 const std::string& session_id) {
    return fmt::format(
        "SELECT read_seq FROM user_session_state WHERE user_id={} AND "
        "session_id={} LIMIT 1",
        user_id, SqlQuote(session_id));
}

// /api/sync 批量取某个用户的全部已读游标，走唯一键前缀 uk_user_session(user_id, ...)。
inline std::string ListReadSeqs(int64_t user_id) {
    return fmt::format(
        "SELECT session_id, read_seq FROM user_session_state "
        "WHERE user_id={}",
        user_id);
}

}  // namespace user_session_state
}  // namespace sql
}  // namespace zvcast
