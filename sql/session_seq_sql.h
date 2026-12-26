#pragma once

#include <string>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `session_seq` 的文本 SQL：会话序号持久预留水位。
namespace zvcast {
namespace sql {
namespace session_seq {

inline std::string CreateTable() {
    return
        "CREATE TABLE IF NOT EXISTS `session_seq` ("
        "`session_id` VARCHAR(128) NOT NULL,"
        "`reserved_high` BIGINT NOT NULL DEFAULT 0,"
        "`updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP "
        "ON UPDATE CURRENT_TIMESTAMP,"
        "PRIMARY KEY (`session_id`)"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
}

inline std::string SelectReservedHigh(const std::string& session_id) {
    return fmt::format(
        "SELECT reserved_high FROM `session_seq` WHERE session_id={} LIMIT 1",
        SqlQuote(session_id));
}

inline std::string InsertIgnore(const std::string& session_id,
                                int64_t reserved_high) {
    return fmt::format(
        "INSERT IGNORE INTO `session_seq` (session_id, reserved_high) "
        "VALUES ({}, {})",
        SqlQuote(session_id), reserved_high);
}

// 原子 CAS 预租：只有当前值仍等于 expected 时才加 batch，防止多实例并发
// 拿到同一段号。成功返回 affected_rows=1，调用方据此知道新水位。
inline std::string CasAdd(const std::string& session_id, int64_t expected,
                          int64_t batch) {
    return fmt::format(
        "UPDATE `session_seq` SET reserved_high=reserved_high+{} "
        "WHERE session_id={} AND reserved_high={}",
        batch, SqlQuote(session_id), expected);
}

// 建表/迁移前行的兜底：首次预租时把已落盘的最大序号也纳入初始水位。
inline std::string SelectMaxPersistedSeq(const std::string& session_id) {
    return fmt::format(
        "SELECT COALESCE(MAX(msg_seq), 0) FROM `message` "
        "WHERE session_id={}",
        SqlQuote(session_id));
}

}  // namespace session_seq
}  // namespace sql
}  // namespace zvcast
