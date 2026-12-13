#pragma once

#include <algorithm>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `message` 的文本 SQL；建表语句见 sql/schema.sql。
namespace zvcast {
namespace sql {
namespace message {

inline constexpr std::string_view kCols =
    "session_id, msg_seq, sender_id, msg_type, "
    "content_json, timestamp_ms, client_msg_id";
inline constexpr size_t kColCount = 7;
inline constexpr size_t kMaxInsertRows = 32;

struct InsertRow {
    std::string session_id;
    int64_t msg_seq{0};
    int64_t sender_id{0};
    std::string msg_type;
    std::string content_json;
    int64_t timestamp_ms{0};
    std::string client_msg_id;
};

inline std::string ValuesSql(const InsertRow& row) {
    return fmt::format("({}, {}, {}, {}, {}, {}, {})", SqlQuote(row.session_id),
                       row.msg_seq, row.sender_id, SqlQuote(row.msg_type),
                       SqlQuote(row.content_json), row.timestamp_ms,
                       SqlQuote(row.client_msg_id));
}

inline std::string Insert(const InsertRow& row) {
    return fmt::format("INSERT INTO message ({}) VALUES{}", kCols,
                       ValuesSql(row));
}

inline std::string InsertMany(const std::vector<InsertRow>& rows, size_t offset,
                              size_t n) {
    if (offset >= rows.size() || n == 0) return {};
    n = std::min(n, rows.size() - offset);
    std::vector<std::string> values;
    values.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        values.push_back(ValuesSql(rows[offset + i]));
    }
    return fmt::format("INSERT INTO message ({}) VALUES {}", kCols,
                       fmt::join(values, ", "));
}

inline std::string ListBefore(const std::string& session_id, int64_t anchor_seq,
                              int limit) {
    return fmt::format(
        "SELECT {} FROM message WHERE session_id={} AND msg_seq<{} "
        "ORDER BY msg_seq DESC LIMIT {}",
        kCols, SqlQuote(session_id), anchor_seq, limit);
}

inline std::string ListLatest(const std::string& session_id, int limit) {
    return fmt::format(
        "SELECT {} FROM message WHERE session_id={} "
        "ORDER BY msg_seq DESC LIMIT {}",
        kCols, SqlQuote(session_id), limit);
}

inline std::string SelectByPk(const std::string& session_id, int64_t msg_seq) {
    return fmt::format(
        "SELECT content_json, sender_id, client_msg_id FROM message "
        "WHERE session_id={} AND msg_seq={} LIMIT 1",
        SqlQuote(session_id), msg_seq);
}

}  // namespace message
}  // namespace sql
}  // namespace zvcast
