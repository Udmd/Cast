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
    "content_json, timestamp_ms, client_msg_id, recalled";
inline constexpr size_t kColCount = 8;
inline constexpr size_t kMaxInsertRows = 32;

struct InsertRow {
    std::string session_id;
    int64_t msg_seq{0};
    int64_t sender_id{0};
    std::string msg_type;
    std::string content_json;
    int64_t timestamp_ms{0};
    std::string client_msg_id;
    int recalled{0};
};

inline std::string ValuesSql(const InsertRow& row) {
    return fmt::format("({}, {}, {}, {}, {}, {}, {}, {})",
                       SqlQuote(row.session_id), row.msg_seq, row.sender_id,
                       SqlQuote(row.msg_type), SqlQuote(row.content_json),
                       row.timestamp_ms, SqlQuote(row.client_msg_id),
                       row.recalled ? 1 : 0);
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

// /api/sync 与热窗口合并：取 msg_seq > after_seq 的最新 limit 条（降序）。
// 走主键 (session_id, msg_seq) 的反向范围扫描。
inline std::string ListAfterDesc(const std::string& session_id,
                                 int64_t after_seq, int limit) {
    return fmt::format(
        "SELECT {} FROM message WHERE session_id={} AND msg_seq>{} "
        "ORDER BY msg_seq DESC LIMIT {}",
        kCols, SqlQuote(session_id), after_seq, limit);
}

// 多个会话一次查完：用 session_id IN (...) 走主键范围扫描，按下界最小 cursor
// 过滤、按 (session_id, msg_seq DESC) 返回，调用方再按各自 cursor 裁剪。
// 比 N 个带 ORDER BY/LIMIT 的 UNION ALL 子查询快很多（后者会物化 N 次）。
inline std::string ListAfterBatch(
    const std::vector<std::pair<std::string, int64_t>>& queries, int limit) {
    (void)limit;
    if (queries.empty()) return {};
    int64_t min_cursor = queries.front().second;
    std::string ids;
    for (size_t i = 0; i < queries.size(); ++i) {
        if (i > 0) ids += ", ";
        ids += SqlQuote(queries[i].first);
        if (queries[i].second < min_cursor) min_cursor = queries[i].second;
    }
    return fmt::format(
        "SELECT {} FROM message WHERE session_id IN ({}) AND msg_seq>{} "
        "ORDER BY session_id, msg_seq DESC",
        kCols, ids, min_cursor);
}

inline std::string SelectByPk(const std::string& session_id, int64_t msg_seq) {
    return fmt::format(
        "SELECT content_json, sender_id, client_msg_id, recalled FROM message "
        "WHERE session_id={} AND msg_seq={} LIMIT 1",
        SqlQuote(session_id), msg_seq);
}

inline std::string SelectFullByPk(const std::string& session_id,
                                  int64_t msg_seq) {
    return fmt::format(
        "SELECT {} FROM message WHERE session_id={} AND msg_seq={} LIMIT 1",
        kCols, SqlQuote(session_id), msg_seq);
}

// 撤回目标：存在则只清原文并置 recalled=1（保留原 sender/type/timestamp）；
// 不存在（撤回先于原消息落盘）则先插入一条 recalled=1 的墓碑行，之后原消息
// 到达撞主键时保留该行，最终状态仍为已撤回。
inline std::string UpsertRecalled(const std::string& session_id, int64_t msg_seq,
                                  int64_t sender_id,
                                  const std::string& msg_type,
                                  int64_t timestamp_ms,
                                  const std::string& client_msg_id) {
    const std::string type = msg_type.empty() ? std::string("text") : msg_type;
    return fmt::format(
        "INSERT INTO message ({}) VALUES ({}, {}, {}, {}, '', {}, {}, 1) "
        "ON DUPLICATE KEY UPDATE content_json='', recalled=1",
        kCols, SqlQuote(session_id), msg_seq, sender_id, SqlQuote(type),
        timestamp_ms, SqlQuote(client_msg_id));
}

}  // namespace message
}  // namespace sql
}  // namespace zvcast
