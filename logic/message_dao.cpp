#include "message_dao.h"

#include "logging.h"
#include "sql/message_sql.h"
#include "sql/user_message_hidden_sql.h"

namespace zvcast {
namespace {

Message MessageFromRow(const std::vector<protocol::MySQLCell>& row) {
    Message msg;
    if (row.size() >= 7) {
        msg.session_id = CellStr(row[0]);
        msg.msg_seq = CellI64(row[1]);
        msg.sender_id = CellI64(row[2]);
        msg.msg_type = CellStr(row[3]);
        msg.content_json = CellStr(row[4]);
        msg.timestamp_ms = CellI64(row[5]);
        msg.client_msg_id = CellStr(row[6]);
        if (row.size() >= 8) msg.recalled = CellI64(row[7]) != 0;
        msg.msg_id = fmt::format("{}-{}", msg.session_id, msg.msg_seq);
    }
    return msg;
}

}  // namespace

void MessageDao::ListMessagesAfterBatch(
    SeriesWork* cur,
    const std::vector<std::pair<std::string, int64_t>>& queries, int limit,
    ListDone cb) {
    if (queries.empty()) {
        if (cb) cb(true, {}, {});
        return;
    }
    if (mysql_url_.empty()) {
        if (cb) cb(false, {}, "mysql url not initialized");
        return;
    }
    if (limit <= 0) limit = 20;
    push_mysql_query(
        cur, mysql_url_, sql::message::ListAfterBatch(queries, limit),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list incremental messages failed"
                                       : r.error_msg);
                return;
            }
            std::vector<Message> msgs;
            msgs.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                msgs.push_back(MessageFromRow(row));
            }
            cb(true, std::move(msgs), {});
        });
}

void MessageDao::GetMessageByPk(SeriesWork* cur, const std::string& session_id,
                                int64_t msg_seq, GetDone cb) {
    if (mysql_url_.empty() || session_id.empty() || msg_seq <= 0) {
        if (cb) cb(false, Message{}, "message not found");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::message::SelectFullByPk(session_id, msg_seq),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, Message{},
                   r.error_msg.empty() ? "query message failed" : r.error_msg);
                return;
            }
            if (r.rows.empty()) {
                cb(false, Message{}, "message not found");
                return;
            }
            cb(true, MessageFromRow(r.rows[0]), {});
        });
}

void MessageDao::HideForUser(SeriesWork* cur, int64_t user_id,
                             const std::string& session_id, int64_t msg_seq,
                             Done cb) {
    if (mysql_url_.empty() || user_id <= 0 || session_id.empty() ||
        msg_seq <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::user_message_hidden::InsertIgnore(user_id, session_id, msg_seq),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            cb(r.success, r.success ? std::string()
                                    : (r.error_msg.empty() ? "hide message failed"
                                                           : r.error_msg));
        });
}

void MessageDao::ListHiddenForUser(SeriesWork* cur, int64_t user_id,
                                   HiddenListDone cb) {
    if (mysql_url_.empty() || user_id <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user_message_hidden::ListByUser(user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list hidden messages failed"
                                       : r.error_msg);
                return;
            }
            std::vector<std::pair<std::string, int64_t>> rows;
            rows.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 2) continue;
                rows.emplace_back(CellStr(row[0]), CellI64(row[1]));
            }
            cb(true, std::move(rows), {});
        });
}

void MessageDao::ListMessages(SeriesWork* cur, const std::string& session_id,
                              int64_t anchor_seq, int limit, ListDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, {}, "mysql url not initialized");
        return;
    }
    if (limit <= 0) limit = 20;
    push_mysql_query(
        cur, mysql_url_,
        (anchor_seq > 0)
            ? sql::message::ListBefore(session_id, anchor_seq, limit)
            : sql::message::ListLatest(session_id, limit),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list messages failed" : r.error_msg);
                return;
            }
            std::vector<Message> msgs;
            msgs.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                msgs.push_back(MessageFromRow(row));
            }
            cb(true, std::move(msgs), {});
        });
}

}  // namespace zvcast
