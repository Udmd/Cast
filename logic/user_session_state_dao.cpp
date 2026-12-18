#include "user_session_state_dao.h"

#include "logging.h"
#include "sql/user_session_state_sql.h"

namespace zvcast {

void UserSessionStateDao::UpsertReadSeq(SeriesWork* cur, int64_t user_id,
                                        const std::string& session_id,
                                        int64_t read_seq, Done cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, "mysql url not initialized");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::user_session_state::UpsertReadSeq(user_id, session_id, read_seq),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            cb(r.success, r.success ? std::string() : r.error_msg);
        });
}

void UserSessionStateDao::ListReadSeqs(SeriesWork* cur, int64_t user_id,
                                       ReadMapDone cb) {
    if (mysql_url_.empty() || user_id <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user_session_state::ListReadSeqs(user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list read seqs failed" : r.error_msg);
                return;
            }
            std::unordered_map<std::string, int64_t> reads;
            reads.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 2) continue;
                reads[CellStr(row[0])] = CellI64(row[1]);
            }
            cb(true, std::move(reads), {});
        });
}

void UserSessionStateDao::GetReadSeq(SeriesWork* cur, int64_t user_id,
                                     const std::string& session_id,
                                     SeqDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, 0, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::user_session_state::SelectReadSeq(user_id, session_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, 0, r.error_msg);
                return;
            }
            if (r.rows.empty() || r.rows[0].empty()) {
                cb(true, 0, {});
                return;
            }
            cb(true, CellI64(r.rows[0][0]), {});
        });
}

}  // namespace zvcast
