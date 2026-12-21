#include "session_dao.h"

#include "logging.h"
#include "sql/session_sql.h"

namespace zvcast {
namespace {

Session SessionFromRow(const std::vector<protocol::MySQLCell>& row) {
    Session session;
    if (row.size() >= 6) {
        session.id = CellStr(row[0]);
        session.type =
            CellI64(row[1]) == 1 ? SessionType::kGroup : SessionType::kSingle;
        session.user1_id = CellI64(row[2]);
        session.user2_id = CellI64(row[3]);
        session.room_id = CellI64(row[4]);
        session.last_msg_seq = CellI64(row[5]);
    }
    return session;
}

}  // namespace

void SessionDao::FetchSession(SeriesWork* cur, const std::string& session_id,
                              SessionDone cb) {
    push_mysql_query(
        cur, mysql_url_, sql::session::SelectById(session_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, Session{},
                   r.error_msg.empty() ? "query session failed" : r.error_msg);
                return;
            }
            if (r.rows.empty()) {
                cb(false, Session{}, "session not found");
                return;
            }
            cb(true, SessionFromRow(r.rows[0]), {});
        });
}

void SessionDao::GetSessionById(SeriesWork* cur, const std::string& session_id,
                                SessionDone cb) {
    if (mysql_url_.empty() || session_id.empty()) {
        if (cb) cb(false, Session{}, "invalid arguments");
        return;
    }
    FetchSession(cur, session_id, std::move(cb));
}

void SessionDao::ListUserSingleSessions(SeriesWork* cur, int64_t user_id,
                                        SessionListDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::session::ListUserSingle(user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list sessions failed" : r.error_msg);
                return;
            }
            std::vector<Session> sessions;
            sessions.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                sessions.push_back(SessionFromRow(row));
            }
            cb(true, std::move(sessions), {});
        });
}

}  // namespace zvcast
