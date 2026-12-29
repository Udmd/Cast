#include "session_dao.h"

#include <algorithm>
#include <memory>
#include <utility>

#include "logging.h"
#include "sql/session_seq_sql.h"
#include "sql/session_sql.h"

namespace zvcast {
namespace {

constexpr int kMysqlTableNotExists = 1146;  // ER_NO_SUCH_TABLE
constexpr int kMaxLeaseRetries = 64;

Session SessionFromRow(const std::vector<protocol::MySQLCell>& row) {
    Session session;
    if (row.size() >= 6) {
        session.id = CellStr(row[0]);
        const int64_t stype = CellI64(row[1]);
        session.type = stype == 2   ? SessionType::kRoom
                       : stype == 1 ? SessionType::kGroup
                                    : SessionType::kSingle;
        session.user1_id = CellI64(row[2]);
        session.user2_id = CellI64(row[3]);
        session.room_id = CellI64(row[4]);
        session.last_msg_seq = CellI64(row[5]);
    }
    return session;
}

// LeaseSessionSeq 的异步状态机：SELECT → (无行时) INSERT IGNORE → CAS UPDATE。
// CAS 失败说明别的实例刚推进过水位，重新读当前值再试。
struct SeqLeaseState : std::enable_shared_from_this<SeqLeaseState> {
    SeriesWork* cur{nullptr};
    std::string mysql_url;
    std::string session_id;
    int64_t batch{1};
    int64_t floor_hint{0};
    SessionDao::SeqLeaseDone cb;
    int retries{0};
    bool create_attempted{false};

    void finish(bool ok, SessionSeqLease lease, std::string err) {
        auto done = std::move(cb);
        if (done) done(ok, lease, std::move(err));
    }

    void fail_or_create(const MySQLQueryResult& r, const char* what) {
        if (!create_attempted && r.error_code == kMysqlTableNotExists) {
            create_attempted = true;
            push_mysql_query(
                cur, mysql_url, sql::session_seq::CreateTable(),
                [st = shared_from_this()](WFMySQLTask*,
                                          const MySQLQueryResult& cr) {
                    if (!cr.success) {
                        st->finish(false, {},
                                   cr.error_msg.empty()
                                       ? std::string("create session_seq failed")
                                       : cr.error_msg);
                        return;
                    }
                    st->start();
                });
            return;
        }
        fail(r, what);
    }

    void fail(const MySQLQueryResult& r, const char* what) {
        finish(false, {},
               r.error_msg.empty() ? std::string(what) : r.error_msg);
    }

    void start() {
        push_mysql_query(
            cur, mysql_url,
            sql::session_seq::SelectReservedHigh(session_id),
            [st = shared_from_this()](WFMySQLTask*,
                                      const MySQLQueryResult& r) {
                if (!r.success) {
                    st->fail_or_create(r, "select session_seq failed");
                    return;
                }
                if (!r.rows.empty() && !r.rows[0].empty()) {
                    st->try_cas(CellI64(r.rows[0][0]));
                    return;
                }
                st->query_persisted_floor();
            });
    }

    void query_persisted_floor() {
        push_mysql_query(
            cur, mysql_url,
            sql::session_seq::SelectMaxPersistedSeq(session_id),
            [st = shared_from_this()](WFMySQLTask*,
                                      const MySQLQueryResult& r) {
                if (!r.success) {
                    st->fail_or_create(r, "query persisted max seq failed");
                    return;
                }
                int64_t persisted = 0;
                if (!r.rows.empty() && !r.rows[0].empty()) {
                    persisted = CellI64(r.rows[0][0]);
                }
                const int64_t initial = std::max(st->floor_hint, persisted);
                st->insert_row(initial);
            });
    }

    void insert_row(int64_t initial) {
        push_mysql_query(
            cur, mysql_url,
            sql::session_seq::InsertIgnore(session_id, initial),
            [st = shared_from_this(), initial](WFMySQLTask*,
                                               const MySQLQueryResult& r) {
                if (!r.success) {
                    st->fail_or_create(r, "insert session_seq failed");
                    return;
                }
                if (r.affected_rows > 0) {
                    st->try_cas(initial);
                    return;
                }
                // 并发下别的实例先插入/更新了行，重新读取当前值。
                st->retry_or_fail();
            });
    }

    void retry_or_fail() {
        if (++retries > kMaxLeaseRetries) {
            finish(false, {}, "lease session seq retry exhausted");
            return;
        }
        start();
    }

    void try_cas(int64_t expected) {
        push_mysql_query(
            cur, mysql_url,
            sql::session_seq::CasAdd(session_id, expected, batch),
            [st = shared_from_this(), expected](WFMySQLTask*,
                                                const MySQLQueryResult& r) {
                if (!r.success) {
                    st->fail_or_create(r, "cas session_seq failed");
                    return;
                }
                if (r.affected_rows == 1) {
                    st->finish(true, SessionSeqLease{expected,
                                                     expected + st->batch},
                               {});
                    return;
                }
                // CAS 冲突：有别的实例推进了 reserved_high，重读再试。
                st->retry_or_fail();
            });
    }
};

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

void SessionDao::LeaseSessionSeq(SeriesWork* cur,
                                 const std::string& session_id, int64_t batch,
                                 int64_t floor_hint, SeqLeaseDone cb) {
    if (mysql_url_.empty() || session_id.empty() || batch <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    auto state = std::make_shared<SeqLeaseState>();
    state->cur = cur;
    state->mysql_url = mysql_url_;
    state->session_id = session_id;
    state->batch = batch;
    state->floor_hint = floor_hint > 0 ? floor_hint : 0;
    state->cb = std::move(cb);
    state->start();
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
