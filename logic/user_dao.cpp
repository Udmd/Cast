#include "user_dao.h"

#include "logging.h"
#include "sql/user_sql.h"

namespace zvcast {
namespace {

User UserFromRow(const std::vector<protocol::MySQLCell>& row) {
    User user;
    if (row.size() >= 4) {
        user.id = CellI64(row[0]);
        user.account = CellStr(row[1]);
        user.name = CellStr(row[2]);
        user.password_hash = CellStr(row[3]);
    }
    return user;
}

}  // namespace

void UserDao::CreateUser(SeriesWork* cur, const std::string& account,
                         const std::string& name, const std::string& password,
                         CreateDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, 0, "mysql url not initialized");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user::Insert(account, name, password),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, 0,
                   r.error_msg.empty() ? "create user failed" : r.error_msg);
                return;
            }
            cb(true, static_cast<int64_t>(r.insert_id), {});
        });
}

void UserDao::GetUserByAccount(SeriesWork* cur, const std::string& account,
                               UserDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, User{}, "mysql url not initialized");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user::SelectByAccount(account),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, User{},
                   r.error_msg.empty() ? "query user failed" : r.error_msg);
                return;
            }
            if (r.rows.empty()) {
                cb(false, User{}, "user not found");
                return;
            }
            cb(true, UserFromRow(r.rows[0]), {});
        });
}

}  // namespace zvcast
