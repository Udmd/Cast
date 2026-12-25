#include "user_dao.h"

#include <algorithm>
#include <utility>

#include "logging.h"
#include "password_hash.h"
#include "sql/user_sql.h"

namespace zvcast {
namespace {

User UserFromRow(const std::vector<protocol::MySQLCell>& row) {
    User user;
    if (row.size() >= 7) {
        user.id = CellI64(row[0]);
        user.account = CellStr(row[1]);
        user.name = CellStr(row[2]);
        user.password_algo = CellStr(row[3]);
        user.password_iterations = static_cast<int>(CellI64(row[4]));
        user.password_salt = CellStr(row[5]);
        user.password_hash = CellStr(row[6]);
        // 兼容未迁移的旧行：password_hash 里仍是 algo$iter$salt$hash 组合串，
        // 读出来拆成独立字段，登录成功后会回写分列。
        if (user.password_salt.empty() &&
            user.password_hash.find('$') != std::string::npos) {
            const auto parsed = ParsePasswordHash(user.password_hash);
            if (parsed.ok) {
                user.password_algo = parsed.algorithm;
                user.password_iterations = parsed.iterations;
                user.password_salt = parsed.salt_hex;
                user.password_hash = parsed.hash_hex;
                user.password_legacy_format = true;
            }
        }
    }
    return user;
}

}  // namespace

void UserDao::CreateUser(SeriesWork* cur, const std::string& account,
                         const std::string& name, const std::string& algorithm,
                         int iterations, const std::string& salt,
                         const std::string& password_hash, CreateDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, 0, "mysql url not initialized");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::user::Insert(account, name, algorithm, iterations, salt,
                          password_hash),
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


void UserDao::GetUserById(SeriesWork* cur, int64_t user_id, UserDone cb) {
    if (mysql_url_.empty() || user_id <= 0) {
        if (cb) cb(false, User{}, "user not found");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user::SelectById(user_id),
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

void UserDao::GetUserNamesByIds(SeriesWork* cur, std::vector<int64_t> ids,
                                NamesDone cb) {
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    if (mysql_url_.empty() || ids.empty()) {
        if (cb) cb(true, {}, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::user::SelectNamesByIds(ids),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "query user names failed"
                                       : r.error_msg);
                return;
            }
            std::unordered_map<int64_t, std::string> names;
            names.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 2) continue;
                names[CellI64(row[0])] = CellStr(row[1]);
            }
            cb(true, std::move(names), {});
        });
}

void UserDao::UpdatePasswordHash(SeriesWork* cur, int64_t user_id,
                                 const std::string& algorithm, int iterations,
                                 const std::string& salt,
                                 const std::string& password_hash,
                                 UpdateDone cb) {
    if (mysql_url_.empty() || user_id <= 0 || algorithm.empty() ||
        iterations <= 0 || salt.empty() || password_hash.empty()) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::user::UpdatePasswordHash(user_id, algorithm, iterations, salt,
                                      password_hash),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, r.error_msg.empty() ? "update password hash failed"
                                              : r.error_msg);
                return;
            }
            cb(true, {});
        });
}

}  // namespace zvcast
