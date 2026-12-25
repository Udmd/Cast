#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `user` 的文本 SQL；建表语句见 sql/schema.sql。
namespace zvcast {
namespace sql {
namespace user {

inline constexpr std::string_view kSelectCols =
    "id, account, name, password_algo, password_iterations, password_salt, "
    "password_hash";
inline constexpr std::string_view kInsertCols =
    "account, name, password_algo, password_iterations, password_salt, "
    "password_hash";

inline std::string Insert(const std::string& account, const std::string& name,
                          const std::string& algorithm, int iterations,
                          const std::string& salt, const std::string& hash) {
    return fmt::format("INSERT INTO user({}) VALUES({}, {}, {}, {}, {}, {})",
                       kInsertCols, SqlQuote(account), SqlQuote(name),
                       SqlQuote(algorithm), iterations, SqlQuote(salt),
                       SqlQuote(hash));
}

inline std::string SelectByAccount(const std::string& account) {
    return fmt::format("SELECT {} FROM user WHERE account = {} LIMIT 1",
                       kSelectCols, SqlQuote(account));
}

inline std::string UpdatePasswordHash(int64_t user_id,
                                      const std::string& algorithm,
                                      int iterations, const std::string& salt,
                                      const std::string& hash) {
    return fmt::format(
        "UPDATE user SET password_algo = {}, password_iterations = {}, "
        "password_salt = {}, password_hash = {} WHERE id = {}",
        SqlQuote(algorithm), iterations, SqlQuote(salt), SqlQuote(hash),
        user_id);
}

inline std::string SelectById(int64_t user_id) {
    return fmt::format("SELECT {} FROM user WHERE id = {} LIMIT 1",
                       kSelectCols, user_id);
}

// 批量取用户名（私聊会话列表一次查完，避免逐会话 N+1）。
inline std::string SelectNamesByIds(const std::vector<int64_t>& ids) {
    if (ids.empty()) return {};
    std::string list;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i > 0) list += ", ";
        list += std::to_string(ids[i]);
    }
    return fmt::format("SELECT id, name FROM user WHERE id IN ({})", list);
}

}  // namespace user
}  // namespace sql
}  // namespace zvcast
