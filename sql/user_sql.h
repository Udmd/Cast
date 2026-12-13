#pragma once

#include <string>
#include <string_view>

#include "fmt.h"
#include "wf_mysql.h"

// 表 `user` 的文本 SQL；建表语句见 sql/schema.sql。
namespace zvcast {
namespace sql {
namespace user {

inline constexpr std::string_view kSelectCols =
    "id, account, name, password_hash";
inline constexpr std::string_view kInsertCols = "account, name, password_hash";

inline std::string Insert(const std::string& account, const std::string& name,
                          const std::string& password_hash) {
    return fmt::format("INSERT INTO user({}) VALUES({}, {}, {})", kInsertCols,
                       SqlQuote(account), SqlQuote(name),
                       SqlQuote(password_hash));
}

inline std::string SelectByAccount(const std::string& account) {
    return fmt::format("SELECT {} FROM user WHERE account = {} LIMIT 1",
                       kSelectCols, SqlQuote(account));
}

}  // namespace user
}  // namespace sql
}  // namespace zvcast
