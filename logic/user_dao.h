#pragma once

#include "model.h"
#include "wf_mysql.h"

#include <functional>
#include <string>
#include <unordered_map>
#include <vector>

namespace zvcast {

class UserDao {
   public:
    explicit UserDao(std::string mysql_url) : mysql_url_(std::move(mysql_url)) {}

    using UserDone = std::function<void(bool ok, User user, std::string err)>;
    using CreateDone =
        std::function<void(bool ok, int64_t user_id, std::string err)>;
    using NamesDone = std::function<void(
        bool ok, std::unordered_map<int64_t, std::string> names, std::string err)>;
    using UpdateDone = std::function<void(bool ok, std::string err)>;

    void CreateUser(SeriesWork* cur, const std::string& account,
                    const std::string& name, const std::string& algorithm,
                    int iterations, const std::string& salt,
                    const std::string& password_hash, CreateDone cb);

    void GetUserByAccount(SeriesWork* cur, const std::string& account, UserDone cb);
    void GetUserById(SeriesWork* cur, int64_t user_id, UserDone cb);
    // 批量取 id → name。
    void GetUserNamesByIds(SeriesWork* cur, std::vector<int64_t> ids,
                           NamesDone cb);
    // 登录时平滑升级口令哈希（算法 / 迭代次数 / 盐 / 哈希分列存储）。
    void UpdatePasswordHash(SeriesWork* cur, int64_t user_id,
                            const std::string& algorithm, int iterations,
                            const std::string& salt,
                            const std::string& password_hash, UpdateDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
