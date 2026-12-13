#pragma once

#include "model.h"
#include "wf_mysql.h"

#include <functional>
#include <string>

namespace zvcast {

class UserDao {
   public:
    explicit UserDao(std::string mysql_url) : mysql_url_(std::move(mysql_url)) {}

    using UserDone = std::function<void(bool ok, User user, std::string err)>;
    using CreateDone =
        std::function<void(bool ok, int64_t user_id, std::string err)>;

    void CreateUser(SeriesWork* cur, const std::string& account,
                    const std::string& name, const std::string& password,
                    CreateDone cb);

    void GetUserByAccount(SeriesWork* cur, const std::string& account, UserDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
