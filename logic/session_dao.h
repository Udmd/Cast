#pragma once

#include <functional>
#include <string>
#include <vector>

#include "model.h"
#include "wf_mysql.h"

namespace zvcast {

class SessionDao {
   public:
    explicit SessionDao(std::string mysql_url)
        : mysql_url_(std::move(mysql_url)) {}

    using SessionDone =
        std::function<void(bool ok, Session session, std::string err)>;
    using SessionListDone =
        std::function<void(bool ok, std::vector<Session> sessions, std::string err)>;

    void GetSessionById(SeriesWork* cur, const std::string& session_id,
                        SessionDone cb);
    void ListUserSingleSessions(SeriesWork* cur, int64_t user_id,
                                SessionListDone cb);

   private:
    void FetchSession(SeriesWork* cur, const std::string& session_id,
                      SessionDone cb);

    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
