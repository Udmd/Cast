#pragma once

#include <functional>
#include <string>
#include <vector>

#include "model.h"
#include "wf_mysql.h"

namespace zvcast {

class MessageDao {
   public:
    explicit MessageDao(std::string mysql_url)
        : mysql_url_(std::move(mysql_url)) {}

    using ListDone =
        std::function<void(bool ok, std::vector<Message> messages, std::string err)>;

    void ListMessages(SeriesWork* cur, const std::string& session_id,
                      int64_t anchor_seq, int limit, ListDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
