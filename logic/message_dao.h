#pragma once

#include <functional>
#include <string>
#include <utility>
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

    // /api/sync 批量增量：每个 (session_id, cursor) 取 msg_seq > cursor 的最新
    // limit 条，用一条 UNION ALL SQL 查完。回调里 msgs 按会话混排，调用方分组。
    void ListMessagesAfterBatch(
        SeriesWork* cur,
        const std::vector<std::pair<std::string, int64_t>>& queries, int limit,
        ListDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
