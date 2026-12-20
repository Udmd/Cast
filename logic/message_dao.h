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
    using Done = std::function<void(bool ok, std::string err)>;
    using GetDone =
        std::function<void(bool found, Message msg, std::string err)>;
    using HiddenListDone = std::function<void(
        bool ok, std::vector<std::pair<std::string, int64_t>> rows, std::string err)>;

    void ListMessages(SeriesWork* cur, const std::string& session_id,
                      int64_t anchor_seq, int limit, ListDone cb);

    // /api/sync 批量增量：每个 (session_id, cursor) 取 msg_seq > cursor 的最新
    // limit 条，用一条 UNION ALL SQL 查完。回调里 msgs 按会话混排，调用方分组。
    void ListMessagesAfterBatch(
        SeriesWork* cur,
        const std::vector<std::pair<std::string, int64_t>>& queries, int limit,
        ListDone cb);

    // 按 (session_id, msg_seq) 取原始消息（含 recalled 状态）。
    void GetMessageByPk(SeriesWork* cur, const std::string& session_id,
                        int64_t msg_seq, GetDone cb);

    // 仅自己删除：写入 user_message_hidden。
    void HideForUser(SeriesWork* cur, int64_t user_id,
                     const std::string& session_id, int64_t msg_seq, Done cb);
    // 取该用户全部隐藏记录（首次回填 Redis 缓存用）。
    void ListHiddenForUser(SeriesWork* cur, int64_t user_id, HiddenListDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
