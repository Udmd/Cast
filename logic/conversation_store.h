#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "co_task.h"
#include "model.h"
#include "series_push.h"

namespace zvcast {

class MessageDao;
class RedisStore;
class ChatMessage;

// 会话热窗口读写：
//   CacheRecentMessage：Kafka 确认后、ACK 前写入 session:<sid>:recent（单聊/聊天室）。
//   GetHistory：ParallelWork 并行读 MySQL 与 recent ZSET，按 msg_seq 合并去重。
class ConversationStore {
   public:
    struct HistoryResult {
        bool ok{false};
        std::vector<Message> messages;  // 按 msg_seq 升序
        std::string err;
    };

    ConversationStore(RedisStore* redis, MessageDao* messages, int recent_keep)
        : redis_(redis), messages_(messages), recent_keep_(recent_keep) {}

    // 成功或按规则跳过返回 true；写失败重试 3 次后返回 false（记日志与失败计数）。
    co::Task<bool> CacheRecentMessage(SeriesWork* series,
                                      const ChatMessage& message);

    // 并行查 MySQL ListMessages 与 Redis ListRecentMessages；
    // Redis 失败时降级返回 MySQL 结果并打 ERROR 日志。
    co::Task<HistoryResult> GetHistory(SeriesWork* series,
                                       const std::string& session_id,
                                       int64_t anchor_seq, int limit);

   private:
    RedisStore* redis_;
    MessageDao* messages_;
    int recent_keep_{200};
};

}  // namespace zvcast
