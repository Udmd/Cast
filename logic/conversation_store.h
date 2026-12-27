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
class SessionDao;
class UserSessionStateDao;
class ChatMessage;

// 会话热窗口与已读/未读：
//   CacheRecentMessage：Kafka 确认后、ACK 前写入 session:<sid>:recent（单聊/聊天室）。
//   GetHistory：ParallelWork 并行读 MySQL 与 recent ZSET，按 msg_seq 合并去重。
//   MarkRead / GetUnread：已读游标上界夹紧 + Redis 读缓存。
class ConversationStore {
   public:
    struct HistoryResult {
        bool ok{false};
        std::vector<Message> messages;  // 按 msg_seq 升序
        std::string err;
    };
    struct MarkReadResult {
        bool ok{false};
        bool changed{false};
        int64_t read_seq{0};  // 最终生效游标
        std::string err;
    };
    struct UnreadResult {
        bool ok{false};
        int64_t unread{0};
        int64_t read_seq{0};
        std::string err;
    };

    ConversationStore(RedisStore* redis, MessageDao* messages, int recent_keep,
                      SessionDao* sessions = nullptr,
                      UserSessionStateDao* states = nullptr)
        : redis_(redis),
          messages_(messages),
          recent_keep_(recent_keep),
          sessions_(sessions),
          states_(states) {}

    // 成功或按规则跳过返回 true；写失败重试 3 次后返回 false（记日志与失败计数）。
    co::Task<bool> CacheRecentMessage(SeriesWork* series,
                                      const ChatMessage& message);

    // 并行查 MySQL ListMessages 与 Redis ListRecentMessages；
    // Redis 失败时降级返回 MySQL 结果并打 ERROR 日志。
    co::Task<HistoryResult> GetHistory(SeriesWork* series,
                                       const std::string& session_id,
                                       int64_t anchor_seq, int limit);

    // 已读游标上界夹紧到当前已发出 max seq（Redis 无计数器时回退 MySQL
    // session.last_msg_seq）；MySQL GREATEST 成功后同步 Redis 单调缓存。
    co::Task<MarkReadResult> MarkRead(SeriesWork* series, int64_t user_id,
                                      const std::string& session_id,
                                      int64_t requested_read_seq);

    // 未读 = max(persisted - max(read_seq, join_seq), 0)（再扣撤回特殊序号）；
    // 读游标优先 Redis read_seq:{sid}:uid:{uid}，未命中回源 MySQL 并回填。
    co::Task<UnreadResult> GetUnread(SeriesWork* series, int64_t user_id,
                                     const std::string& session_id,
                                     int64_t join_seq = 0);

   private:
    RedisStore* redis_;
    MessageDao* messages_;
    int recent_keep_{200};
    SessionDao* sessions_{nullptr};
    UserSessionStateDao* states_{nullptr};
};

}  // namespace zvcast
