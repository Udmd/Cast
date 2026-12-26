#pragma once

#include <map>
#include <set>
#include <string>

#include "co_task.h"
#include "config.h"
#include "conversation_store.h"
#include "group_dao.h"
#include "job/comet_srpc_client.h"
#include "kafka_producer.h"
#include "message_dao.h"
#include "rate_limit.h"
#include "redis_store.h"
#include "series_push.h"
#include "zvcast.pb.h"

namespace zvcast {

class SessionDao;

// Logic 的 RPC 业务。srpc 外壳（srpc_service.cpp）只负责把协程挂到
// 请求 series 上；series 跑完 srpc 才回包，所以 request / response 指针在
// 协程结束前一直有效。
class LogicHandler {
   public:
    LogicHandler(RedisStore* redis, KafkaProducer* producer, MessageDao* messages,
                 GroupDao* groups, GroupCache* group_cache, SessionDao* sessions,
                 const Config& cfg);
    LogicHandler(RedisStore* redis, KafkaProducer* producer)
        : LogicHandler(redis, producer, nullptr, nullptr, nullptr, nullptr,
                       Config{}) {}

    // GET token:<token> → uid，再 HSET route:<uid> conn_id comet_id。
    co::Task<void> VerifyToken(SeriesWork* series, const VerifyTokenRequest* req,
                               VerifyTokenReply* resp);

    // 上行入口：按 req->kind 分发单聊消息 / 撤回 / 仅自己删除。
    co::Task<void> SendUpstream(SeriesWork* series,
                                const UpstreamMessageRequest* req,
                                UpstreamMessageReply* resp);

    // HDEL route:<uid> conn_id。只删这一条连接。
    co::Task<void> UserOffline(SeriesWork* series, const UserOfflineRequest* req,
                               SimpleReply* resp);

   private:
    co::Task<void> SendChat(SeriesWork* series,
                            const UpstreamMessageRequest* req,
                            UpstreamMessageReply* resp);
    co::Task<void> SendGroupChat(SeriesWork* series,
                                 const UpstreamMessageRequest* req,
                                 UpstreamMessageReply* resp);
    co::Task<std::optional<std::vector<int64_t>>> LoadGroupMembers(
        SeriesWork* series, int64_t gid);
    co::Task<void> HandleRecall(SeriesWork* series,
                                const UpstreamMessageRequest* req,
                                UpstreamMessageReply* resp);
    co::Task<void> HandleDeleteSelf(SeriesWork* series,
                                    const UpstreamMessageRequest* req,
                                    UpstreamMessageReply* resp);
    co::Task<void> HandleTyping(SeriesWork* series,
                                const UpstreamMessageRequest* req,
                                UpstreamMessageReply* resp);
    bool IsAdminUid(int64_t uid) const;
    // 每用户 / 每会话发言令牌桶；必须在 IncrSessionSeq 之前调用。
    bool AllowSend(int64_t uid, const std::string& session_id);
    // Complete 幂等状态（DONE），失败重试最多 3 次；仍失败只记 ERROR 日志。
    co::Task<bool> CompleteIdempotencyWithRetry(SeriesWork* series,
                                                int64_t uid,
                                                std::string client_msg_id,
                                                std::string owner,
                                                std::string packed);

    RedisStore* redis_;
    KafkaProducer* producer_;  // topic push_to_comet
    MessageDao* messages_;     // 撤回校验回源 / 仅自己删除
    GroupDao* groups_;         // 群成员校验 / 群扇出 targets
    GroupCache* group_cache_;  // 进程内群成员缓存（TTL ≤ 1s，写路径失效）
    SessionDao* sessions_;     // 会话序号 MySQL 号段预租
    ConversationStore recent_store_;  // session:{sid}:recent 热窗口
    RateSpec send_user_spec_;
    RateSpec send_room_spec_;
    ShardedRateLimiter send_limiter_{64};
    int recall_window_sec_{120};
    int group_cache_ttl_ms_{1000};
    int idemp_pending_ttl_sec_{30};
    int idemp_done_ttl_sec_{86400};
    int64_t seq_lease_batch_{100};
    std::set<int64_t> admin_user_ids_;
    std::map<std::string, std::string> comet_addrs_;  // comet_id → host:port
    CometSrpcClient comet_client_;  // typing 直连目标 Comet Push RPC
};

}  // namespace zvcast
