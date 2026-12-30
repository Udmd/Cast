#pragma once

#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>

#include "co_task.h"
#include "config.h"
#include "conversation_store.h"
#include "group_dao.h"
#include "job/comet_srpc_client.h"
#include "kafka_producer.h"
#include "message_dao.h"
#include "message_pipeline.h"
#include "rate_limit.h"
#include "redis_store.h"
#include "room_dao.h"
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
                 RoomDao* rooms, const Config& cfg);
    LogicHandler(RedisStore* redis, KafkaProducer* producer)
        : LogicHandler(redis, producer, nullptr, nullptr, nullptr, nullptr,
                       nullptr, Config{}) {}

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

    // 聊天室在线上报：fencing + room_member 资格 + Redis RoomJoinAtomic。
    co::Task<void> ReportRoomJoin(SeriesWork* series,
                                  const ReportRoomJoinRequest* req,
                                  ReportRoomJoinReply* resp);
    co::Task<void> ReportRoomLeave(SeriesWork* series,
                                   const ReportRoomLeaveRequest* req,
                                   SimpleReply* resp);

    // Comet 启动获取严格单调递增 fencing_token（INCR fence:{comet_id}）。
    co::Task<void> AcquireCometFence(SeriesWork* series,
                                     const AcquireCometFenceRequest* req,
                                     AcquireCometFenceReply* resp);
    // Comet 心跳续租：校验 fence 后按单批 ≤256 刷新 route/room expiry。
    co::Task<void> RenewPresence(SeriesWork* series,
                                 const RenewPresenceRequest* req,
                                 RenewPresenceReply* resp);

   private:
    // 0=通过；409=stale comet fencing token；503=Redis 出错。
    co::Task<int> CheckCometFence(SeriesWork* series,
                                  const std::string& comet_id,
                                  const std::string& fencing_token);
    co::Task<void> SendChat(SeriesWork* series, const UpstreamTarget& target,
                            UpstreamMessageReply* resp);
    co::Task<void> SendGroupChat(SeriesWork* series,
                                 const UpstreamTarget& target,
                                 UpstreamMessageReply* resp);
    co::Task<void> SendChatroom(SeriesWork* series,
                                const UpstreamTarget& target,
                                UpstreamMessageReply* resp);
    co::Task<std::optional<std::vector<std::string>>> GetRoomNodesCached(
        SeriesWork* series, int64_t room_id);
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
    UpstreamSendFlow::Deps MakeSendDeps();

    RedisStore* redis_;
    KafkaProducer* producer_;  // topic push_to_comet
    MessageDao* messages_;     // 撤回校验回源 / 仅自己删除
    GroupDao* groups_;         // 群成员校验 / 群扇出 targets
    GroupCache* group_cache_;  // 进程内群成员缓存（TTL ≤ 1s，写路径失效）
    SessionDao* sessions_;     // 会话序号 MySQL 号段预租
    RoomDao* rooms_;           // 聊天室房间与订阅关系
    ConversationStore recent_store_;  // session:{sid}:recent 热窗口
    SendRateGate send_rate_;   // 每用户 / 每会话发送令牌桶
    int recall_window_sec_{120};
    int group_cache_ttl_ms_{1000};
    int idemp_pending_ttl_sec_{30};
    int idemp_done_ttl_sec_{86400};
    int64_t seq_lease_batch_{100};
    bool room_fanout_broadcast_{true};
    int room_cache_ttl_ms_{1000};
    int64_t presence_lease_ms_{30000};
    struct RoomNodesCacheEntry {
        int64_t expire_ms{0};
        std::vector<std::string> nodes;
    };
    std::mutex room_nodes_mu_;
    std::unordered_map<int64_t, RoomNodesCacheEntry> room_nodes_cache_;
    std::set<int64_t> admin_user_ids_;
    std::map<std::string, std::string> comet_addrs_;  // comet_id → host:port
    CometSrpcClient comet_client_;  // typing 直连目标 Comet Push RPC
};

}  // namespace zvcast
