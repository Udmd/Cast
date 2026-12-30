#pragma once

#include "co_task.h"
#include "config.h"
#include "conversation_store.h"
#include "group_dao.h"
#include "message_dao.h"
#include "message_pipeline.h"
#include "net/http_server_lite.h"
#include "rate_limit.h"
#include "room_dao.h"
#include "redis_store.h"
#include "session_dao.h"
#include "user_dao.h"
#include "user_session_state_dao.h"

#include <cstdint>
#include <set>
#include <string>
#include <vector>

namespace zvcast {

class KafkaProducer;

// Logic HTTP :9101。基础版 6 个接口 + /api/sync + /health：
//   register / login                                   http_handlers_auth.cpp
//   session/list_single / history / mark_read / unread  http_handlers_message.cpp
//   sync                                                http_handlers_sync.cpp
//
// 每个请求一个协程，挂在该请求的 series 上；series 跑完才回包。
// 发消息只有 WS 一条上行，HTTP 不提供发送接口。
class HttpApiServer {
   public:
    using RequestContextPtr = ::zvcast::net::RequestContextPtr;

    struct Deps {
        RedisStore* redis{nullptr};
        UserDao* users{nullptr};
        SessionDao* sessions{nullptr};
        MessageDao* messages{nullptr};
        UserSessionStateDao* states{nullptr};
        KafkaProducer* producer{nullptr};  // mark_read 推 read_sync 事件
        GroupDao* groups{nullptr};
        GroupCache* group_cache{nullptr};
        RoomDao* rooms{nullptr};
        KafkaProducer* broadcast_producer{nullptr};  // 广播第三路 broadcast_task
    };

    HttpApiServer(uint16_t port, Deps deps, const Config& config);

    bool start() { return server_.start(); }
    void stop() { server_.stop(); }

   private:
    using Handler = co::Task<void> (HttpApiServer::*)(RequestContextPtr);

    void onRequest(const RequestContextPtr& ctx);

    co::Task<void> handleLogin(RequestContextPtr ctx);
    co::Task<void> handleRegister(RequestContextPtr ctx);
    co::Task<void> handleSingleSessionList(RequestContextPtr ctx);
    co::Task<void> handleHistory(RequestContextPtr ctx);
    co::Task<void> handleMarkRead(RequestContextPtr ctx);
    co::Task<void> handleUnread(RequestContextPtr ctx);
    co::Task<void> handleSync(RequestContextPtr ctx);
    co::Task<void> handleDeleteMessage(RequestContextPtr ctx);
    co::Task<void> handleUserInfo(RequestContextPtr ctx);
    // 群聊接口
    co::Task<void> handleGroupCreate(RequestContextPtr ctx);
    co::Task<void> handleGroupInvite(RequestContextPtr ctx);
    co::Task<void> handleGroupJoin(RequestContextPtr ctx);
    co::Task<void> handleGroupRemoveMember(RequestContextPtr ctx);
    co::Task<void> handleGroupLeave(RequestContextPtr ctx);
    co::Task<void> handleGroupDisband(RequestContextPtr ctx);
    co::Task<void> handleGroupInfo(RequestContextPtr ctx);
    co::Task<void> handleGroupMembers(RequestContextPtr ctx);
    // 聊天室
    co::Task<void> handleChatroomCreate(RequestContextPtr ctx);
    co::Task<void> handleChatroomJoin(RequestContextPtr ctx);
    co::Task<void> handleChatroomUnsubscribe(RequestContextPtr ctx);
    co::Task<void> handleChatroomList(RequestContextPtr ctx);
    co::Task<void> handleChatroomOnlineCount(RequestContextPtr ctx);
    // HTTP 发消息：与 WS SendUpstreamMessage 共用 UpstreamSendFlow。
    co::Task<void> handleMessageSend(RequestContextPtr ctx);
    // 管理端：管理员建聊天室 / 房间列表 / 广播。
    co::Task<void> handleWsTicket(RequestContextPtr ctx);
    co::Task<void> handleAdminChatroomCreate(RequestContextPtr ctx);
    co::Task<void> handleAdminChatroomList(RequestContextPtr ctx);
    co::Task<void> handleAdminBroadcast(RequestContextPtr ctx);

    // 从 Authorization: Bearer <token> 取 token 查 Redis。失败已回 401，返回 0。
    co::Task<int64_t> Authenticate(RequestContextPtr ctx);
    // 管理员鉴权：必须为 admin_user_id；失败已回 401/403，返回 0。
    co::Task<int64_t> RequireAdmin(RequestContextPtr ctx);
    // 单聊 session_id 必须包含本人（防越权读别人的会话）。失败已回错，返回 false。
    bool CheckSessionAccess(const RequestContextPtr& ctx, int64_t user_id,
                            const std::string& session_id);
    // 单聊/群聊统一访问校验：群聊需要查 group_member 并返回 join_seq。
    co::Task<bool> CheckSessionAccessEx(RequestContextPtr ctx, int64_t user_id,
                                        const std::string& session_id,
                                        int64_t* join_seq);
    // 登录 / 注册成功后发 token 并回包。
    co::Task<void> IssueToken(RequestContextPtr ctx, int64_t user_id,
                              std::string name, const std::string& account);

    // 群系统消息广播（成员加入/退出）：占群会话序号、写热窗口、Kafka 扇出 targets，
    // 并登记 special 序号不计未读。
    co::Task<void> BroadcastGroupSystemMessage(
        SeriesWork* series, int64_t gid, int64_t actor_user_id,
        const std::string& actor_name, const std::string& event,
        const std::vector<int64_t>& targets);

    // 限流中间件：规则匹配 / 令牌桶判定 / 用户维度异步认证后分发。
    bool CheckRateRules(const RequestContextPtr& ctx,
                        const std::vector<size_t>& indices, int64_t user_id);
    std::string RateRuleKey(const RequestContextPtr& ctx, size_t idx,
                            int64_t user_id) const;
    co::Task<void> DispatchWithUserRateLimit(RequestContextPtr ctx,
                                             Handler handler,
                                             std::vector<size_t> indices);

    Deps deps_;
    ConversationStore conversations_;  // history 并行合并 read
    int sync_max_messages_{100};  // /api/sync 每会话最多返回条数
    int group_max_members_{500};
    int64_t seq_lease_batch_{100};  // 会话序号 MySQL 号段预租大小
    int idemp_pending_ttl_sec_{30};
    int idemp_done_ttl_sec_{86400};
    int group_cache_ttl_ms_{1000};
    SendRateGate send_rate_;
    std::string password_algorithm_{"pbkdf2_sha256"};  // 当前统一算法
    int password_iterations_{100000};   // PBKDF2 当前迭代次数
    std::string dummy_password_hash_;   // 账号不存在时做等价校验耗时
    bool rate_limit_enabled_{true};
    bool rate_limit_redis_global_{false};
    std::vector<HttpRateRule> rate_rules_;
    ShardedRateLimiter http_rate_limiter_;
    std::string trusted_proxies_;
    int login_fail_max_{5};
    int login_lock_seconds_{300};
    std::set<int64_t> admin_ids_;
    std::set<std::string> admin_accounts_;
    std::string admin_account_{"admin"};
    std::string admin_password_hash_{"0192023a7bbd73250516f069df18b500"};
    int64_t admin_user_id_{900000001};
    bool room_fanout_broadcast_{true};
    std::string ws_ticket_secret_;
    int ws_ticket_ttl_sec_{30};
    ::zvcast::net::HttpServerLite server_;  // workflow HTTP 监听
};

}  // namespace zvcast
