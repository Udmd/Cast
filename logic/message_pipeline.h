#pragma once

// 上行消息发送管线：WS `SendUpstreamMessage` 与 HTTP `POST /api/message/send`
// 共用同一条 UpstreamSendFlow。
//
// 协程与 series 约定（见 common/co_task.h / common/series_push.h）：
//   - request_series：父请求 series，承载 Kafka produce、最终并行收尾与回包；
//   - seq_series    ：发号分支 series，默认等于 request_series；并行拉路由时
//                     切到分支 1 的 branch series，Prepare 结束/汇合后切回。
//   - 路由预取（分支 0）与 `Claim → INCR → Prepare`（分支 1）并行执行；
//     汇合后只有 next == kProduce 才继续 ProduceAndAck。
//
// 生命周期：Start() 先判空 request_series（避免空 series 导致任务被 dismiss、
// 协程永久挂起），再把 shared_from_this() 按值传入根协程 Run 的协程帧。
// 异步回调里只拿裸指针/值，不再层层捕获 self；协程结束销毁帧时 flow 自然析构。

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "co_task.h"
#include "model.h"
#include "rate_limit.h"
#include "result.h"
#include "series_push.h"
#include "zvcast.pb.h"

namespace zvcast {

struct Config;
class KafkaProducer;
class RedisStore;
class SessionDao;
class ConversationStore;

// Kafka 记录：{key, value}。key = session_id，value = PushToCometRequest 序列化。
using KafkaRecord = std::pair<std::string, std::string>;

// 发送限速器（每用户 + 每会话/房间令牌桶）。WS 与 HTTP 各自持有一个实例，
// 也可以共享同一个实例；Recall 也复用同一套 Allow 口径。
class SendRateGate {
   public:
    SendRateGate() = default;
    explicit SendRateGate(const Config& cfg);

    bool Allow(int64_t uid, const std::string& session_id);

   private:
    RateSpec user_spec_;
    RateSpec room_spec_;
    ShardedRateLimiter limiter_{64};
};

// uid → 该用户当前所有连接所在 Comet（去重）。
using RouteMap = std::unordered_map<int64_t, std::vector<std::string>>;

struct RouteResult {
    bool ok{false};
    RouteMap routes;
};

// RPC 入口边界的强类型解析结果：裸 int64_t 只在边界做一次正整数校验并转成
// UserId / RoomId，之后链路里只传强类型，杜绝 to_user / room_id 传反。
struct UpstreamTarget {
    UserId from;
    UserId to;          // 单聊对端；群聊为 UserId{}
    RoomId room;        // 聊天室；当前消息发送为 RoomId{}
    Scene scene{SCENE_SINGLE};
    int64_t group_id{0};  // 群 id（尚无 GroupId 强类型，保留 int64_t）
    std::string session_id;
    std::string client_msg_id;
    std::string content_json;  // 浏览器上行整帧 JSON
    std::string comet_id;      // 来源 Comet
    std::string conn_id;       // 来源连接
};

// 一次性完成正整数校验与强类型转换。失败返回带 HTTP 风格错误码的 Error。
Result<UpstreamTarget> ParseUpstreamTarget(const UpstreamMessageRequest& req);

// 追加 1 条 persist_only 记录：只让 Persist 组落盘，Push 组跳过。
bool AppendPersistOnlyRecord(std::vector<KafkaRecord>* out,
                             const PushToCometRequest& base,
                             const std::string& session_key);
// 追加 1 条 push_only 记录：只让 Push 组推送，Persist 组跳过。
// comet_id 非空 = 定向到该 Comet；空 = 由 Push 组按 targets 查路由/扩散。
bool AppendCometPushRecord(std::vector<KafkaRecord>* out,
                           const PushToCometRequest& base,
                           const std::string& session_key,
                           const std::string& comet_id);
// 追加 1 条房间扩散 push_only（comet_id 为空，Job Push 打到全部 Comet）。
bool AppendRoomFanoutRecord(std::vector<KafkaRecord>* out,
                            const PushToCometRequest& base, RoomId room);

class UpstreamSendFlow
    : public std::enable_shared_from_this<UpstreamSendFlow> {
   public:
    struct Target {
        UserId user;
        bool from_self{false};
    };

    // 调用方已完成场景校验/群成员加载，把最终投递目标与 peer 信息交给管线。
    struct Request {
        UserId from;
        Scene scene{SCENE_SINGLE};
        UserId to;          // 单聊对端；群聊为 UserId{}
        RoomId room;        // 聊天室；当前消息发送为 RoomId{}
        int64_t group_id{0};  // 群 id；单聊为 0
        UserId peer;        // 单聊对端（热窗口 peer 索引）；群聊为 UserId{}
        std::string session_id;
        std::string client_msg_id;
        std::string content_json;  // 浏览器上行整帧 JSON
        std::string comet_id;      // 来源 Comet
        std::string conn_id;       // 来源连接
        std::vector<Target> targets;
        // 聊天室定向扇出兼容模式（room_fanout_broadcast=false）：缓存的
        // room:{<rid>}:nodes 列表；扩散模式忽略此字段。
        std::vector<std::string> room_nodes;
    };

    struct Deps {
        RedisStore* redis{nullptr};
        KafkaProducer* producer{nullptr};
        SessionDao* sessions{nullptr};
        ConversationStore* recent{nullptr};  // 近期消息窗口
        SendRateGate* rate_gate{nullptr};
        int idemp_pending_ttl_sec{30};
        int idemp_done_ttl_sec{86400};
        int64_t seq_lease_batch{100};
    };

    using Self = std::shared_ptr<UpstreamSendFlow>;
    using DoneCallback = std::function<void(int code, const std::string& message,
                                            const ChatMessage& chat)>;
    using KafkaOkCallback = std::function<void(const ChatMessage& chat)>;
    using RouteFetch =
        std::function<void(SeriesWork*, std::function<void(RouteResult)>)>;

    static Self Create(Deps deps, SeriesWork* request_series, Request request);

    // 可选：自定义路由拉取（默认在分支 0 调 Redis GetUserRoutesBatch）。
    void set_route_fetch(RouteFetch fetch) { route_fetch_ = std::move(fetch); }
    // 可选：路由缓存命中，直接给出路由结果，无需并行去 Redis 查。
    void set_preloaded_routes(RouteMap routes) {
        routes_ = std::move(routes);
        routes_preloaded_ = true;
    }
    // 可选：房间扩散模式，无需查路由，只产 1 条扩散推送记录。
    void set_diffusion_mode(bool on) { diffusion_mode_ = on; }

    void set_on_kafka_ok(KafkaOkCallback cb) { on_kafka_ok_ = std::move(cb); }
    void set_on_done(DoneCallback cb) { on_done_ = std::move(cb); }

    // 入口：空 request_series 直接同步回调错误并返回 false（不 Spawn）；
    // 正常路径把 shared_from_this() 按值送入根协程 Run 的协程帧。
    bool Start();

   private:
    enum class Next { kStop = 0, kProduce = 1 };
    enum class ClaimOutcome { kNew = 0, kPrepared = 1, kDone = 2, kError = 3 };

    UpstreamSendFlow(Deps deps, SeriesWork* request_series, Request request);

    // ---- 5 个核心协程 ----
    co::Task<void> Run(Self self, RouteFetch fetch_routes, bool routes_ready);
    co::Task<void> PrepareMessage(Self self);
    co::Task<void> ProduceAndAck(Self self);
    co::Task<void> PrepareOnBranch(Self self, std::atomic<Next>* next);
    co::Task<void> CompleteIdempRetry(SeriesWork* series, UserId uid,
                                      std::string client_msg_id,
                                      std::string owner, std::string packed);

    // ---- 管线步骤辅助 ----
    co::Task<void> FetchRoutesOnBranch(SeriesWork* branch);
    co::Task<bool> ClaimClientMessage(Self self);
    co::Task<void> AbortClaim(Self self);
    co::Task<bool> PrepareClientMessage(Self self);
    co::Task<void> CacheRecentOn(SeriesWork* branch);

    static ChatMessage FillNewMessage(const Request& req,
                                      const std::string& session_id,
                                      int64_t msg_seq);
    PushToCometRequest BuildMessageRecord() const;
    bool BuildKafkaRecords(std::vector<KafkaRecord>* out, std::string* err) const;

    void SetResultError(int code, std::string message);
    void FinishWithState();

    Deps deps_;
    SeriesWork* request_series_{nullptr};
    SeriesWork* seq_series_{nullptr};
    Request req_;

    RouteFetch route_fetch_;
    bool routes_preloaded_{false};
    bool diffusion_mode_{false};
    RouteMap routes_;
    // 分支 0 写完 routes_ 后 release 写 ok；汇合后 acquire 读，保证内存可见性。
    std::atomic<bool> routes_ok_{false};
    bool route_failed_{false};

    Next next_{Next::kStop};
    ClaimOutcome claim_outcome_{ClaimOutcome::kNew};
    bool idemp_on_{false};
    bool claim_active_{false};
    std::string idemp_owner_;
    std::string idemp_packed_;
    std::string session_id_;
    int64_t msg_seq_{0};
    ChatMessage message_;

    int result_code_{500};
    std::string result_message_{"send failed"};
    bool finished_{false};
    DoneCallback on_done_;
    KafkaOkCallback on_kafka_ok_;
};

// 并行执行两个协程任务（各自跑在一条 branch series 上），全部完成后继续。
// 返回 co::Await<> 包装的 awaitable：starter 捕获两个分支任务，join 后恢复调用方。
template <typename First, typename Second>
auto ParallelThen(SeriesWork* request_series, First&& first, Second&& second) {
    return co::Await<>(
        [request_series, first = std::forward<First>(first),
         second = std::forward<Second>(second)](auto done) mutable {
            const bool ok = series_fanout(
                request_series, 2,
                [done]() mutable { done(); },
                [&](SeriesWork* branch, size_t i) {
                    if (i == 0) {
                        co::Spawn(first(branch));
                    } else {
                        co::Spawn(second(branch));
                    }
                });
            if (!ok) done();
        });
}

// 房间定向广播：给定基础 PushToCometRequest（message.session_id 应为房间会话），
// 生成「1 条 persist_only + N 条 push_only/扩散」Kafka 记录并 ProduceBatch。
//   target_comets 非空：每个 Comet 一条 push_only（comet_id 指向该 Comet）；
//   target_comets 为空：1 条扩散 push_only（comet_id 为空，由 Push 组查路由）。
co::Task<void> ProduceRoomBroadcast(SeriesWork* request_series,
                                    KafkaProducer* producer,
                                    const PushToCometRequest& base_record,
                                    RoomId room,
                                    std::vector<std::string> target_comets);

}  // namespace zvcast
