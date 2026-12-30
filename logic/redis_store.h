#pragma once

#include "co_task.h"
#include "redis_reply.h"
#include "series_push.h"
#include "strong_id.h"

#include <array>
#include <cstddef>
#include <atomic>
#include <coroutine>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

namespace protocol {
class RedisValue;
}

namespace zvcast {

// Lua 脚本 SHA 的线程安全不可变快照。
// Get() 在锁内只拷贝 shared_ptr<const std::string>（原子引用计数，零堆分配）；
// Set() 构造全新的 const std::string 快照整体替换；
// ClearIf(used) 按指针相等比较，只清理自己刚触发 NOSCRIPT 用过的旧快照，
// 不会误清其它线程刚加载成功的新快照。旧快照由持有它的协程帧保活。
class ScriptSha {
   public:
    using Snapshot = std::shared_ptr<const std::string>;

    ScriptSha() = default;
    ScriptSha(const ScriptSha&) = delete;
    ScriptSha& operator=(const ScriptSha&) = delete;

    Snapshot Get() const;
    void Set(std::string sha);
    void ClearIf(const Snapshot& used);

   private:
    mutable std::mutex mu_;
    Snapshot snap_;
};

// 变参折叠：全程移动构造 std::string，避开 std::initializer_list 强制拷贝。
template <typename... S>
std::vector<std::string> Strings(S&&... args) {
    std::vector<std::string> out;
    out.reserve(sizeof...(S));
    if constexpr (sizeof...(S) > 0) {
        (out.emplace_back(std::forward<S>(args)), ...);
    }
    return out;
}

// Redis 命令参数：命令名 cmd 与参数表 params 分离存放。
// EVAL/EVALSHA 时 params = {sha, numkeys, key..., argv...}；
// NOSCRIPT 重载只需原地替换 params[0]。
struct RedisArgv {
    std::string cmd;
    std::vector<std::string> params;

    RedisArgv() = default;
    RedisArgv(std::string command, std::vector<std::string> args)
        : cmd(std::move(command)), params(std::move(args)) {}

    template <typename... S>
    static RedisArgv Make(std::string command, S&&... args) {
        RedisArgv a;
        a.cmd = std::move(command);
        a.params = Strings(std::forward<S>(args)...);
        return a;
    }
};

// 单机 Redis，走 workflow WFRedisTask。全部接口是协程：任务挂在调用方 series 上，
// 调用方当场 co_await。请求路径禁止 WaitGroup.wait；只有 Init 在主线程同步 PING。
//
// key（统一带 {...} Hash Tag，同一 Lua 内所有 key 共享同一个 tag）：
//   token:{<token>}             STRING  登录态 → uid，带 TTL
//   route:{<uid>}:conns         HASH    conn_id → comet_id（无租约，见 G5）
//   route:{<uid>}:comets        STRING  去重后的 comet_id 列表（逗号分隔）
//   session:{<sid>}:seq         STRING  已发出最大序号
//   session:{<sid>}:ceil        STRING  MySQL 已持久预留号段上界
//   session:{<sid>}:recent      ZSET    score=msg_seq，member=序列化 ChatMessage
//   session:{<sid>}:recent_acked STRING Job 已落盘最大 msg_seq
//   hotmsg:{<sid>}              STRING  多行 "seq\tMessage JSON"
//   hot:user:{<uid>}            ZSET    score=最近活跃毫秒，member=session_id
//   read:{<uid>}                HASH    已读游标/隐藏集合/群缓存
//   read_seq:{<sid>}:uid:<uid>  STRING  单会话已读游标缓存（Lua 单调）
//   admin:{<uid>}               STRING  管理员标记
//   special:{<sid>}             ZSET    撤回原/控制序号
//   recall:user:{<uid>}         SET     有撤回的会话集合
//   idemp:{<uid>}:<cid>         HASH    消息幂等状态机
class RedisStore {
   public:
    using ScriptSha = ::zvcast::ScriptSha;
    static constexpr size_t kLuaScriptCount = 24;

    // ---- 消息幂等状态机 ----
    // Claim 六态结果用 std::variant：第 0 个备选固定为 Error（默认构造安全）。
    // 仅 Prepared 拥有 {owner, packed}、仅 Done 拥有 {packed}；其余状态为空结构。
    // 调用方必须 std::visit(Overloaded{...}, claim) 穷尽处理，漏写任一分支直接编译失败。
    struct IdempError {};       // Redis 出错
    struct IdempAcquired {};    // 抢占成功，可继续 INCR
    struct IdempConflict {};    // 同 client_msg_id 指纹不同（409）
    struct IdempInFlight {};    // 同指纹仍在 CLAIMED（409）
    struct IdempPrepared {      // 已封存，复用 owner + packed 重投 Kafka
        std::string owner;
        std::string packed;
    };
    struct IdempDone {          // 已完成，复用 packed 回放 ACK
        std::string packed;
    };
    using IdempClaimResult =
        std::variant<IdempError, IdempAcquired, IdempConflict, IdempInFlight,
                     IdempPrepared, IdempDone>;

    struct HotQuery {
        std::string session_id;
        int64_t cursor{0};
    };
    struct HotMessageJson {
        int64_t seq{0};
        std::string json;  // HTTP Message JSON（含内嵌 content）
    };
    struct HotBatchEntry {
        int64_t max_seq{0};
        std::vector<HotMessageJson> messages;  // 按 seq 降序，最多 limit 条
    };
    struct HotRange {
        int64_t max_seq{0};
        std::vector<HotMessageJson> messages;  // 降序
    };
    using HiddenMap =
        std::unordered_map<std::string, std::unordered_set<int64_t>>;
    struct SyncCache {
        std::unordered_map<std::string, int64_t> reads;
        HiddenMap hidden;
        bool reads_loaded{false};
        bool hidden_loaded{false};
        // 群成员关系存在性缓存（gid 列表；非空时 sync 仍查 MySQL 拿最新 join_seq/水位）
        bool groups_loaded{false};
        std::vector<int64_t> group_gids;
    };

    struct Options {
        std::string host{"127.0.0.1"};
        int port{6379};
        std::string password;
        int db{0};
        int timeout_ms{2000};  // 单次命令收发超时
        int hot_max_messages{500};  // 热窗口单会话容量（0 = 默认 500）
        // 非空启用原生 Redis Cluster 路由（逗号分隔 host:port）；强制 db=0。
        std::string cluster_nodes;
    };

    RedisStore() = default;
    RedisStore(const RedisStore&) = delete;
    RedisStore& operator=(const RedisStore&) = delete;

    bool Init(const Options& opt);

    // 参数一律按值：协程帧自带一份，调用方的字符串之后怎么变都不影响。
    co::Task<bool> SetToken(SeriesWork* cur, std::string token, int64_t user_id,
                            int ttl_seconds);
    // 无效 / 过期 / 出错都返回 0。
    co::Task<int64_t> GetUserIdByToken(SeriesWork* cur, std::string token);

    // ---- Fencing / presence ----
    // INCR fence:{comet_id} 获取严格单调递增世代令牌；失败返回 0。
    co::Task<int64_t> AcquireCometFence(SeriesWork* cur, std::string comet_id);
    // 当前 fence:{comet_id}；0=不存在，nullopt=Redis 出错。
    co::Task<std::optional<int64_t>> GetCometFence(SeriesWork* cur,
                                                   std::string comet_id);

    co::Task<bool> AddRoute(SeriesWork* cur, int64_t user_id,
                            std::string conn_id, std::string comet_id,
                            std::string fencing_token, int64_t expire_at_ms);
    // 兼容旧签名（无 fencing：仅内部旧调用）。
    co::Task<bool> AddRoute(SeriesWork* cur, int64_t user_id,
                            std::string conn_id, std::string comet_id);
    co::Task<bool> RemoveRoute(SeriesWork* cur, int64_t user_id,
                               std::string conn_id);
    // 该用户所有连接所在的 Comet（已去重）。nullopt = Redis 出错。
    co::Task<std::optional<std::vector<std::string>>> GetUserRoutes(
        SeriesWork* cur, int64_t user_id);
    // 批量取多个用户的路由（单次 MGET 派生 routecomet:<uid>，500 人群扇出用）。
    co::Task<std::optional<std::unordered_map<int64_t, std::vector<std::string>>>>
    GetUserRoutesBatch(SeriesWork* cur, std::vector<int64_t> user_ids);

    // 在已预留号段 (seq, ceil] 内 INCR；没有可用号段或 Redis 状态缺失时
    // 返回 NeedLease，由调用方先到 MySQL 预租再用 ApplySessionLeaseAndNext。
    struct SeqStepResult {
        enum class Status { kError, kIssued, kNeedLease };
        Status status{Status::kError};
        int64_t seq{0};  // kIssued: 新发序号；kNeedLease: 当前 seq（缺失为 0）
    };
    co::Task<SeqStepResult> TryNextSessionSeq(SeriesWork* cur,
                                              std::string session_id);
    // 应用 MySQL 预租的号段 (previous_high, new_high] 并尝试发一个号。
    // Redis 缺少 seq（丢数据）时把 seq 初始化为 previous_high，绝不会回退/复用；
    // 缺少 ceil（旧版本升级）时只推进 ceil，不回退已有 seq。
    struct SeqApplyResult {
        enum class Status { kError, kIssued, kRetry };
        Status status{Status::kError};
        int64_t seq{0};
    };
    co::Task<SeqApplyResult> ApplySessionLeaseAndNext(
        SeriesWork* cur, std::string session_id, int64_t previous_high,
        int64_t new_high);
    // 清空 session:{sid}:seq/ceil（同 tag），用于检测到 Redis 陈旧快照后
    // 强制从 MySQL reserved_high 重新初始化，绝不从旧号继续。
    co::Task<bool> ResetSessionSeqState(SeriesWork* cur,
                                        std::string session_id);

    // 兼容旧调用：不做号段门禁的直接 INCR。新代码应走 AllocateSessionSeq。
    co::Task<int64_t> IncrSessionSeq(SeriesWork* cur, std::string session_id);
    // GET session:<sid>:seq（不存在返回 0）。
    co::Task<int64_t> GetSessionSeq(SeriesWork* cur, std::string session_id);
    // 当前已发出最大序号：nullopt=Redis 出错；0=key 不存在（无计数器）。
    co::Task<std::optional<int64_t>> PeekSessionIssuedSeq(
        SeriesWork* cur, std::string session_id);

    // 单会话已读游标缓存 read_seq:{sid}:uid:{uid}；nullopt=未命中或出错。
    co::Task<std::optional<int64_t>> GetReadSeqCache(
        SeriesWork* cur, std::string session_id, int64_t user_id);
    // Lua 保证只升不降；返回最终生效值，nullopt=Redis 出错。
    co::Task<std::optional<int64_t>> SetReadSeqMonotonic(
        SeriesWork* cur, std::string session_id, int64_t user_id,
        int64_t read_seq);

    // 写入/删除近期消息窗口 ZSET（同 msg_seq 覆盖旧成员）。
    co::Task<bool> AddRecentMessage(SeriesWork* cur, std::string session_id,
                                    int64_t msg_seq, std::string packed);
    co::Task<bool> RemoveRecentMessage(SeriesWork* cur, std::string session_id,
                                       int64_t msg_seq);
    // 按 msg_seq 降序取 anchor_seq 之前（anchor<=0 不限上界）的最新 limit 条
    // 原始 packed ChatMessage。nullopt = Redis 出错。
    co::Task<std::optional<std::vector<std::string>>> ListRecentMessages(
        SeriesWork* cur, std::string session_id, int64_t anchor_seq, int limit);
    // MySQL 事务提交成功后由 Job 调用：GREATEST 抬高 recent_acked，再按
    // upper = recent_acked - keep 删除 score <= upper 的已落盘旧消息。
    co::Task<bool> AckPersistedRecent(SeriesWork* cur, std::string session_id,
                                      int64_t persisted_seq, int keep);

    // 发送成功（Kafka acks=all）后写热窗口：消息 + 双方用户的热会话索引。
    // 失败只影响热读，MySQL 落盘兜底；调用方记录日志后照常 ACK。
    co::Task<bool> AddHotMessage(SeriesWork* cur, std::string session_id,
                                 int64_t msg_seq, std::string message_json,
                                 int64_t sender_id, int64_t peer_id,
                                 int64_t now_ms);

    // 某用户最近有热消息的会话 id（ZSET 倒序）。nullopt = Redis 出错。
    co::Task<std::optional<std::vector<std::string>>> GetHotSessions(
        SeriesWork* cur, int64_t user_id);

    // 一次 EVAL 批量读多个会话热窗口：每个 key 返回 latest_seq 与 seq>cursor
    // 的最新 limit 条（降序）。queries 为空直接返回空 map。
    co::Task<std::optional<std::map<std::string, HotBatchEntry>>> GetHotBatch(
        SeriesWork* cur, std::vector<HotQuery> queries, int limit);

    // 历史翻页用：按 msg_seq 降序取 anchor_seq 之前（anchor<=0 表示不限上界）
    // 的最新 limit 条热消息。nullopt = Redis 出错。
    co::Task<std::optional<HotRange>> GetHotRangeDesc(SeriesWork* cur,
                                                      std::string session_id,
                                                      int64_t anchor_seq,
                                                      int limit);

    // 某会话热窗口里的最大 msg_seq（无则 0）。
    co::Task<int64_t> GetHotLatest(SeriesWork* cur, std::string session_id);

    // /api/sync 一次性读 HASH read:<uid>：其中同时存已读游标（_loaded 标记）
    // 与仅自己删除集合（h:session:seq，_hidden_loaded 标记），只花一次 Redis 往返。
    co::Task<std::optional<SyncCache>> GetSyncCache(SeriesWork* cur,
                                                    int64_t user_id);
    // 已读游标读缓存（兼容旧调用）。首次未加载返回 nullopt。
    co::Task<std::optional<std::unordered_map<std::string, int64_t>>>
    GetReadCache(SeriesWork* cur, int64_t user_id);
    co::Task<bool> SaveReadCache(
        SeriesWork* cur, int64_t user_id,
        const std::unordered_map<std::string, int64_t>& read_seqs);
    co::Task<bool> SetReadCache(SeriesWork* cur, int64_t user_id,
                                std::string session_id, int64_t read_seq);

    // 热窗口按 (session_id, msg_seq) 查单条 HTTP Message JSON（撤回校验/替换用）。
    co::Task<std::optional<std::string>> GetHotMessageJson(
        SeriesWork* cur, std::string session_id, int64_t msg_seq);
    // 撤回：替换热窗口里原消息为 recalled JSON；热窗口没有该 seq 时按序插入。
    co::Task<bool> MarkHotMessageRecalled(SeriesWork* cur,
                                          std::string session_id,
                                          int64_t msg_seq,
                                          std::string recalled_json);

    // 仅自己删除集合缓存（HASH hidden:<uid>，含 _loaded 标记）。
    co::Task<std::optional<HiddenMap>> GetHiddenCache(SeriesWork* cur,
                                                       int64_t user_id);
    co::Task<bool> SaveHiddenCache(SeriesWork* cur, int64_t user_id,
                                   const HiddenMap& hidden);
    co::Task<bool> AddHiddenCache(SeriesWork* cur, int64_t user_id,
                                  std::string session_id, int64_t msg_seq);
    // 用户所在群列表缓存（存在 read:<uid> HASH 的 _groups 字段）：空列表可直接
    // 跳过 sync 的群查询；写路径（建群/邀请/移除/退群/解散）批量 DEL 失效。
    co::Task<bool> SaveUserGroups(SeriesWork* cur, int64_t user_id,
                                  const std::vector<int64_t>& gids);
    co::Task<bool> InvalidateUserGroupCache(SeriesWork* cur,
                                            std::vector<int64_t> user_ids);

    // 登录防爆破：账号/IP 连续失败计数与锁定（MGET 锁 + Lua 原子累加）。
    // 返回距解锁的毫秒数（0=未锁）；Redis 出错返回 nullopt（调用方按 fail-open）。
    co::Task<std::optional<int64_t>> GetLoginLockRemaining(
        SeriesWork* cur, const std::string& account, const std::string& ip,
        int64_t now_ms);
    co::Task<bool> RecordLoginFailure(SeriesWork* cur,
                                      const std::string& account,
                                      const std::string& ip, int fail_max,
                                      int lock_seconds, int64_t now_ms);
    co::Task<bool> ResetLoginFailures(SeriesWork* cur,
                                      const std::string& account,
                                      const std::string& ip);

    // 可选多实例全局令牌桶（Redis Lua）。成功返回 allowed/retry；Redis 出错返回 nullopt。
    struct RateLimitDecision {
        bool allowed{true};
        int64_t retry_after_ms{0};
    };
    co::Task<std::optional<RateLimitDecision>> ConsumeRateLimit(
        SeriesWork* cur, std::string key, double burst, double rate_per_sec,
        int64_t idle_ttl_ms);

    // 管理员标记（登录/注册时按 admin_accounts 写入；Logic 召回时检查）。
    co::Task<bool> SetAdminFlag(SeriesWork* cur, int64_t user_id);
    co::Task<bool> GetAdminFlag(SeriesWork* cur, int64_t user_id);

    // SET key 1 NX EX ttl_seconds 的原子节流（typing 每会话每用户 3 秒一次）。
    // true = 本次拿到配额；false = 被节流或 Redis 出错。
    co::Task<bool> TryAcquireThrottle(SeriesWork* cur, std::string key,
                                      int ttl_seconds);

    // 幂等四接口：直接协程，按值接收强类型 UserId，无 co::Await 桥接。
    // Claim：key 不存在时写入 CLAIMED(fingerprint, owner) 并设置 pending TTL；
    // 已存在时按指纹与状态返回冲突 / 在飞 / PREPARED(owner, packed) / DONE(packed)。
    co::Task<IdempClaimResult> ClaimClientMessage(
        SeriesWork* cur, UserId user_id, std::string client_msg_id,
        std::string fingerprint, std::string owner, int pending_ttl_sec);
    // Prepare：原子校验 owner，把 CLAIMED 推进到 PREPARED 并封存 packed。
    co::Task<bool> PrepareClientMessage(SeriesWork* cur, UserId user_id,
                                        std::string client_msg_id,
                                        std::string owner, std::string packed,
                                        int pending_ttl_sec);
    // Complete：Kafka acks=all 后把 PREPARED 推进到 DONE（保存 packed）。
    co::Task<bool> CompleteClientMessage(SeriesWork* cur, UserId user_id,
                                         std::string client_msg_id,
                                         std::string owner, std::string packed,
                                         int done_ttl_sec);
    // Abort：仅在仍为 CLAIMED 且 owner 相等时删除 key；绝不 DECR 序号。
    co::Task<bool> AbortClientMessage(SeriesWork* cur, UserId user_id,
                                      std::string client_msg_id,
                                      std::string owner);
    // 兼容旧签名（裸 int64_t），内部转 UserId 后走上面四接口。
    co::Task<IdempClaimResult> ClaimIdempotency(SeriesWork* cur, int64_t user_id,
                                                std::string client_msg_id,
                                                std::string fingerprint,
                                                std::string owner,
                                                int pending_ttl_sec);
    co::Task<bool> PrepareIdempotency(SeriesWork* cur, int64_t user_id,
                                      std::string client_msg_id,
                                      std::string owner, std::string packed,
                                      int pending_ttl_sec);
    co::Task<bool> CompleteIdempotency(SeriesWork* cur, int64_t user_id,
                                       std::string client_msg_id,
                                       std::string owner, std::string packed,
                                       int done_ttl_sec);
    co::Task<bool> AbortIdempotency(SeriesWork* cur, int64_t user_id,
                                    std::string client_msg_id,
                                    std::string owner);

    // 心跳续租条目。
    struct PresenceRenewConn {
        int64_t user_id{0};
        std::string conn_id;
    };
    struct PresenceRenewRoom {
        int64_t room_id{0};
        int64_t online_count{0};
    };
    struct PresenceRenewResult {
        int64_t renewed_conns{0};
        int64_t renewed_rooms{0};
    };
    // 按单批 ≤256 刷新 route:{uid}:expiry（Cluster 下按 slot 分组）与
    // room:{rid}:expiry 至 expire_at_ms。nullopt=Redis 出错。
    co::Task<std::optional<PresenceRenewResult>> RenewPresence(
        SeriesWork* cur, std::string comet_id, std::string fencing_token,
        std::vector<PresenceRenewConn> conns,
        std::vector<PresenceRenewRoom> rooms, int64_t now_ms,
        int64_t expire_at_ms);

    // 聊天室在线索引：room:{<rid>}:online SET（comet|fence|uid）+
    // room:{<rid>}:nodes SET + room:{<rid>}:expiry HASH（comet|fence→expire_ms）。
    co::Task<bool> RoomJoinAtomic(SeriesWork* cur, int64_t room_id,
                                  int64_t user_id, std::string comet_id,
                                  std::string fencing_token,
                                  int64_t expire_at_ms);
    co::Task<bool> RoomLeaveAtomic(SeriesWork* cur, int64_t room_id,
                                   int64_t user_id, std::string comet_id,
                                   std::string fencing_token);
    // 实时在线人数（读取时惰性剔除过期/fence 不匹配项并修正人数）；
    // nullopt = Redis 出错（HTTP 层必须 500，不得回退订阅人数）。
    co::Task<std::optional<int64_t>> GetRoomOnlineCount(SeriesWork* cur,
                                                        int64_t room_id);
    // 当前承载该房间在线用户的 Comet 列表（读取时同样惰性清理）；
    // nullopt = Redis 出错。
    co::Task<std::optional<std::vector<std::string>>> GetRoomNodes(
        SeriesWork* cur, int64_t room_id);
    // 兼容完整版命名。
    co::Task<std::optional<std::vector<std::string>>> GetRoomComets(
        SeriesWork* cur, int64_t room_id) {
        return GetRoomNodes(cur, room_id);
    }
    // HGET route:{uid}:conns conn_id → comet_id；nullopt = Redis 出错，
    // 空串 = 连接路由不存在/已失效（fencing 失败）。
    co::Task<std::optional<std::string>> GetConnComet(
        SeriesWork* cur, int64_t user_id, std::string conn_id);

    // 撤回计数辅助：special:<sid> ZSET 记录被撤回原消息序号与撤回控制消息序号
    // （它们不计入未读）；recall:user:<uid> SET 标记该用户有撤回的会话。
    co::Task<bool> RecordRecallSeqs(SeriesWork* cur, std::string session_id,
                                    std::vector<int64_t> user_ids,
                                    int64_t target_seq, int64_t control_seq);
    co::Task<std::optional<std::vector<std::string>>> GetRecallSessions(
        SeriesWork* cur, int64_t user_id);
    // 返回 special:<sid> 中 seq > after_seq 的个数；无 key / 出错返回 0。
    co::Task<int64_t> CountSpecialSeqsAfter(SeriesWork* cur,
                                            std::string session_id,
                                            int64_t after_seq);

   private:
    struct CmdResult {
        bool ok{false};  // false：传输失败 / 超时 / Redis 返回错误
        RedisReply reply;
    };

    enum class LuaScript : size_t {
        RouteAdd = 0,
        RouteRemove,
        RouteReadClean,
        RouteRenew,
        SeqTryNext,
        SeqApplyLease,
        SeqReset,
        RecentAdd,
        RecentAckTrim,
        ReadSeqSet,
        IdempClaim,
        IdempPrepare,
        IdempComplete,
        IdempAbort,
        HotAdd,
        HotUserTouch,
        HotRecall,
        RateLimit,
        LoginFailure,
        RecordRecall,
        RoomJoin,
        RoomLeave,
        RoomRenew,
        RoomReadClean,
    };

    // 一次 WFRedisTask 的原生 awaiter：协程帧局部变量；回调只捕获 [this]
    // （8 字节可平凡拷贝，std::function 小对象内联零分配）。arrived 原子会合
    // 同步失败与异步回调。
    struct TaskAwaiter {
        const std::string& url;
        const RedisArgv& argv;
        int timeout_ms{2000};
        SeriesWork* series{nullptr};
        bool asking{false};

        bool pushed{false};
        int state{-1};
        int error{0};
        protocol::RedisValue value;
        std::coroutine_handle<> handle;
        std::atomic<bool> arrived{false};

        TaskAwaiter(const std::string& u, const RedisArgv& a, int t,
                    SeriesWork* s, bool ask = false)
            : url(u), argv(a), timeout_ms(t), series(s), asking(ask) {}
        TaskAwaiter(const TaskAwaiter&) = delete;
        TaskAwaiter& operator=(const TaskAwaiter&) = delete;

        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h);
        void await_resume() const noexcept {}
    };

    // RAII 管理 AcquireRedisConn 配额：Exec / EvalSha 任一路径 co_return 都归还。
    struct RedisConnSlot {
        RedisStore* store{nullptr};
        bool acquired{false};
        explicit RedisConnSlot(RedisStore* s);
        ~RedisConnSlot();
        RedisConnSlot(const RedisConnSlot&) = delete;
        RedisConnSlot& operator=(const RedisConnSlot&) = delete;
        bool ok() const noexcept { return acquired; }
    };

    bool AcquireRedisConn();
    void ReleaseRedisConn();

    // argv 由调用方持有（协程帧局部变量），必须当场 co_await。
    co::Task<CmdResult> Exec(SeriesWork* cur, const RedisArgv* argv,
                             bool allow_error);
    // 固定 URL 执行（集群 SCRIPT LOAD 到指定 master 用，不做重定向）。
    co::Task<CmdResult> ExecAt(SeriesWork* cur, const std::string& url,
                               const RedisArgv* argv, bool allow_error);
    // EVALSHA 核心：命中脚本 SHA 快照；NOSCRIPT 时 ClearIf + 重新 SCRIPT LOAD，
    // 仅原地替换 eval.params[0] 后重试。
    co::Task<CmdResult> EvalSha(SeriesWork* cur, LuaScript id,
                                RedisArgv eval);
    co::Task<std::string> ReloadScript(SeriesWork* cur, const char* source);
    static const char* ScriptSource(LuaScript id);

    // 读取房间在线状态并惰性清理；返回 {count, comets...}。nullopt=Redis 出错。
    struct RoomPresenceRead {
        int64_t count{0};
        std::vector<std::string> comets;
    };
    co::Task<std::optional<RoomPresenceRead>> ReadRoomPresenceClean(
        SeriesWork* cur, int64_t room_id, int64_t now_ms);

    // 其余接口的薄包装：变参折叠移动构造 RedisArgv，复用 Exec / EvalSha 核心。
    template <typename... S>
    co::Task<CmdResult> PushCommand(SeriesWork* cur, std::string cmd,
                                    S&&... args) {
        RedisArgv argv = RedisArgv::Make(std::move(cmd),
                                         std::forward<S>(args)...);
        co_return co_await Exec(cur, &argv, false);
    }
    co::Task<CmdResult> PushCommand(SeriesWork* cur, RedisArgv argv) {
        co_return co_await Exec(cur, &argv, false);
    }
    template <typename... S>
    co::Task<CmdResult> PushEvalSha(SeriesWork* cur, LuaScript id,
                                    S&&... args) {
        // params[0] 先放占位符，EvalSha 内用当前 SHA 快照原地填入/替换。
        RedisArgv eval = RedisArgv::Make("EVALSHA", std::string(),
                                         std::forward<S>(args)...);
        co_return co_await EvalSha(cur, id, std::move(eval));
    }

    // Cluster 路由辅助。
    std::string NodeUrlForKey(const std::string& key) const;
    bool ApplyClusterSlots(const protocol::RedisValue& value,
                           const std::string& seed_host);

    std::string url_;
    int timeout_ms_{2000};
    int hot_max_messages_{500};  // 热窗口单会话容量
    bool cluster_mode_{false};
    std::string redis_password_;
    std::vector<std::string> seed_urls_;
    std::vector<std::pair<std::string, int>> seed_nodes_;
    mutable std::shared_mutex slot_mu_;
    std::vector<std::string> slot_urls_;
    std::vector<std::string> master_urls_;

    std::array<ScriptSha, kLuaScriptCount> script_shas_;
    std::atomic<int64_t> active_redis_conns_{0};
};

}  // namespace zvcast
