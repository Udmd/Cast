#pragma once

#include "co_task.h"
#include "redis_reply.h"
#include "series_push.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace zvcast {

// 单机 Redis，走 workflow WFRedisTask。全部接口是协程：任务挂在调用方 series 上，
// 调用方当场 co_await。请求路径禁止 WaitGroup.wait；只有 Init 在主线程同步 PING。
//
// key：
//   token:<token>         STRING  登录态 → uid，带 TTL
//   route:<uid>           HASH    conn_id → comet_id（没有租约：Comet 崩溃会留脏路由，见 G5）
//   session:<sid>:seq     STRING  会话序号，INCR 发号（Redis 丢了会从 1 重发，见 G3）
//   hotmsg:<sid>          STRING  多行 "seq\tMessage JSON"（热窗口，按 seq 升序）
//   hot:user:<uid>        ZSET    score=最近活跃毫秒，member=session_id（发现热会话）
//   read:<uid>            HASH    session_id→read_seq 读缓存（含 _loaded 标记）
class RedisStore {
   public:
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

    struct Options {
        std::string host{"127.0.0.1"};
        int port{6379};
        std::string password;
        int db{0};
        int timeout_ms{2000};  // 单次命令收发超时
        int hot_max_messages{500};  // 热窗口单会话容量（0 = 默认 500）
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

    co::Task<bool> AddRoute(SeriesWork* cur, int64_t user_id, std::string conn_id,
                            std::string comet_id);
    co::Task<bool> RemoveRoute(SeriesWork* cur, int64_t user_id,
                               std::string conn_id);
    // 该用户所有连接所在的 Comet（已去重）。nullopt = Redis 出错。
    co::Task<std::optional<std::vector<std::string>>> GetUserRoutes(
        SeriesWork* cur, int64_t user_id);

    // INCR session:<sid>:seq。<=0 表示失败。
    co::Task<int64_t> IncrSessionSeq(SeriesWork* cur, std::string session_id);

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

    // 已读游标读缓存（HASH read:<uid>，含 _loaded 标记）。首次未加载返回
    // nullopt，由调用方从 MySQL 读一次后 SaveReadCache。
    co::Task<std::optional<std::unordered_map<std::string, int64_t>>>
    GetReadCache(SeriesWork* cur, int64_t user_id);
    co::Task<bool> SaveReadCache(
        SeriesWork* cur, int64_t user_id,
        const std::unordered_map<std::string, int64_t>& read_seqs);
    co::Task<bool> SetReadCache(SeriesWork* cur, int64_t user_id,
                                std::string session_id, int64_t read_seq);

   private:
    struct CmdResult {
        bool ok{false};  // false：传输失败 / 超时 / Redis 返回错误
        RedisReply reply;
    };
    struct Cmd {
        std::string name;                 // SETEX / GET / HSET ...
        std::vector<std::string> params;  // 不含命令名
    };
    // cmd 由调用方持有，调用方必须当场 co_await。先建好局部 Cmd 再传指针：
    // 把花括号列表直接当协程实参传，GCC 11 会 ICE。
    co::Task<CmdResult> Exec(SeriesWork* cur, const Cmd* cmd);

    std::string url_;
    int timeout_ms_{2000};
    int hot_max_messages_{500};  // 热窗口单会话容量
};

}  // namespace zvcast
