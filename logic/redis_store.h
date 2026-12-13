#pragma once

#include "co_task.h"
#include "redis_reply.h"
#include "series_push.h"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace zvcast {

// 单机 Redis，走 workflow WFRedisTask。全部接口是协程：任务挂在调用方 series 上，
// 调用方当场 co_await。请求路径禁止 WaitGroup.wait；只有 Init 在主线程同步 PING。
//
// 基础版只有三类 key：
//   token:<token>         STRING  登录态 → uid，带 TTL
//   route:<uid>           HASH    conn_id → comet_id（没有租约：Comet 崩溃会留脏路由，见 G5）
//   session:<sid>:seq     STRING  会话序号，INCR 发号（Redis 丢了会从 1 重发，见 G3）
class RedisStore {
   public:
    struct Options {
        std::string host{"127.0.0.1"};
        int port{6379};
        std::string password;
        int db{0};
        int timeout_ms{2000};  // 单次命令收发超时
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
};

}  // namespace zvcast
