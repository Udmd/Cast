#pragma once

// 进程内令牌桶限流（HTTP 中间件 / Logic 发送限速 / Comet 握手）。
//
// RateSpec 文本格式：
//   "<rate>/<unit>[:<burst>]" 或纯数字（等价于 "<rate>/s"）
//   unit: s / m / h / ms；burst 缺省 = rate（至少 1）
//   空串 / "0" / "off" 表示关闭。
//
// 多条 HTTP 规则用逗号或分号分隔：
//   POST /api/login:ip:5/s:10; POST /api/sync:user:20/s:40
// scope: ip / user / interface(path/api/global 同义，全局共享桶)

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace zvcast {

struct RateSpec {
    bool enabled{false};
    double rate_per_sec{0.0};  // 每秒补充令牌数
    double burst{0.0};         // 桶容量
};

RateSpec ParseRateSpec(std::string_view text);

struct RateDecision {
    bool allowed{true};
    int64_t retry_after_ms{0};  // 被拒时距离下一个令牌的毫秒数
};

int RetryAfterSeconds(int64_t retry_after_ms);

/** 返回单调时钟毫秒（steady_clock），仅用于令牌桶时间差。 */
int64_t SteadyNowMs();

/**
 * 线程安全的分片令牌桶：64 个分片各自加锁，key 通过 FNV-1a 哈希分散，
 * 避免高并发下单一 mutex 热点。
 */
class ShardedRateLimiter {
   public:
    explicit ShardedRateLimiter(size_t shard_count = 64);
    ShardedRateLimiter(const ShardedRateLimiter&) = delete;
    ShardedRateLimiter& operator=(const ShardedRateLimiter&) = delete;

    RateDecision Allow(std::string_view key, const RateSpec& spec,
                       int64_t now_ms);

   private:
    struct Bucket {
        double tokens{0.0};
        int64_t last_ms{0};
        int64_t last_seen_ms{0};
    };
    struct Shard {
        std::mutex mu;
        std::unordered_map<std::string, Bucket> buckets;
        uint64_t ops{0};
    };
    Shard& ShardFor(std::string_view key);
    void MaybePrune(Shard& shard, int64_t now_ms);

    std::vector<std::unique_ptr<Shard>> shards_;
    size_t mask_{0};
};

/** 单线程令牌桶：Comet 每个 uWS loop 独享，调用方保证不跨线程。 */
class SingleRateLimiter {
   public:
    RateDecision Allow(std::string_view key, const RateSpec& spec,
                       int64_t now_ms);

   private:
    struct Bucket {
        double tokens{0.0};
        int64_t last_ms{0};
        int64_t last_seen_ms{0};
    };
    std::unordered_map<std::string, Bucket> buckets_;
    uint64_t ops_{0};
    void MaybePrune(int64_t now_ms);
};

enum class HttpRateScope { kIp, kUser, kInterface };

struct HttpRateRule {
    std::string method;  // POST / GET / *（大小写不敏感存大写）
    std::string path;
    HttpRateScope scope{HttpRateScope::kIp};
    RateSpec spec;
};

std::vector<HttpRateRule> ParseRateLimitRules(std::string_view text);

}  // namespace zvcast
