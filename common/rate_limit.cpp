#include "rate_limit.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <string>
#include <utility>

namespace zvcast {
namespace {

std::string_view TrimView(std::string_view s) {
    size_t b = 0;
    while (b < s.size() &&
           (s[b] == ' ' || s[b] == '\t' || s[b] == '\r' || s[b] == '\n')) {
        ++b;
    }
    size_t e = s.size();
    while (e > b &&
           (s[e - 1] == ' ' || s[e - 1] == '\t' || s[e - 1] == '\r' ||
            s[e - 1] == '\n')) {
        --e;
    }
    return s.substr(b, e - b);
}

bool ParsePositiveDouble(std::string_view text, double* out) {
    if (!out) return false;
    const std::string s(TrimView(text));
    if (s.empty()) return false;
    char* end = nullptr;
    const double v = std::strtod(s.c_str(), &end);
    if (end == s.c_str() || *end != '\0') return false;
    if (!std::isfinite(v) || v <= 0.0) return false;
    *out = v;
    return true;
}

double UnitSeconds(std::string_view unit) {
    if (unit == "ms") return 0.001;
    if (unit == "s" || unit.empty()) return 1.0;
    if (unit == "m" || unit == "min") return 60.0;
    if (unit == "h") return 3600.0;
    return 0.0;
}

uint64_t Fnv1a(std::string_view data) {
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : data) {
        h ^= static_cast<uint64_t>(c);
        h *= 1099511628211ULL;
    }
    return h;
}

RateDecision ConsumeBucket(double* tokens, int64_t* last_ms, bool fresh,
                           const RateSpec& spec, int64_t now_ms) {
    RateDecision d;
    if (!tokens || !last_ms || !spec.enabled || spec.rate_per_sec <= 0.0 ||
        spec.burst <= 0.0) {
        return d;
    }
    if (fresh) {
        *tokens = spec.burst;
        *last_ms = now_ms;
    } else if (now_ms > *last_ms) {
        const double elapsed_sec =
            static_cast<double>(now_ms - *last_ms) / 1000.0;
        *tokens = std::min(spec.burst,
                           *tokens + elapsed_sec * spec.rate_per_sec);
        *last_ms = now_ms;
    } else if (now_ms < *last_ms) {
        // 时间回拨（理论上 steady_clock 不会出现）：不补充令牌。
        *last_ms = now_ms;
    }
    if (*tokens >= 1.0) {
        *tokens -= 1.0;
        d.allowed = true;
        return d;
    }
    d.allowed = false;
    const double missing = 1.0 - *tokens;
    const double wait_ms = (missing / spec.rate_per_sec) * 1000.0;
    d.retry_after_ms = std::max<int64_t>(1, static_cast<int64_t>(std::ceil(wait_ms)));
    return d;
}

std::string ToUpperAscii(std::string_view s) {
    std::string out(s);
    std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return out;
}

std::string ToLowerAscii(std::string_view s) {
    std::string out(s);
    std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return out;
}

}  // namespace

RateSpec ParseRateSpec(std::string_view text) {
    RateSpec spec;
    std::string_view s = TrimView(text);
    if (s.empty()) return spec;
    const std::string lower = ToLowerAscii(s);
    if (lower == "0" || lower == "off" || lower == "disabled" ||
        lower == "false") {
        return spec;
    }

    // 可选 burst：最后一个 ':' 之后
    double burst = 0.0;
    const size_t colon = s.rfind(':');
    if (colon != std::string_view::npos) {
        if (!ParsePositiveDouble(s.substr(colon + 1), &burst)) return spec;
        s = TrimView(s.substr(0, colon));
    }

    double rate = 0.0;
    double window_sec = 1.0;
    const size_t slash = s.find('/');
    if (slash == std::string_view::npos) {
        if (!ParsePositiveDouble(s, &rate)) return spec;
    } else {
        if (!ParsePositiveDouble(s.substr(0, slash), &rate)) return spec;
        std::string_view period = TrimView(s.substr(slash + 1));
        if (period.empty()) return spec;
        // 支持 "5/s" 与 "5/2s"（窗口 2 秒）
        size_t i = 0;
        while (i < period.size() &&
               (std::isdigit(static_cast<unsigned char>(period[i])) ||
                period[i] == '.')) {
            ++i;
        }
        double count = 1.0;
        if (i > 0) {
            if (!ParsePositiveDouble(period.substr(0, i), &count)) return spec;
        }
        const double unit = UnitSeconds(period.substr(i));
        if (unit <= 0.0) return spec;
        window_sec = count * unit;
    }
    if (rate <= 0.0 || window_sec <= 0.0) return spec;
    spec.rate_per_sec = rate / window_sec;
    if (spec.rate_per_sec > 1e9) spec.rate_per_sec = 1e9;
    spec.burst = burst > 0.0 ? burst : std::max(1.0, rate);
    if (spec.burst > 1e9) spec.burst = 1e9;
    spec.enabled = true;
    return spec;
}

int RetryAfterSeconds(int64_t retry_after_ms) {
    if (retry_after_ms <= 0) return 1;
    const int64_t sec = (retry_after_ms + 999) / 1000;
    return static_cast<int>(std::max<int64_t>(1, sec));
}

int64_t SteadyNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

ShardedRateLimiter::ShardedRateLimiter(size_t shard_count) {
    if (shard_count == 0) shard_count = 1;
    // 取不小于 shard_count 的 2 的幂，方便位掩码。
    size_t n = 1;
    while (n < shard_count) n <<= 1;
    shards_.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        shards_.push_back(std::make_unique<Shard>());
    }
    mask_ = n - 1;
}

ShardedRateLimiter::Shard& ShardedRateLimiter::ShardFor(std::string_view key) {
    const uint64_t h = Fnv1a(key);
    // 混合高位，避免短 key 的低位模式集中。
    const uint64_t mixed = h ^ (h >> 33);
    return *shards_[static_cast<size_t>(mixed) & mask_];
}

void ShardedRateLimiter::MaybePrune(Shard& shard, int64_t now_ms) {
    shard.ops++;
    if (shard.buckets.size() < 4096 || (shard.ops & 1023) != 0) return;
    constexpr int64_t kIdleMs = 10 * 60 * 1000;
    for (auto it = shard.buckets.begin(); it != shard.buckets.end();) {
        if (now_ms - it->second.last_seen_ms > kIdleMs) {
            it = shard.buckets.erase(it);
        } else {
            ++it;
        }
    }
}

RateDecision ShardedRateLimiter::Allow(std::string_view key,
                                       const RateSpec& spec, int64_t now_ms) {
    if (!spec.enabled || key.empty()) return RateDecision{};
    Shard& shard = ShardFor(key);
    std::lock_guard<std::mutex> lock(shard.mu);
    const std::string key_str(key);
    auto it = shard.buckets.find(key_str);
    bool fresh = false;
    if (it == shard.buckets.end()) {
        auto [ins, _] = shard.buckets.emplace(
            key_str, Bucket{spec.burst, now_ms, now_ms});
        it = ins;
        fresh = true;
    }
    it->second.last_seen_ms = now_ms;
    RateDecision d = ConsumeBucket(&it->second.tokens, &it->second.last_ms,
                                   fresh, spec, now_ms);
    MaybePrune(shard, now_ms);
    return d;
}

void SingleRateLimiter::MaybePrune(int64_t now_ms) {
    ops_++;
    if (buckets_.size() < 4096 || (ops_ & 1023) != 0) return;
    constexpr int64_t kIdleMs = 10 * 60 * 1000;
    for (auto it = buckets_.begin(); it != buckets_.end();) {
        if (now_ms - it->second.last_seen_ms > kIdleMs) {
            it = buckets_.erase(it);
        } else {
            ++it;
        }
    }
}

RateDecision SingleRateLimiter::Allow(std::string_view key,
                                      const RateSpec& spec, int64_t now_ms) {
    if (!spec.enabled || key.empty()) return RateDecision{};
    const std::string key_str(key);
    auto it = buckets_.find(key_str);
    bool fresh = false;
    if (it == buckets_.end()) {
        auto [ins, _] = buckets_.emplace(
            key_str, Bucket{spec.burst, now_ms, now_ms});
        it = ins;
        fresh = true;
    }
    it->second.last_seen_ms = now_ms;
    RateDecision d = ConsumeBucket(&it->second.tokens, &it->second.last_ms,
                                   fresh, spec, now_ms);
    MaybePrune(now_ms);
    return d;
}

std::vector<HttpRateRule> ParseRateLimitRules(std::string_view text) {
    std::vector<HttpRateRule> rules;
    size_t pos = 0;
    while (pos <= text.size()) {
        size_t end = text.find_first_of(",;", pos);
        if (end == std::string_view::npos) end = text.size();
        std::string_view part = TrimView(text.substr(pos, end - pos));
        pos = end + 1;
        if (part.empty()) continue;

        // METHOD PATH:SCOPE:RATE[:BURST]
        const size_t sp = part.find_first_of(" \t");
        if (sp == std::string_view::npos) continue;
        std::string method = ToUpperAscii(TrimView(part.substr(0, sp)));
        std::string_view rest = TrimView(part.substr(sp + 1));
        const size_t c1 = rest.find(':');
        if (c1 == std::string_view::npos) continue;
        std::string path(TrimView(rest.substr(0, c1)));
        rest = TrimView(rest.substr(c1 + 1));
        const size_t c2 = rest.find(':');
        if (c2 == std::string_view::npos) continue;
        const std::string scope =
            ToLowerAscii(TrimView(rest.substr(0, c2)));
        const std::string_view rate_text = TrimView(rest.substr(c2 + 1));
        if (method.empty() || path.empty() || scope.empty() || rate_text.empty()) {
            continue;
        }
        HttpRateRule rule;
        rule.method = std::move(method);
        rule.path = std::move(path);
        if (scope == "ip") {
            rule.scope = HttpRateScope::kIp;
        } else if (scope == "user") {
            rule.scope = HttpRateScope::kUser;
        } else if (scope == "interface" || scope == "path" || scope == "api" ||
                   scope == "global") {
            rule.scope = HttpRateScope::kInterface;
        } else {
            continue;
        }
        rule.spec = ParseRateSpec(rate_text);
        if (!rule.spec.enabled) continue;
        rules.push_back(std::move(rule));
    }
    return rules;
}

}  // namespace zvcast
