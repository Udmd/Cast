#pragma once

// Comet WS upgrade 鉴权：优先 ?ticket= 本地验签（upgrade 阶段直接得到 uid，
// 不在 loop 上发 RPC）；无 ticket 时按 ws_ticket_required 决定是否回退 ?token=。
// 同时提供单机防重放：同一 nonce 在本台 Comet 有效期内只放行一次。

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>

#include "config.h"

namespace zvcast {

class WsTicketReplayGuard {
   public:
    static constexpr size_t kDefaultPurgeThreshold = 4096;

    explicit WsTicketReplayGuard(
        size_t purge_threshold = kDefaultPurgeThreshold);

    // 首次见到 nonce 返回 true 并记录 exp_unix；有效期内再次见到返回 false。
    bool Allow(const std::string& nonce, int64_t exp_unix, int64_t now_unix);

    // 兼容别名。
    bool Accept(const std::string& nonce, int64_t exp_unix, int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool TryAccept(const std::string& nonce, int64_t exp_unix,
                   int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool TryConsume(const std::string& nonce, int64_t exp_unix,
                    int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool CheckAndRecord(const std::string& nonce, int64_t exp_unix,
                        int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool Check(const std::string& nonce, int64_t exp_unix, int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool AllowOnce(const std::string& nonce, int64_t exp_unix,
                   int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool Consume(const std::string& nonce, int64_t exp_unix, int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }
    bool CheckNonce(const std::string& nonce, int64_t exp_unix,
                    int64_t now_unix) {
        return Allow(nonce, exp_unix, now_unix);
    }

    size_t Size() const;
    size_t size() const { return Size(); }
    size_t EntryCount() const { return Size(); }

    void SetPurgeThreshold(size_t threshold);
    size_t PurgeThreshold() const;
    size_t purge_threshold() const { return PurgeThreshold(); }

   private:
    void PurgeExpiredLocked(int64_t now_unix);

    mutable std::mutex mu_;
    std::unordered_map<std::string, int64_t> entries_;  // nonce -> exp_unix
    size_t purge_threshold_{kDefaultPurgeThreshold};
};

struct WsUpgradeAuthResult {
    bool allowed{false};
    bool ok{false};
    bool use_ticket{false};
    bool ticket_verified{false};
    bool token_fallback{false};
    bool need_token_verify{false};
    int64_t user_id{0};
    std::string pending_token;
    std::string token;
    int http_status{401};
    int status{401};
    std::string reason;

    operator bool() const { return allowed; }
};

// 核心鉴权：
//   - ticket 非空：本地验签（HMAC）并检查防重放；通过则 allowed + user_id，
//     不通过直接 401（不降级到 token）；
//   - ticket 为空：token 非空且 !ws_ticket_required 时允许延迟异步鉴权；
//     否则 401（ws_ticket_required=true 时禁止 ?token=）。
WsUpgradeAuthResult AuthenticateWsUpgrade(const std::string& ticket,
                                          const std::string& token,
                                          const Config& cfg,
                                          WsTicketReplayGuard* replay_guard,
                                          int64_t now_unix = 0);

WsUpgradeAuthResult AuthenticateWsUpgrade(const Config& cfg,
                                          const std::string& ticket,
                                          const std::string& token,
                                          WsTicketReplayGuard* replay_guard =
                                              nullptr,
                                          int64_t now_unix = 0);

WsUpgradeAuthResult AuthenticateWsUpgrade(const std::string& ticket,
                                          const std::string& token,
                                          bool ws_ticket_required,
                                          const std::string& ws_ticket_secret,
                                          WsTicketReplayGuard* replay_guard =
                                              nullptr,
                                          int64_t now_unix = 0);

}  // namespace zvcast
