#include "ws_upgrade.h"

#include <utility>

#include "ws_ticket.h"

namespace zvcast {

WsTicketReplayGuard::WsTicketReplayGuard(size_t purge_threshold)
    : purge_threshold_(purge_threshold) {}

void WsTicketReplayGuard::PurgeExpiredLocked(int64_t now_unix) {
    for (auto it = entries_.begin(); it != entries_.end();) {
        if (it->second <= now_unix) {
            it = entries_.erase(it);
        } else {
            ++it;
        }
    }
}

bool WsTicketReplayGuard::Allow(const std::string& nonce, int64_t exp_unix,
                                int64_t now_unix) {
    if (nonce.empty() || exp_unix <= now_unix) return false;
    std::lock_guard<std::mutex> lock(mu_);
    if (purge_threshold_ > 0 && entries_.size() >= purge_threshold_) {
        PurgeExpiredLocked(now_unix);
    }
    auto it = entries_.find(nonce);
    if (it != entries_.end()) {
        if (it->second > now_unix) return false;
        entries_.erase(it);  // 已过期，允许重新登记
    }
    entries_.emplace(nonce, exp_unix);
    return true;
}

size_t WsTicketReplayGuard::Size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return entries_.size();
}

void WsTicketReplayGuard::SetPurgeThreshold(size_t threshold) {
    std::lock_guard<std::mutex> lock(mu_);
    purge_threshold_ = threshold;
}

size_t WsTicketReplayGuard::PurgeThreshold() const {
    std::lock_guard<std::mutex> lock(mu_);
    return purge_threshold_;
}

WsUpgradeAuthResult AuthenticateWsUpgrade(const std::string& ticket,
                                          const std::string& token,
                                          const Config& cfg,
                                          WsTicketReplayGuard* replay_guard,
                                          int64_t now_unix) {
    return AuthenticateWsUpgrade(ticket, token, cfg.ws_ticket_required,
                                 cfg.ws_ticket_secret, replay_guard, now_unix);
}

WsUpgradeAuthResult AuthenticateWsUpgrade(const Config& cfg,
                                          const std::string& ticket,
                                          const std::string& token,
                                          WsTicketReplayGuard* replay_guard,
                                          int64_t now_unix) {
    return AuthenticateWsUpgrade(ticket, token, cfg, replay_guard, now_unix);
}

WsUpgradeAuthResult AuthenticateWsUpgrade(const std::string& ticket,
                                          const std::string& token,
                                          bool ws_ticket_required,
                                          const std::string& ws_ticket_secret,
                                          WsTicketReplayGuard* replay_guard,
                                          int64_t now_unix) {
    WsUpgradeAuthResult result;
    if (now_unix <= 0) now_unix = NowUnixSeconds();

    if (!ticket.empty()) {
        WsTicketClaims claims;
        if (!VerifyWsTicket(ws_ticket_secret, ticket, now_unix, &claims)) {
            result.reason = "invalid ticket";
            return result;
        }
        if (replay_guard &&
            !replay_guard->Allow(claims.nonce, claims.expires_at, now_unix)) {
            result.reason = "ticket replay";
            return result;
        }
        result.allowed = true;
        result.ok = true;
        result.use_ticket = true;
        result.ticket_verified = true;
        result.user_id = claims.user_id;
        result.http_status = 101;
        result.status = 101;
        result.reason = "ok";
        return result;
    }

    if (!token.empty() && !ws_ticket_required) {
        result.allowed = true;
        result.ok = true;
        result.token_fallback = true;
        result.need_token_verify = true;
        result.user_id = 0;
        result.pending_token = token;
        result.token = token;
        result.http_status = 101;
        result.status = 101;
        result.reason = "token fallback";
        return result;
    }

    result.reason = ws_ticket_required ? "ticket required" : "unauthorized";
    return result;
}

}  // namespace zvcast
