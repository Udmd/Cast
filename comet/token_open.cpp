#include "token_open.h"

#include <utility>

namespace zvcast {

void TokenOpenCtx::start(const std::string& pending_token) {
    if (!logic || pending_token.empty()) {
        after_verify(false, 0);
        return;
    }
    auto self = shared_from_this();
    logic->VerifyToken(pending_token, conn_id,
                       [self](bool ok, int64_t uid) { self->after_verify(ok, uid); });
}

void TokenOpenCtx::after_verify(bool ok, int64_t uid) {
    if (!ok || uid <= 0) {
        post([self = shared_from_this()]() { self->reject(); });
        return;
    }
    // VerifyToken 已 AddRoute。连接在就绪前断开则立刻清幽灵路由，
    // 不能等 defer：close 时 user_id 仍为 0，不会 ReportOffline。
    if (!table) {
        cleanup_route(uid);
        return;
    }
    const auto current = table->Resolve(token);
    if (!current || Closed(current.owner)) {
        cleanup_route(uid);
        return;
    }
    post([self = shared_from_this(), uid]() { self->attach(uid); });
}

void TokenOpenCtx::post(std::function<void()> fn) {
    if (!fn) return;
    if (defer) {
        defer(std::move(fn));
        return;
    }
    fn();
}

void TokenOpenCtx::reject() {
    if (!table) return;
    const auto current = table->Resolve(token);
    if (!current || Closed(current.owner)) return;
    if (on_reject) on_reject(current.owner);
}

void TokenOpenCtx::attach(int64_t uid) {
    if (!table) {
        cleanup_route(uid);
        return;
    }
    const auto current = table->Resolve(token);
    if (!current || Closed(current.owner)) {
        cleanup_route(uid);
        return;
    }
    if (on_attach) on_attach(current.owner, uid);
}

void TokenOpenCtx::cleanup_route(int64_t uid) {
    if (!logic || uid <= 0 || conn_id.empty()) return;
    logic->ReportOffline(uid, conn_id, [](bool) {});
}

bool TokenOpenCtx::Closed(const Owner& owner) const {
    if (!owner) return true;
    if (is_closed) return is_closed(owner);
    return false;
}

}  // namespace zvcast
