#pragma once

#include <cstdint>
#include <functional>
#include <string>

#include "zvcast.pb.h"

namespace zvcast {

// Comet → Logic 调用面。LogicSrpcClient 实现；单测可 mock。
// 全部异步：在完成回调里给结果。禁止在实现里 WaitGroup.wait（会卡死 uWS loop）。
class LogicClient {
   public:
    virtual ~LogicClient() = default;
    // Logic 查 token 并写 route:<uid>。ok=false 或 uid<=0 都按鉴权失败处理。
    virtual void VerifyToken(const std::string& token, const std::string& conn_id,
                             std::function<void(bool ok, int64_t uid)> cb) = 0;
    // 返回 false 表示没有 start RPC，此时不会调用 cb，调用方必须立刻回 error。
    virtual bool SendUpstream(
        const UpstreamMessageRequest& request,
        std::function<void(bool ok, UpstreamMessageReply reply)> cb) = 0;
    virtual void ReportOffline(int64_t uid, const std::string& conn_id,
                               std::function<void(bool ok)> cb) = 0;
    // 本地短票验签通过后上报在线登记路由（复用 VerifyToken RPC）。
    // 默认实现便于旧单测 mock；真实客户端在 LogicSrpcClient 中覆盖。
    virtual void ReportOnline(int64_t uid, const std::string& conn_id,
                              const std::string& fencing_token,
                              std::function<void(bool ok)> cb) {
        if (cb) cb(false);
    }

    // 聊天室在线上报（默认空实现，便于单测 mock 只覆盖需要的接口）。
    // cb 参数是业务错误码：0=成功，403=非订阅者，409=stale fencing，503=依赖失败。
    virtual void ReportRoomJoin(int64_t user_id, int64_t room_id,
                                const std::string& comet_id,
                                const std::string& conn_id,
                                std::function<void(int code)> cb) {
        if (cb) cb(0);
    }
    virtual void ReportRoomLeave(int64_t user_id, int64_t room_id,
                                 const std::string& comet_id,
                                 const std::string& conn_id,
                                 std::function<void(int code)> cb) {
        if (cb) cb(0);
    }

    // 启动期同步获取严格单调递增 fencing_token；成功回调 token>0。
    virtual void AcquireCometFence(
        const std::string& comet_id,
        std::function<void(bool ok, int64_t fencing_token)> cb) {
        (void)comet_id;
        if (cb) cb(false, 0);
    }
    // 心跳续租：cb(ok, code)，code=0 成功，409=stale fencing，503=依赖失败。
    virtual void RenewPresence(const RenewPresenceRequest& req,
                               std::function<void(bool ok, int code)> cb) {
        (void)req;
        if (cb) cb(false, 503);
    }
    // 后续 RPC 自动携带的当前代次令牌。
    virtual void SetFencingToken(const std::string& fencing_token) {
        (void)fencing_token;
    }
};

}  // namespace zvcast
