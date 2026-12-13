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
};

}  // namespace zvcast
