#pragma once

#include "conn_table.h"
#include "logic_client.h"

#include <functional>
#include <memory>
#include <string>

namespace zvcast {

// token= 握手：VerifyToken → 所属 loop attach / 踢人。
// hop 状态放这份 context，lambda 只转调下一跳。不碰 ws*，不接 SeriesWork。
struct TokenOpenCtx : std::enable_shared_from_this<TokenOpenCtx> {
    using Owner = std::shared_ptr<void>;
    using DeferFn = std::function<void(std::function<void()>)>;

    LogicClient* logic{nullptr};  // 异步 VerifyToken / 清幽灵路由
    ConnTable* table{nullptr};    // 完成回调里再 Resolve，连接可能已关
    ConnToken token;              // 握手时钉死的连接令牌
    std::string conn_id;          // comet_id:fencing:seq，给 Logic 写路由

    DeferFn defer;  // 把 attach / reject 投回所属 loop；空则原地执行（单测）
    std::function<bool(const Owner&)> is_closed;  // 所属 loop 上判断是否已 close
    std::function<void(const Owner& owner, int64_t uid)> on_attach;  // 鉴权成功挂表
    std::function<void(const Owner& owner)> on_reject;  // 鉴权失败踢连接

    void start(const std::string& pending_token);
    void after_verify(bool ok, int64_t uid);

   private:
    void post(std::function<void()> fn);
    void reject();
    void attach(int64_t uid);
    void cleanup_route(int64_t uid);
    bool Closed(const Owner& owner) const;
};

}  // namespace zvcast
