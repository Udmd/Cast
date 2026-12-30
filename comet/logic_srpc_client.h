#pragma once

#include "logic_client.h"

#include <memory>
#include <string>
#include <vector>

namespace zvcast {

struct Config;

// 进程级一个 SRPCClient：
//   - etcd_endpoints 为空：静态单目标 logic_grpc_target（单机回退）；
//   - etcd_endpoints 非空：workflow UpstreamManager 一致性哈希管理多个 Logic，
//     按会话/连接 StickyKey 粘性选路；后台线程每 logic_refresh_ms 拉取
//     /{naming_prefix}/logic/ 增量增删节点（目标不变则 noop）。
class LogicSrpcClient : public LogicClient {
   public:
    LogicSrpcClient();
    ~LogicSrpcClient() override;
    LogicSrpcClient(const LogicSrpcClient&) = delete;
    LogicSrpcClient& operator=(const LogicSrpcClient&) = delete;

    // 兼容旧接口：静态单目标。
    bool Init(const std::string& target, const std::string& comet_id);
    // 完整配置：按 cfg.etcd_endpoints 决定静态回退或 etcd 动态发现。
    bool Init(const Config& cfg);

    void VerifyToken(const std::string& token, const std::string& conn_id,
                     std::function<void(bool ok, int64_t uid)> cb) override;
    bool SendUpstream(
        const UpstreamMessageRequest& request,
        std::function<void(bool ok, UpstreamMessageReply reply)> cb) override;
    void ReportOffline(int64_t uid, const std::string& conn_id,
                       std::function<void(bool ok)> cb) override;
    void ReportOnline(int64_t uid, const std::string& conn_id,
                      const std::string& fencing_token,
                      std::function<void(bool ok)> cb) override;
    void ReportRoomJoin(int64_t user_id, int64_t room_id,
                        const std::string& comet_id,
                        const std::string& conn_id,
                        std::function<void(int code)> cb) override;
    void ReportRoomLeave(int64_t user_id, int64_t room_id,
                         const std::string& comet_id,
                         const std::string& conn_id,
                         std::function<void(int code)> cb) override;
    void AcquireCometFence(
        const std::string& comet_id,
        std::function<void(bool ok, int64_t fencing_token)> cb) override;
    void RenewPresence(const RenewPresenceRequest& req,
                       std::function<void(bool ok, int code)> cb) override;
    void SetFencingToken(const std::string& fencing_token) override;

    // 当前生效的 Logic 目标地址列表（诊断/单测用）。
    std::vector<std::string> CurrentTargets() const;
    // 立即触发一次 etcd 列表刷新（动态模式下）。
    bool RefreshTargets();

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace zvcast
