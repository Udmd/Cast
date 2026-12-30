#pragma once

#include "logic_client.h"

#include <memory>
#include <string>

namespace zvcast {

// 进程级一个 SRPCClient，连 conf 里的 logic_grpc_target（基础版只有一个 Logic）。
class LogicSrpcClient : public LogicClient {
   public:
    LogicSrpcClient();
    ~LogicSrpcClient() override;
    LogicSrpcClient(const LogicSrpcClient&) = delete;
    LogicSrpcClient& operator=(const LogicSrpcClient&) = delete;

    bool Init(const std::string& target, const std::string& comet_id);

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

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace zvcast
