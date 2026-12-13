#include "comet_push_service.h"

#include <vector>

#include "logging.h"
#include "wf_runtime.h"
#include "ws_server.h"
#include "zvcast.pb.h"
#include "zvcast.srpc.h"

namespace zvcast {

class CometPushService::Impl : public CometService::Service {
   public:
    explicit Impl(WsServer* ws) : ws_(ws) {}

    // RPC 线程里只做入队：WsServer 按 loop 分组后 defer，真正 send 在所属 loop。
    void PushToComet(PushToCometRequest* request, PushToCometReply* response,
                     srpc::RPCContext* /*ctx*/) override {
        std::vector<int64_t> users;
        users.reserve(request->targets_size());
        for (const auto& t : request->targets()) users.push_back(t.user_id());
        if (!users.empty()) ws_->PushToUsers(request->message(), users);
        response->mutable_error()->set_code(0);
        response->mutable_error()->set_message("ok");
    }

    bool Start(const std::string& addr, int port) {
        InitWorkflowRuntime();
        srpc::RPCServerParams params = srpc::RPC_SERVER_PARAMS_DEFAULT;
        params.keep_alive_timeout = 60 * 1000;
        server_ = std::make_unique<srpc::SRPCServer>(&params);
        if (server_->add_service(this) != 0) {
            LOG_ERROR("Comet srpc add_service failed");
            return false;
        }
        const auto p = static_cast<unsigned short>(port);
        const int rc = (addr.empty() || addr == "0.0.0.0")
                           ? server_->start(p)
                           : server_->start(addr.c_str(), p);
        if (rc != 0) {
            LOG_ERROR("Comet push Start failed on {}:{}", addr, port);
            return false;
        }
        LOG_INFO("Comet srpc push listening on {}:{}", addr, port);
        return true;
    }

    void Stop() {
        if (!server_) return;
        server_->stop();
        server_.reset();
    }

   private:
    WsServer* ws_;
    std::unique_ptr<srpc::SRPCServer> server_;  // :9205 CometService
};

CometPushService::CometPushService(WsServer* ws)
    : impl_(std::make_unique<Impl>(ws)) {}

CometPushService::~CometPushService() { Stop(); }

bool CometPushService::Start(const std::string& addr, int port) {
    return impl_ && impl_->Start(addr, port);
}

void CometPushService::Stop() {
    if (impl_) impl_->Stop();
}

}  // namespace zvcast
