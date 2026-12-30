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
        if (request->kind() == PUSH_KIND_READ_SYNC) {
            const auto& rs = request->read_sync();
            int64_t uid = rs.user_id();
            if (uid <= 0 && request->targets_size() > 0) {
                uid = request->targets(0).user_id();
            }
            ws_->PushReadSync(uid, rs.session_id(), rs.read_seq(), rs.unread());
        } else if (request->kind() == PUSH_KIND_READ_RECEIPT) {
            const auto& rr = request->read_receipt();
            int64_t uid = request->targets_size() > 0
                              ? request->targets(0).user_id()
                              : (request->to_user_id() > 0
                                     ? request->to_user_id()
                                     : 0);
            ws_->PushReadReceipt(uid, rr.session_id(), rr.reader(),
                                 rr.read_seq());
        } else if (request->kind() == PUSH_KIND_TYPING) {
            const auto& tp = request->typing();
            int64_t uid = tp.to_user_id();
            if (uid <= 0 && request->targets_size() > 0) {
                uid = request->targets(0).user_id();
            }
            ws_->PushTyping(uid, tp.session_id(), tp.from_user_id(),
                            tp.to_user_id());
        } else if (request->scene() == SCENE_CHATROOM ||
                   request->room_id() > 0) {
            // 聊天室：本机房间在线索引扇出（源 Comet 本机 fanout 与 Job 扩散同路径）。
            ws_->PushToRoom(request->room_id(), request->message(),
                            request->src_comet_id(), request->src_conn_id());
        } else if (request->targets_size() == 0 && request->room_id() <= 0 &&
                   request->message().session_id() == "broadcast") {
            // 全站广播：无 targets、无 room，session_id 固定为 broadcast。
            ws_->PushToAll(request->message());
        } else {
            std::vector<PushTarget> targets;
            targets.reserve(request->targets_size());
            for (const auto& t : request->targets()) {
                targets.push_back({t.user_id(), t.from_self()});
            }
            if (!targets.empty()) {
                ws_->PushToUsers(request->message(), targets,
                                 request->src_comet_id(),
                                 request->src_conn_id());
            }
        }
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
