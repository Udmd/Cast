#include "logic_srpc_client.h"

#include "logging.h"
#include "wf_runtime.h"

#include "zvcast.srpc.h"

#include <functional>
#include <memory>
#include <string>
#include <utility>

namespace zvcast {
namespace {

bool SplitHostPort(const std::string& addr, std::string* host,
                   unsigned short* port) {
    const auto pos = addr.rfind(':');
    if (pos == std::string::npos || pos == 0 || pos + 1 >= addr.size()) {
        return false;
    }
    *host = addr.substr(0, pos);
    try {
        const int p = std::stoi(addr.substr(pos + 1));
        if (p <= 0 || p > 65535) return false;
        *port = static_cast<unsigned short>(p);
    } catch (...) {
        return false;
    }
    return true;
}

// 一次 RPC。require_ok：业务 error.code!=0 也算失败；Offline 只看传输。
// uWS loop 上只 start()，禁止 WaitGroup.wait。回调跑在 workflow 线程，
// 碰连接前必须 loop->defer 回所属 loop（见 ws_server.cpp）。
template <typename Req, typename Resp, typename Create>
void Call(LogicService::SRPCClient* client, Create create, const Req& req,
          int timeout_ms, bool require_ok, std::function<void(bool, Resp)> cb) {
    auto* task = (client->*create)([require_ok, cb = std::move(cb)](
                                       Resp* reply, srpc::RPCContext* ctx) {
        const bool transport_ok = ctx && ctx->success();
        Resp resp;
        if (transport_ok && reply) resp = std::move(*reply);
        const bool ok =
            require_ok ? transport_ok && resp.error().code() == 0 : transport_ok;
        if (cb) cb(ok, std::move(resp));
    });
    task->set_receive_timeout(timeout_ms);
    task->set_send_timeout(timeout_ms);
    task->serialize_input(&req);
    task->start();
}

}  // namespace

class LogicSrpcClient::Impl {
   public:
    std::string comet_id;
    std::unique_ptr<LogicService::SRPCClient> client;
};

LogicSrpcClient::LogicSrpcClient() : impl_(std::make_unique<Impl>()) {}
LogicSrpcClient::~LogicSrpcClient() = default;

bool LogicSrpcClient::Init(const std::string& target, const std::string& comet_id) {
    InitWorkflowRuntime();
    std::string host;
    unsigned short port = 0;
    if (!SplitHostPort(target, &host, &port)) {
        LOG_ERROR("invalid logic_grpc_target '{}'", target);
        return false;
    }
    srpc::RPCClientParams params = srpc::RPC_CLIENT_PARAMS_DEFAULT;
    params.host = host;
    params.port = port;
    params.task_params.retry_max = 0;
    impl_->comet_id = comet_id;
    impl_->client = std::make_unique<LogicService::SRPCClient>(&params);
    LOG_INFO("LogicSrpcClient target={}", target);
    return true;
}

void LogicSrpcClient::VerifyToken(const std::string& token,
                                  const std::string& conn_id,
                                  std::function<void(bool ok, int64_t uid)> cb) {
    if (token.empty() || !impl_->client) {
        if (cb) cb(false, 0);
        return;
    }
    VerifyTokenRequest req;
    req.set_token(token);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    Call<VerifyTokenRequest, VerifyTokenReply>(
        impl_->client.get(), &LogicService::SRPCClient::create_VerifyToken_task,
        req, 2000, true, [cb = std::move(cb)](bool ok, VerifyTokenReply resp) {
            if (cb) cb(ok && resp.user_id() > 0, resp.user_id());
        });
}

bool LogicSrpcClient::SendUpstream(
    const UpstreamMessageRequest& request,
    std::function<void(bool ok, UpstreamMessageReply reply)> cb) {
    if (!impl_->client) return false;
    Call<UpstreamMessageRequest, UpstreamMessageReply>(
        impl_->client.get(),
        &LogicService::SRPCClient::create_SendUpstreamMessage_task, request, 8000,
        true, std::move(cb));
    return true;
}

void LogicSrpcClient::ReportOnline(int64_t uid, const std::string& conn_id,
                                   const std::string& fencing_token,
                                   std::function<void(bool ok)> cb) {
    if (uid <= 0 || !impl_->client) {
        if (cb) cb(false);
        return;
    }
    VerifyTokenRequest req;
    req.set_user_id(uid);
    req.set_fencing_token(fencing_token);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    Call<VerifyTokenRequest, VerifyTokenReply>(
        impl_->client.get(), &LogicService::SRPCClient::create_VerifyToken_task,
        req, 2000, true, [cb = std::move(cb)](bool ok, VerifyTokenReply resp) {
            if (cb) cb(ok && resp.user_id() > 0);
        });
}

void LogicSrpcClient::ReportOffline(int64_t uid, const std::string& conn_id,
                                    std::function<void(bool ok)> cb) {
    if (!impl_->client) {
        if (cb) cb(false);
        return;
    }
    UserOfflineRequest req;
    req.set_user_id(uid);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    Call<UserOfflineRequest, SimpleReply>(
        impl_->client.get(), &LogicService::SRPCClient::create_UserOffline_task,
        req, 2000, false, [cb = std::move(cb)](bool ok, SimpleReply) {
            if (cb) cb(ok);
        });
}

void LogicSrpcClient::ReportRoomJoin(int64_t user_id, int64_t room_id,
                                     const std::string& comet_id,
                                     const std::string& conn_id,
                                     std::function<void(int code)> cb) {
    if (!impl_->client) {
        if (cb) cb(503);
        return;
    }
    ReportRoomJoinRequest req;
    req.set_user_id(user_id);
    req.set_room_id(room_id);
    req.set_comet_id(comet_id);
    req.set_conn_id(conn_id);
    auto* task = impl_->client->create_ReportRoomJoin_task(
        [cb = std::move(cb)](ReportRoomJoinReply* reply,
                             srpc::RPCContext* ctx) {
            int code = 0;
            const bool transport_ok = ctx && ctx->success();
            if (!transport_ok || !reply) {
                code = 503;
            } else {
                code = reply->error().code();
            }
            if (cb) cb(code);
        });
    task->set_receive_timeout(8000);
    task->set_send_timeout(8000);
    task->serialize_input(&req);
    task->start();
}

void LogicSrpcClient::ReportRoomLeave(int64_t user_id, int64_t room_id,
                                      const std::string& comet_id,
                                      const std::string& conn_id,
                                      std::function<void(int code)> cb) {
    if (!impl_->client) {
        if (cb) cb(503);
        return;
    }
    ReportRoomLeaveRequest req;
    req.set_user_id(user_id);
    req.set_room_id(room_id);
    req.set_comet_id(comet_id);
    req.set_conn_id(conn_id);
    auto* task = impl_->client->create_ReportRoomLeave_task(
        [cb = std::move(cb)](SimpleReply* reply, srpc::RPCContext* ctx) {
            int code = 0;
            const bool transport_ok = ctx && ctx->success();
            if (!transport_ok || !reply) {
                code = 503;
            } else {
                code = reply->error().code();
            }
            if (cb) cb(code);
        });
    task->set_receive_timeout(8000);
    task->set_send_timeout(8000);
    task->serialize_input(&req);
    task->start();
}

}  // namespace zvcast
