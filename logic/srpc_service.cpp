#include "srpc_service.h"

#include "config.h"
#include "group_dao.h"
#include "logging.h"
#include "logic_handler.h"
#include "message_dao.h"
#include "room_dao.h"
#include "wf_runtime.h"
#include "zvcast.srpc.h"

namespace zvcast {

class LogicSrpcService::Impl : public LogicService::Service {
   public:
    Impl(RedisStore* redis, KafkaProducer* producer, MessageDao* messages,
         GroupDao* groups, GroupCache* group_cache, SessionDao* sessions,
         RoomDao* rooms, const Config& cfg)
        : handler_(redis, producer, messages, groups, group_cache, sessions,
                   rooms, cfg) {}

    // 协程在当前线程立刻开跑，第一次 co_await 时把 Redis / Kafka 任务挂到
    // ctx->get_series() 上返回；series 跑完 srpc 才回包。
    void VerifyToken(VerifyTokenRequest* request, VerifyTokenReply* response,
                     srpc::RPCContext* ctx) override {
        co::Spawn(handler_.VerifyToken(ctx->get_series(), request, response));
    }

    void SendUpstreamMessage(UpstreamMessageRequest* request,
                             UpstreamMessageReply* response,
                             srpc::RPCContext* ctx) override {
        co::Spawn(handler_.SendUpstream(ctx->get_series(), request, response));
    }

    void UserOffline(UserOfflineRequest* request, SimpleReply* response,
                     srpc::RPCContext* ctx) override {
        co::Spawn(handler_.UserOffline(ctx->get_series(), request, response));
    }

    void ReportRoomJoin(ReportRoomJoinRequest* request,
                        ReportRoomJoinReply* response,
                        srpc::RPCContext* ctx) override {
        co::Spawn(handler_.ReportRoomJoin(ctx->get_series(), request, response));
    }

    void ReportRoomLeave(ReportRoomLeaveRequest* request, SimpleReply* response,
                         srpc::RPCContext* ctx) override {
        co::Spawn(
            handler_.ReportRoomLeave(ctx->get_series(), request, response));
    }

    void AcquireCometFence(AcquireCometFenceRequest* request,
                           AcquireCometFenceReply* response,
                           srpc::RPCContext* ctx) override {
        co::Spawn(
            handler_.AcquireCometFence(ctx->get_series(), request, response));
    }

    void RenewPresence(RenewPresenceRequest* request,
                       RenewPresenceReply* response,
                       srpc::RPCContext* ctx) override {
        co::Spawn(handler_.RenewPresence(ctx->get_series(), request, response));
    }

    bool Start(const std::string& addr, int port) {
        InitWorkflowRuntime();
        server_ = std::make_unique<srpc::SRPCServer>();
        if (server_->add_service(this) != 0) {
            LOG_ERROR("Logic srpc add_service failed");
            return false;
        }
        const auto p = static_cast<unsigned short>(port);
        const int rc = (addr.empty() || addr == "0.0.0.0")
                           ? server_->start(p)
                           : server_->start(addr.c_str(), p);
        if (rc != 0) {
            LOG_ERROR("Logic srpc Start failed on {}:{}", addr, port);
            return false;
        }
        LOG_INFO("Logic srpc server listening on {}:{}", addr, port);
        return true;
    }

    void Stop() {
        if (server_) {
            server_->stop();
            server_.reset();
        }
    }

   private:
    LogicHandler handler_;
    std::unique_ptr<srpc::SRPCServer> server_;
};

LogicSrpcService::LogicSrpcService(RedisStore* redis, KafkaProducer* producer,
                                   MessageDao* messages, GroupDao* groups,
                                   GroupCache* group_cache, SessionDao* sessions,
                                   RoomDao* rooms, const Config& cfg)
    : impl_(std::make_unique<Impl>(redis, producer, messages, groups,
                                   group_cache, sessions, rooms, cfg)) {}

LogicSrpcService::~LogicSrpcService() { Stop(); }

bool LogicSrpcService::Start(const std::string& addr, int port) {
    return impl_ && impl_->Start(addr, port);
}

void LogicSrpcService::Stop() {
    if (impl_) impl_->Stop();
}

}  // namespace zvcast
