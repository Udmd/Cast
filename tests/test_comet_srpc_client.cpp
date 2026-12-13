#include "comet_srpc_client.h"
#include "fmt.h"
#include "series_push.h"
#include "wf_runtime.h"
#include "zvcast.pb.h"
#include "zvcast.srpc.h"

#include "workflow/WFFacilities.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <atomic>
#include <memory>
#include <string>

#include <gtest/gtest.h>

using namespace zvcast;

namespace {

class MockCometService : public CometService::Service {
   public:
    void PushToComet(PushToCometRequest* request, PushToCometReply* response,
                     srpc::RPCContext*) override {
        unary.fetch_add(1);
        if (request) last_id = request->comet_id();
        response->mutable_error()->set_code(fail_code);
        response->mutable_error()->set_message(fail_code == 0 ? "ok" : "fail");
    }

    std::atomic<int> unary{0};
    std::string last_id;
    int fail_code{0};
};

unsigned short ListenPort(srpc::SRPCServer* server) {
    struct sockaddr_storage ss {};
    socklen_t len = sizeof(ss);
    if (!server ||
        server->get_listen_addr(reinterpret_cast<struct sockaddr*>(&ss),
                                &len) != 0) {
        return 0;
    }
    if (ss.ss_family == AF_INET) {
        return ntohs(reinterpret_cast<struct sockaddr_in*>(&ss)->sin_port);
    }
    return 0;
}

PushToCometRequest MakeReq(const std::string& comet_id) {
    PushToCometRequest req;
    req.set_comet_id(comet_id);
    req.mutable_message()->set_msg_id("m1");
    req.add_targets()->set_user_id(7);
    return req;
}

}  // namespace

class CometSrpcClientTest : public ::testing::Test {
   protected:
    void SetUp() override {
        InitWorkflowRuntime();
        srpc::RPCServerParams params = srpc::RPC_SERVER_PARAMS_DEFAULT;
        server_ = std::make_unique<srpc::SRPCServer>(&params);
        ASSERT_EQ(server_->add_service(&svc_), 0);
        ASSERT_EQ(server_->start(0), 0);
        port_ = ListenPort(server_.get());
        ASSERT_GT(port_, 0);
        addr_ = fmt::format("127.0.0.1:{}", port_);
    }

    void TearDown() override {
        if (server_) server_->stop();
    }

    MockCometService svc_;
    std::unique_ptr<srpc::SRPCServer> server_;
    unsigned short port_{0};
    std::string addr_;
    CometSrpcClient client_;
};

TEST_F(CometSrpcClientTest, SingleUnary) {
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> ok{0};
    SeriesWork* s = make_init_series([&]() { wg.done(); });
    client_.Send(s, addr_, MakeReq("c1"),
                 [&](bool good) { ok.store(good ? 1 : 0); });
    s->start();
    EXPECT_EQ(wg.wait(3000), std::future_status::ready);
    EXPECT_EQ(ok.load(), 1);
    EXPECT_EQ(svc_.unary.load(), 1);
    EXPECT_EQ(svc_.last_id, "c1");
}

TEST_F(CometSrpcClientTest, BusinessErrorFails) {
    svc_.fail_code = 1;
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> ok{1};
    SeriesWork* s = make_init_series([&]() { wg.done(); });
    client_.Send(s, addr_, MakeReq("c1"),
                 [&](bool good) { ok.store(good ? 1 : 0); });
    s->start();
    EXPECT_EQ(wg.wait(3000), std::future_status::ready);
    EXPECT_EQ(ok.load(), 0);
}

TEST_F(CometSrpcClientTest, BadAddressFails) {
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> ok{1};
    SeriesWork* s = make_init_series([&]() { wg.done(); });
    client_.Send(s, "no-port", MakeReq("c1"),
                 [&](bool good) { ok.store(good ? 1 : 0); });
    s->start();
    EXPECT_EQ(wg.wait(3000), std::future_status::ready);
    EXPECT_EQ(ok.load(), 0);
    EXPECT_EQ(svc_.unary.load(), 0);
}

TEST(CometTargets, ParseStaticList) {
    const auto m = ParseCometTargets(" comet-1=127.0.0.1:9205 , comet-2=10.0.0.2:9205,bad");
    ASSERT_EQ(m.size(), 2u);
    EXPECT_EQ(m.at("comet-1"), "127.0.0.1:9205");
    EXPECT_EQ(m.at("comet-2"), "10.0.0.2:9205");
}
