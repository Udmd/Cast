#include <gtest/gtest.h>

#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "logic_client.h"
#include "token_open.h"

using namespace zvcast;

namespace {

struct FakeOwner {
    std::atomic<bool> closed{false};
};

class FakeLogic : public LogicClient {
   public:
    bool verify_ok{true};
    int64_t verify_uid{42};
    int offline_calls{0};
    int64_t last_offline_uid{0};
    std::string last_offline_conn;

    void VerifyToken(const std::string&, const std::string&,
                     std::function<void(bool, int64_t)> cb) override {
        if (cb) cb(verify_ok, verify_uid);
    }
    bool SendUpstream(const UpstreamMessageRequest&,
                      std::function<void(bool, UpstreamMessageReply)>) override {
        return false;
    }
    void ReportOffline(int64_t uid, const std::string& conn_id,
                       std::function<void(bool)> cb) override {
        ++offline_calls;
        last_offline_uid = uid;
        last_offline_conn = conn_id;
        if (cb) cb(true);
    }
};

std::shared_ptr<TokenOpenCtx> MakeHop(FakeLogic* logic, ConnTable* table,
                                      ConnToken token,
                                      TokenOpenCtx::DeferFn defer = {}) {
    auto hop = std::make_shared<TokenOpenCtx>();
    hop->logic = logic;
    hop->table = table;
    hop->token = token;
    hop->conn_id = "comet:1:9";
    hop->defer = std::move(defer);
    hop->is_closed = [](const TokenOpenCtx::Owner& owner) {
        if (!owner) return true;
        return std::static_pointer_cast<FakeOwner>(owner)->closed.load(
            std::memory_order_acquire);
    };
    return hop;
}

}  // namespace

TEST(TokenOpen, VerifyOkButUnregisteredCleansGhostRoute) {
    FakeLogic logic;
    ConnTable table;
    int attach = 0;
    int reject = 0;

    auto hop = MakeHop(&logic, &table, ConnToken(1));
    hop->on_attach = [&](const TokenOpenCtx::Owner&, int64_t) { ++attach; };
    hop->on_reject = [&](const TokenOpenCtx::Owner&) { ++reject; };

    hop->after_verify(true, 7);

    EXPECT_EQ(logic.offline_calls, 1);
    EXPECT_EQ(logic.last_offline_uid, 7);
    EXPECT_EQ(logic.last_offline_conn, "comet:1:9");
    EXPECT_EQ(attach, 0);
    EXPECT_EQ(reject, 0);
}

TEST(TokenOpen, VerifyOkAttachesWhenAlive) {
    FakeLogic logic;
    ConnTable table;
    auto owner = std::make_shared<FakeOwner>();
    const ConnToken token = table.Register(owner, 0);
    ASSERT_TRUE(token);

    int64_t attached_uid = 0;
    int reject = 0;
    auto hop = MakeHop(&logic, &table, token);
    hop->on_attach = [&](const TokenOpenCtx::Owner& got, int64_t uid) {
        EXPECT_EQ(got, owner);
        attached_uid = uid;
    };
    hop->on_reject = [&](const TokenOpenCtx::Owner&) { ++reject; };

    hop->start("legacy-token");

    EXPECT_EQ(attached_uid, 42);
    EXPECT_EQ(logic.offline_calls, 0);
    EXPECT_EQ(reject, 0);
}

TEST(TokenOpen, VerifyFailRejectsOnLoop) {
    FakeLogic logic;
    logic.verify_ok = false;
    ConnTable table;
    auto owner = std::make_shared<FakeOwner>();
    const ConnToken token = table.Register(owner, 0);
    ASSERT_TRUE(token);

    int attach = 0;
    int reject = 0;
    auto hop = MakeHop(&logic, &table, token);
    hop->on_attach = [&](const TokenOpenCtx::Owner&, int64_t) { ++attach; };
    hop->on_reject = [&](const TokenOpenCtx::Owner& got) {
        EXPECT_EQ(got, owner);
        ++reject;
    };

    hop->start("bad-token");

    EXPECT_EQ(reject, 1);
    EXPECT_EQ(attach, 0);
    EXPECT_EQ(logic.offline_calls, 0);
}

TEST(TokenOpen, DeferredAttachAfterUnregisterCleansGhostRoute) {
    FakeLogic logic;
    ConnTable table;
    auto owner = std::make_shared<FakeOwner>();
    const ConnToken token = table.Register(owner, 0);
    ASSERT_TRUE(token);

    std::vector<std::function<void()>> queued;
    int attach = 0;
    auto hop = MakeHop(&logic, &table, token,
                       [&](std::function<void()> fn) { queued.push_back(std::move(fn)); });
    hop->on_attach = [&](const TokenOpenCtx::Owner&, int64_t) { ++attach; };

    hop->after_verify(true, 9);
    ASSERT_EQ(queued.size(), 1u);
    EXPECT_EQ(logic.offline_calls, 0);

    ASSERT_TRUE(table.Unregister(token));
    queued[0]();

    EXPECT_EQ(attach, 0);
    EXPECT_EQ(logic.offline_calls, 1);
    EXPECT_EQ(logic.last_offline_uid, 9);
}

TEST(TokenOpen, ClosedOwnerCleansGhostRoute) {
    FakeLogic logic;
    ConnTable table;
    auto owner = std::make_shared<FakeOwner>();
    owner->closed.store(true);
    const ConnToken token = table.Register(owner, 0);
    ASSERT_TRUE(token);

    int attach = 0;
    auto hop = MakeHop(&logic, &table, token);
    hop->on_attach = [&](const TokenOpenCtx::Owner&, int64_t) { ++attach; };

    hop->after_verify(true, 3);

    EXPECT_EQ(attach, 0);
    EXPECT_EQ(logic.offline_calls, 1);
    EXPECT_EQ(logic.last_offline_uid, 3);
}
