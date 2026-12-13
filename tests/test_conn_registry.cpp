#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <vector>

#include "conn_registry.h"

using namespace zvcast;

namespace {
ConnToken MakeToken() {
    static std::atomic<uint64_t> next{1};
    return ConnToken(next.fetch_add(1, std::memory_order_relaxed));
}
}  // namespace

TEST(ConnRegistry, MultipleConnsPerUser) {
    ConnRegistry registry;
    const ConnToken first = MakeToken();
    const ConnToken second = MakeToken();
    registry.AddConn(42, first, 0);
    registry.AddConn(42, second, 1);
    EXPECT_EQ(registry.ConnsForUsers({42}).size(), 2u);

    EXPECT_TRUE(registry.RemoveConn(first, 42));
    const auto left = registry.ConnsForUsers({42});
    ASSERT_EQ(left.size(), 1u);
    EXPECT_EQ(left[0].token, second);
    EXPECT_TRUE(registry.RemoveConn(second, 42));
    EXPECT_TRUE(registry.ConnsForUsers({42}).empty());
}

TEST(ConnRegistry, RemoveConnNeedsMatchingUser) {
    ConnRegistry registry;
    const ConnToken handle = MakeToken();
    registry.AddConn(42, handle);
    EXPECT_FALSE(registry.RemoveConn(handle, 0));
    EXPECT_FALSE(registry.RemoveConn(handle, 7));
    EXPECT_EQ(registry.UserIdForConn(handle), 42);
    EXPECT_TRUE(registry.RemoveConn(handle, 42));
    EXPECT_FALSE(registry.RemoveConn(handle, 42));
    EXPECT_EQ(registry.UserIdForConn(handle), 0);
}

TEST(ConnRegistry, FanoutCarriesLoopIndex) {
    ConnRegistry registry;
    const ConnToken a = MakeToken();
    const ConnToken b = MakeToken();
    registry.AddConn(1, a, 3);
    registry.AddConn(2, b, 5);
    auto refs = registry.ConnsForUsers({1, 2, 99});
    ASSERT_EQ(refs.size(), 2u);
    for (const auto& ref : refs) {
        if (ref.token == a) {
            EXPECT_EQ(ref.loop_index, 3);
        } else {
            EXPECT_EQ(ref.token, b);
            EXPECT_EQ(ref.loop_index, 5);
        }
    }
}

TEST(ConnRegistry, InvalidInputIgnored) {
    ConnRegistry registry;
    registry.AddConn(0, MakeToken());
    registry.AddConn(5, ConnToken{});
    EXPECT_TRUE(registry.ConnsForUsers({0, 5}).empty());
}

TEST(ConnRegistry, ConcurrentRegisterAndLookupAcrossShards) {
    ConnRegistry registry;
    constexpr int kUsers = 2000;
    std::vector<std::future<void>> jobs;
    for (int t = 0; t < 4; ++t) {
        jobs.push_back(std::async(std::launch::async, [&, t]() {
            for (int i = t; i < kUsers; i += 4) {
                registry.AddConn(i + 1, MakeToken(), t);
            }
        }));
    }
    for (auto& j : jobs) j.get();
    std::vector<int64_t> all;
    for (int i = 1; i <= kUsers; ++i) all.push_back(i);
    EXPECT_EQ(registry.ConnsForUsers(all).size(), static_cast<size_t>(kUsers));
}
