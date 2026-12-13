#include <gtest/gtest.h>

#include <future>
#include <memory>
#include <mutex>
#include <unordered_set>
#include <vector>

#include "conn_table.h"

using namespace zvcast;

TEST(ConnTable, UnregisterInvalidatesToken) {
    ConnTable table;
    auto owner = std::make_shared<int>(7);
    const ConnToken token = table.Register(owner, 3);
    ASSERT_TRUE(token);
    EXPECT_EQ(table.Size(), 1u);

    ASSERT_TRUE(table.Unregister(token));
    EXPECT_FALSE(table.Resolve(token));
    int loop_index = -1;
    EXPECT_FALSE(table.LoopIndex(token, &loop_index));
    EXPECT_FALSE(table.Unregister(token));
    EXPECT_EQ(table.Size(), 0u);
}

TEST(ConnTable, ExpiredOwnerDoesNotResolve) {
    ConnTable table;
    ConnToken token;
    {
        auto owner = std::make_shared<int>(9);
        token = table.Register(owner, 4);
        ASSERT_TRUE(table.Resolve(token));
    }

    EXPECT_FALSE(table.Resolve(token));
    EXPECT_TRUE(table.Unregister(token));
}

TEST(ConnTable, PreservesImmutableLoopIndex) {
    ConnTable table;
    auto first_owner = std::make_shared<int>(1);
    const ConnToken first = table.Register(first_owner, 11);
    int loop_index = -1;
    ASSERT_TRUE(table.LoopIndex(first, &loop_index));
    EXPECT_EQ(loop_index, 11);
    ASSERT_TRUE(table.Resolve(first));
    EXPECT_EQ(table.Resolve(first).loop_index, 11);

    ASSERT_TRUE(table.Unregister(first));
    auto second_owner = std::make_shared<int>(2);
    const ConnToken second = table.Register(second_owner, 12);
    EXPECT_NE(second, first);
    EXPECT_FALSE(table.Resolve(first));
    ASSERT_TRUE(table.LoopIndex(second, &loop_index));
    EXPECT_EQ(loop_index, 12);
}

TEST(ConnTable, ConcurrentRegisterResolveAndUnregister) {
    ConnTable table;
    constexpr int kThreads = 8;
    constexpr int kPerThread = 500;
    std::mutex tokens_mutex;
    std::unordered_set<uint64_t> token_values;
    std::vector<std::future<void>> tasks;

    for (int thread = 0; thread < kThreads; ++thread) {
        tasks.push_back(std::async(std::launch::async, [&, thread]() {
            for (int i = 0; i < kPerThread; ++i) {
                auto owner = std::make_shared<int>(thread * kPerThread + i);
                const int expected_loop = (thread + i) % kThreads;
                const ConnToken token = table.Register(owner, expected_loop);
                ASSERT_TRUE(token);

                {
                    std::lock_guard<std::mutex> lock(tokens_mutex);
                    EXPECT_TRUE(token_values.insert(token.value()).second);
                }

                const auto resolved = table.Resolve(token);
                ASSERT_TRUE(resolved);
                EXPECT_EQ(resolved.loop_index, expected_loop);
                EXPECT_EQ(*std::static_pointer_cast<int>(resolved.owner),
                          thread * kPerThread + i);
                EXPECT_TRUE(table.Unregister(token));
                EXPECT_FALSE(table.Resolve(token));
            }
        }));
    }
    for (auto& task : tasks) task.get();

    EXPECT_EQ(token_values.size(), static_cast<size_t>(kThreads * kPerThread));
    EXPECT_EQ(table.Size(), 0u);
}
