#include "series_push.h"
#include "wf_runtime.h"

#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

#include <atomic>
#include <functional>
#include <memory>

#include <gtest/gtest.h>

using namespace zvcast;

TEST(SeriesPush, JoinWorkRunsAfterBothBranches) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> n{0};
    SeriesWork* parent = make_init_series([&]() { wg.done(); });
    auto* a = make_branch_series();
    auto* b = make_branch_series();
    auto* join = make_join_work([&]() { n.fetch_add(1); });
    join->add_series(a);
    join->add_series(b);
    ASSERT_TRUE(series_push(parent, join));
    parent->start();
    EXPECT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_EQ(n.load(), 1);
}

TEST(SeriesPush, FanoutRunsAllBranchesThenJoin) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> n{0};
    SeriesWork* parent = make_init_series([&]() { wg.done(); });
    ASSERT_TRUE(series_fanout(
        parent, 3,
        [&]() { n.fetch_add(10); },
        [&](SeriesWork* branch, size_t i) {
            EXPECT_LT(i, 3u);
            ASSERT_TRUE(series_continue(branch, [&]() { n.fetch_add(1); }));
        }));
    parent->start();
    EXPECT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_EQ(n.load(), 13);
}

TEST(SeriesPush, FanoutZeroTrampolinesJoin) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> n{0};
    SeriesWork* parent = make_init_series([&]() { wg.done(); });
    ASSERT_TRUE(series_fanout(parent, 0, [&]() { n.store(1); }, nullptr));
    parent->start();
    EXPECT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_EQ(n.load(), 1);
}

TEST(SeriesPush, ContinueTrampolinesOnSameSeries) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    auto left = std::make_shared<int>(64);
    auto hop = std::make_shared<std::function<void()>>();
    SeriesWork* s = make_init_series([left, &wg]() {
        EXPECT_EQ(*left, 0);
        wg.done();
    });
    *hop = [s, left, hop]() {
        if (*left <= 0) {
            *hop = nullptr;
            return;
        }
        --(*left);
        ASSERT_TRUE(series_continue(s, [hop]() { (*hop)(); }));
    };
    ASSERT_TRUE(series_continue(s, [hop]() { (*hop)(); }));
    s->start();
    EXPECT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_EQ(*left, 0);
}

TEST(SeriesPush, HopWeakCaptureReleasesState) {
    struct State {
        std::function<void()> hop;
    };
    std::weak_ptr<State> dead;
    {
        auto st = std::make_shared<State>();
        dead = st;
        st->hop = [wp = std::weak_ptr<State>(st)]() {
            ASSERT_TRUE(wp.lock());
        };
        st->hop();
    }
    EXPECT_TRUE(dead.expired());
}
