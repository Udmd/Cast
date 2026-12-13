#include "co_task.h"
#include "series_push.h"
#include "wf_runtime.h"

#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"

#include <atomic>
#include <functional>
#include <string>
#include <tuple>
#include <vector>

#include <gtest/gtest.h>

using namespace zvcast;

namespace {

// 放进协程帧里，析构即说明帧已释放。
struct FrameProbe {
    std::atomic<int>* alive;
    explicit FrameProbe(std::atomic<int>* a) : alive(a) { alive->fetch_add(1); }
    ~FrameProbe() { alive->fetch_sub(1); }
};

co::Task<int> Twice(int v) { co_return v * 2; }

co::Task<int> AddTwice(int a, int b) {
    const int x = co_await Twice(a);
    const int y = co_await Twice(b);
    co_return x + y;
}

co::Task<void> RunAddTwice(std::atomic<int>* alive, int* out) {
    FrameProbe probe(alive);
    *out = co_await AddTwice(3, 4);
}

// 往 series 上挂一个 ms 毫秒的定时器，co_await 它。
auto SleepOn(SeriesWork* s, int ms) {
    return co::Await<>([s, ms](auto done) {
        series_push(s, WFTaskFactory::create_timer_task(
                           ms * 1000, [done](WFTimerTask*) { done(); }));
    });
}

}  // namespace

TEST(CoTask, NestedTasksReturnValuesAndFreeFrames) {
    std::atomic<int> alive{0};
    int out = 0;
    co::Spawn(RunAddTwice(&alive, &out));
    EXPECT_EQ(out, 14);
    EXPECT_EQ(alive.load(), 0);  // Spawn 的根协程跑完自毁
}

TEST(CoTask, UnstartedTaskIsDestroyedWithHandle) {
    std::atomic<int> alive{0};
    int out = 0;
    {
        auto task = RunAddTwice(&alive, &out);  // 惰性：还没开始跑
        EXPECT_EQ(alive.load(), 0);
    }
    EXPECT_EQ(out, 0);
    EXPECT_EQ(alive.load(), 0);
}

TEST(CoTask, AwaitCallbackFiredSynchronously) {
    std::atomic<int> alive{0};
    std::tuple<bool, int64_t, std::string> got;
    auto coro = [](std::atomic<int>* a,
                   std::tuple<bool, int64_t, std::string>* g) -> co::Task<void> {
        FrameProbe probe(a);
        auto [ok, seq, err] = co_await co::Await<bool, int64_t, std::string>(
            [](auto done) { done(true, 42, "ok"); });
        *g = std::make_tuple(ok, seq, err);
    };
    co::Spawn(coro(&alive, &got));
    EXPECT_EQ(got, std::make_tuple(true, int64_t{42}, std::string("ok")));
    EXPECT_EQ(alive.load(), 0);
}

TEST(CoTask, AwaitCallbackFiredLaterFromStash) {
    std::atomic<int> alive{0};
    int got = 0;
    std::function<void(int)> stash;
    auto coro = [](std::atomic<int>* a, int* g,
                   std::function<void(int)>* keep) -> co::Task<void> {
        FrameProbe probe(a);
        *g = co_await co::Await<int>(
            [keep](auto done) { *keep = std::move(done); });
    };
    co::Spawn(coro(&alive, &got, &stash));
    EXPECT_EQ(got, 0);  // 挂起中，帧还在
    EXPECT_EQ(alive.load(), 1);
    stash(7);
    EXPECT_EQ(got, 7);
    EXPECT_EQ(alive.load(), 0);
}

#ifndef NDEBUG
// Debug 构建：回调被丢弃（协程会永远挂起）是调用方的 bug，直接 abort。
TEST(CoTaskDeathTest, DroppedCallbackAbortsInDebug) {
    auto coro = []() -> co::Task<void> {
        co_await co::Await<bool>([](auto done) {
            std::function<void(bool)> cb = std::move(done);
            (void)cb;  // 析构但从未调用：模拟 series 为空、任务被 dismiss
        });
    };
    // spdlog 打到 stdout，EXPECT_DEATH 只匹配 stderr，这里只断言进程退出。
    EXPECT_DEATH(co::Spawn(coro()), "");
}

TEST(CoTaskDeathTest, DoubleCallbackAbortsInDebug) {
    std::function<void(bool)> stash;
    auto coro = [](std::function<void(bool)>* keep) -> co::Task<void> {
        co_await co::Await<bool>([keep](auto done) { *keep = done; });
    };
    co::Spawn(coro(&stash));
    stash(true);
    EXPECT_DEATH(stash(true), "");
}
#endif

// 核心约定：协程在 task callback 里被 resume、挂起前把下一个任务 push 回同一条
// series，所以 series 一定在协程跑完之后才结束（srpc 就是在这时回包）。
TEST(CoTask, SeriesEndsOnlyAfterCoroutineFinishes) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    std::vector<int> trace;
    std::atomic<int> alive{0};
    std::atomic<bool> coroutine_done{false};
    bool done_seen_at_series_end = false;

    auto coro = [](SeriesWork* s, std::vector<int>* t, std::atomic<int>* a,
                   std::atomic<bool>* fin) -> co::Task<void> {
        FrameProbe probe(a);
        for (int i = 0; i < 3; ++i) {
            co_await SleepOn(s, 5);
            t->push_back(i);
        }
        fin->store(true);
    };

    SeriesWork* s = make_init_series([&]() {
        done_seen_at_series_end = coroutine_done.load();
        wg.done();
    });
    ASSERT_TRUE(series_continue(s, [&]() {
        co::Spawn(coro(s, &trace, &alive, &coroutine_done));
    }));
    s->start();
    ASSERT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_TRUE(done_seen_at_series_end);
    EXPECT_EQ(trace, (std::vector<int>{0, 1, 2}));
    EXPECT_EQ(alive.load(), 0);
}

// ParallelWork：两个分支并行，co_await 在 join 后才继续。
TEST(CoTask, AwaitFanoutJoin) {
    InitWorkflowRuntime();
    WFFacilities::WaitGroup wg(1);
    std::atomic<int> branches{0};
    int after_join = -1;

    auto coro = [](SeriesWork* s, std::atomic<int>* n,
                   int* after) -> co::Task<void> {
        co_await co::Await<>([&](auto done) {
            series_fanout(s, 2, std::move(done),
                          [n](SeriesWork* branch, size_t i) {
                              series_continue(branch, [n]() { n->fetch_add(1); });
                          });
        });
        *after = n->load();
    };

    SeriesWork* s = make_init_series([&]() { wg.done(); });
    ASSERT_TRUE(series_continue(
        s, [&]() { co::Spawn(coro(s, &branches, &after_join)); }));
    s->start();
    ASSERT_EQ(wg.wait(2000), std::future_status::ready);
    EXPECT_EQ(after_join, 2);
}
