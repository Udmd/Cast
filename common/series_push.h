#pragma once

#include "logging.h"

#include "workflow/WFTask.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

#include <cstddef>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

namespace zvcast {

// 把 next 接到调用方 series。空 series 禁止另开一条：旧 SeriesRef 会
// start_series_work，嵌套 Redis/MySQL 会并行跑、丢掉请求上下文。
// 主线程 Init / 单测若需要独立 series，请显式 create_series_work 再传入。
inline bool series_push(SeriesWork* series, SubTask* next) {
    if (!next) return false;
    if (!series) {
        LOG_ERROR("series_push 缺少调用方 series，丢弃任务");
        Workflow::create_series_work(next, nullptr)->dismiss();
        return false;
    }
    series->push_back(next);
    return true;
}

// 仅 Init / 保活线程 / 单测：显式开一条独立 series。请求路径禁止调用。
inline SeriesWork* make_init_series(std::function<void()> on_end) {
    auto* first = WFTaskFactory::create_timer_task(0, [](WFTimerTask*) {});
    return Workflow::create_series_work(
        first, [cb = std::move(on_end)](const SeriesWork*) {
            if (cb) cb();
        });
}

// 请求路径 ParallelWork 的子 series：empty 作首任务，业务 Redis/Kafka 再 push_back。
// 禁止 start()；由父 series 上的 ParallelWork 一起 dispatch。
inline SeriesWork* make_branch_series() {
    return Workflow::create_series_work(WFTaskFactory::create_empty_task(),
                                        nullptr);
}

inline ParallelWork* make_join_work(std::function<void()> on_join) {
    return Workflow::create_parallel_work(
        [cb = std::move(on_join)](const ParallelWork*) {
            if (cb) cb();
        });
}

// 同一条 series 上 trampoline，禁止 start() 另开一条。空 series 返回 false。
inline bool series_continue(SeriesWork* series, std::function<void()> fn) {
    if (!fn) return false;
    auto* timer = WFTaskFactory::create_timer_task(
        0, [cb = std::move(fn)](WFTimerTask*) {
            if (cb) cb();
        });
    return series_push(series, timer);
}

// 父 series 先挂 ParallelWork，再往 branch 填任务。n==0 时把 on_join
// trampoline 回 parent，避免调用方同步重入。join 失败不调 start_branch。
inline bool series_fanout(
    SeriesWork* parent, size_t n, std::function<void()> on_join,
    const std::function<void(SeriesWork* branch, size_t i)>& start_branch) {
    if (n == 0) {
        if (!on_join) return true;
        if (!parent) {
            on_join();
            return true;
        }
        return series_continue(parent, std::move(on_join));
    }
    if (!start_branch) return false;
    auto* join = make_join_work(std::move(on_join));
    std::vector<SeriesWork*> branches;
    branches.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        auto* branch = make_branch_series();
        join->add_series(branch);
        branches.push_back(branch);
    }
    if (!series_push(parent, join)) return false;
    for (size_t i = 0; i < n; ++i) start_branch(branches[i], i);
    return true;
}

}  // namespace zvcast
