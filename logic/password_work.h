#pragma once

// 把 PBKDF2 计算放到 workflow 计算队列（WFGoTask / compute_executor），
// 不占用 HTTP handler 线程：handler 只挂任务并 co_await 结果。
#include <memory>
#include <string>
#include <utility>

#include "co_task.h"
#include "password_hash.h"
#include "series_push.h"
#include "workflow/WFTask.h"
#include "workflow/WFTaskFactory.h"

namespace zvcast {

struct PasswordHashOutcome {
    bool ok{false};
    std::string hash;
    std::string error;
};

inline co::Task<PasswordHashOutcome> HashPasswordOnCompute(
    SeriesWork* series, std::string password, PasswordHashPolicy policy) {
    PasswordHashOutcome missing_series;
    if (!series) {
        missing_series.error = "missing request series";
        co_return missing_series;
    }
    auto state = std::make_shared<PasswordHashOutcome>();
    auto outcome = co_await co::Await<PasswordHashOutcome>([&](auto done) {
        WFGoTask* task = WFTaskFactory::create_go_task(
            "zvcast_password",
            [state, password = std::move(password), policy]() {
                std::string error;
                std::string hash = HashPassword(password, policy, &error);
                if (hash.empty()) {
                    state->ok = false;
                    state->error =
                        error.empty() ? "hash password failed" : error;
                } else {
                    state->ok = true;
                    state->hash = std::move(hash);
                }
            });
        task->set_callback([state, done](WFGoTask*) mutable {
            done(*state);
        });
        series_push(series, task);
    });
    co_return outcome;
}

inline co::Task<PasswordVerification> VerifyPasswordOnCompute(
    SeriesWork* series, std::string password, std::string stored_hash,
    PasswordHashPolicy policy) {
    PasswordVerification missing_series;
    if (!series) {
        missing_series.error = "missing request series";
        co_return missing_series;
    }
    auto state = std::make_shared<PasswordVerification>();
    auto outcome = co_await co::Await<PasswordVerification>([&](auto done) {
        WFGoTask* task = WFTaskFactory::create_go_task(
            "zvcast_password",
            [state, password = std::move(password),
             stored_hash = std::move(stored_hash), policy]() {
                *state = VerifyPassword(password, stored_hash, policy);
            });
        task->set_callback([state, done](WFGoTask*) mutable {
            done(*state);
        });
        series_push(series, task);
    });
    co_return outcome;
}

}  // namespace zvcast
