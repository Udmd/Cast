#include "redis_store.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <coroutine>
#include <cstdio>
#include <utility>

#include "logging.h"
#include "wf_runtime.h"
#include "workflow/RedisMessage.h"
#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

namespace zvcast {
namespace {

std::string PercentEncode(const std::string& s) {
    std::string out;
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            out.push_back(static_cast<char>(c));
        } else {
            char buf[4];
            std::snprintf(buf, sizeof(buf), "%%%02X", c);
            out += buf;
        }
    }
    return out;
}

std::string MakeRedisUrl(const std::string& host, int port,
                         const std::string& password, int db) {
    const std::string auth =
        password.empty() ? "" : fmt::format(":{}@", PercentEncode(password));
    return db > 0 ? fmt::format("redis://{}{}:{}/{}", auth, host, port, db)
                  : fmt::format("redis://{}{}:{}", auth, host, port);
}

std::string TokenKey(const std::string& token) { return "token:" + token; }
std::string RouteKey(int64_t uid) { return fmt::format("route:{}", uid); }
std::string SeqKey(const std::string& sid) { return "session:" + sid + ":seq"; }

int64_t ReplyInt(const RedisReply& reply) {
    if (reply.is_integer()) return reply.integer();
    if (!reply.is_string()) return 0;
    const auto piece = reply.data();
    try {
        return std::stoll(piece.s);
    } catch (...) {
        return 0;
    }
}

}  // namespace

bool RedisStore::Init(const Options& opt) {
    InitWorkflowRuntime();
    url_ = MakeRedisUrl(opt.host, opt.port, opt.password, opt.db);
    timeout_ms_ = opt.timeout_ms > 0 ? opt.timeout_ms : 2000;

    // 启动期唯一允许的同步等待：PING 通了才算就绪。
    WFFacilities::WaitGroup wg(1);
    bool ok = false;
    auto* task = WFTaskFactory::create_redis_task(url_, 1, [&](WFRedisTask* t) {
        protocol::RedisValue v;
        if (t->get_state() == WFT_STATE_SUCCESS) t->get_resp()->get_result(v);
        ok = t->get_state() == WFT_STATE_SUCCESS && !v.is_error();
        wg.done();
    });
    task->get_req()->set_request("PING", {});
    task->set_receive_timeout(timeout_ms_);
    task->set_send_timeout(timeout_ms_);
    task->start();
    wg.wait();
    if (!ok) {
        LOG_ERROR("Redis PING failed: {}:{}", opt.host, opt.port);
        url_.clear();
        return false;
    }
    LOG_INFO("RedisStore ready at {}:{}", opt.host, opt.port);
    return true;
}

// 一次 WFRedisTask 的 awaiter：await_suspend 里建任务、挂到调用方 series，
// 任务回调里 resume。回调只捕获 this。不可移动：回调里存的是 this。
// （GCC 11 对「协程里 co_await 一个捕获协程局部变量的泛型 lambda」会 ICE，
// 所以这里不用 co::Await，手写 awaiter。）
struct RedisTaskAwaiter {
    const std::string& url;
    const std::string& cmd;
    const std::vector<std::string>& params;
    int timeout_ms;
    SeriesWork* series;

    bool pushed{false};  // false = 没挂上 series，回调不会来
    int state{WFT_STATE_UNDEFINED};
    int error{0};
    protocol::RedisValue value;  // 回调里拷出；回调返回后任务即被删除
    std::coroutine_handle<> handle;
    std::atomic<bool> arrived{false};  // 回调与 await_suspend 谁后到谁 resume

    RedisTaskAwaiter(const std::string& u, const std::string& c,
                     const std::vector<std::string>& p, int t, SeriesWork* s)
        : url(u), cmd(c), params(p), timeout_ms(t), series(s) {}
    RedisTaskAwaiter(const RedisTaskAwaiter&) = delete;
    RedisTaskAwaiter& operator=(const RedisTaskAwaiter&) = delete;

    bool await_ready() const noexcept { return false; }
    bool await_suspend(std::coroutine_handle<> h) {
        handle = h;
        auto* task = WFTaskFactory::create_redis_task(url, 1, [this](WFRedisTask* t) {
            state = t->get_state();
            error = t->get_error();
            if (state == WFT_STATE_SUCCESS) t->get_resp()->get_result(value);
            if (arrived.exchange(true, std::memory_order_acq_rel)) handle.resume();
        });
        task->get_req()->set_request(cmd, params);
        task->set_receive_timeout(timeout_ms);
        task->set_send_timeout(timeout_ms);
        if (!series_push(series, task)) return false;  // 不挂起，按失败继续
        pushed = true;
        return !arrived.exchange(true, std::memory_order_acq_rel);
    }
    void await_resume() const noexcept {}
};

// 一条命令。series 为空时任务被 dismiss、回调不会来，按失败返回。
co::Task<RedisStore::CmdResult> RedisStore::Exec(SeriesWork* cur, const Cmd* cmd) {
    if (url_.empty() || !cur) co_return CmdResult{};
    RedisTaskAwaiter task(url_, cmd->name, cmd->params, timeout_ms_, cur);
    co_await task;
    if (!task.pushed) co_return CmdResult{};
    if (task.state != WFT_STATE_SUCCESS) {
        LOG_ERROR("Redis task failed cmd={} state={} error={}", cmd->name, task.state,
                  task.error);
        co_return CmdResult{};
    }
    CmdResult r;
    r.ok = !task.value.is_error();
    if (!r.ok) LOG_ERROR("Redis error cmd={}: {}", cmd->name, task.value.string_value());
    r.reply = RedisReply(std::move(task.value));
    co_return r;
}

co::Task<bool> RedisStore::SetToken(SeriesWork* cur, std::string token,
                                    int64_t user_id, int ttl_seconds) {
    const Cmd cmd{"SETEX",
                  {TokenKey(token), std::to_string(ttl_seconds), std::to_string(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<int64_t> RedisStore::GetUserIdByToken(SeriesWork* cur, std::string token) {
    if (token.empty()) co_return 0;
    const Cmd cmd{"GET", {TokenKey(token)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || r.reply.is_nil()) co_return 0;
    const int64_t uid = ReplyInt(r.reply);
    co_return uid > 0 ? uid : 0;
}

co::Task<bool> RedisStore::AddRoute(SeriesWork* cur, int64_t user_id,
                                    std::string conn_id, std::string comet_id) {
    if (user_id <= 0 || conn_id.empty() || comet_id.empty()) co_return false;
    const Cmd cmd{"HSET", {RouteKey(user_id), conn_id, comet_id}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::RemoveRoute(SeriesWork* cur, int64_t user_id,
                                       std::string conn_id) {
    if (user_id <= 0 || conn_id.empty()) co_return false;
    const Cmd cmd{"HDEL", {RouteKey(user_id), conn_id}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetUserRoutes(
    SeriesWork* cur, int64_t user_id) {
    const Cmd cmd{"HVALS", {RouteKey(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> comets;
    comets.reserve(r.reply.size());
    for (size_t i = 0; i < r.reply.size(); ++i) {
        std::string c = r.reply[i].data().s;
        if (!c.empty()) comets.push_back(std::move(c));
    }
    // 同一用户多条连接可能在同一台 Comet：每台只推一次。
    std::sort(comets.begin(), comets.end());
    comets.erase(std::unique(comets.begin(), comets.end()), comets.end());
    co_return comets;
}

co::Task<int64_t> RedisStore::IncrSessionSeq(SeriesWork* cur,
                                             std::string session_id) {
    const Cmd cmd{"INCR", {SeqKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_integer()) co_return 0;
    co_return r.reply.integer();
}

}  // namespace zvcast
