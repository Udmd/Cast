#pragma once

// C++20 无栈协程 × workflow series。
//
//   co::Task<T>      惰性协程：创建时不跑，被 co_await 或 co::Spawn 时才开始。
//   co::Spawn(task)  根协程：从当前线程立即开跑，结束时自己释放协程帧。
//   co::Await<A...>  把「最后一个参数是回调」的异步 API 变成 awaitable，
//                    A... 是回调的参数类型：
//
//     bool ok = co_await co::Await<bool>([&](auto done) {
//         producer->ProduceBatch(series, records, std::move(done));
//     });
//     auto [ok, seq, err] = co_await co::Await<bool, int64_t, std::string>(...);
//
// 和 series 的约定（不守就会提前回包）：
//   回调在 workflow 任务的 callback 里同步 resume 协程；协程在挂起前把下一个
//   任务 push 进同一条 series。callback 返回时 series 看到还有任务，就不会结束。
//   所以协程只能 co_await「往调用方 series 上挂任务」的 API，不能自己 start()。
//
// 回调必须恰好调用一次。workflow 保证：series 非空时任务回调一定会来；
// 只有 series 为空、任务被 dismiss 时回调才会被丢弃，所以调用方要先判空。
//   Release：回调只带一个 State*，可平凡拷贝，std::function 内联存放，
//            每次 co_await 不额外分配（static_assert 钉住）。
//   Debug  ：回调另挂 DropGuard，被丢弃或调两次直接 abort 并打日志。
//
// 为什么不会像 hop 环那样泄漏（docs/10）：
//   协程帧只被 Task 句柄或 Spawn 持有，回调只拿裸指针，
//   没有 shared_ptr ↔ std::function 的环。

#include "logging.h"

#include <atomic>
#include <coroutine>
#include <cstdlib>
#include <exception>
#include <memory>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace zvcast::co {

template <typename T = void>
class Task;

namespace detail {

struct PromiseBase {
    std::coroutine_handle<> continuation;  // co_await 本协程的上层；空 = 根协程
    bool detached{false};                  // Spawn 过：结束时自己 destroy

    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }
        template <typename P>
        std::coroutine_handle<> await_suspend(
            std::coroutine_handle<P> h) noexcept {
            auto& p = h.promise();
            // 对称转移：直接切回上层，不在栈上叠一层 resume。
            if (p.continuation) return p.continuation;
            if (p.detached) h.destroy();
            return std::noop_coroutine();
        }
        void await_resume() const noexcept {}
    };

    std::suspend_always initial_suspend() const noexcept { return {}; }
    FinalAwaiter final_suspend() const noexcept { return {}; }

    // 项目不用异常做控制流；协程里逃出异常说明是 bug，和普通函数一样直接终止。
    void unhandled_exception() const noexcept {
        LOG_CRITICAL("unhandled exception escaped coroutine");
        std::abort();
    }
};

template <typename T>
struct Promise : PromiseBase {
    std::optional<T> value;

    Task<T> get_return_object() noexcept;
    template <typename U>
    void return_value(U&& v) {
        value.emplace(std::forward<U>(v));
    }
};

template <>
struct Promise<void> : PromiseBase {
    Task<void> get_return_object() noexcept;
    void return_void() const noexcept {}
};

}  // namespace detail

template <typename T>
class [[nodiscard]] Task {
   public:
    using promise_type = detail::Promise<T>;
    using Handle = std::coroutine_handle<promise_type>;

    Task() noexcept = default;
    explicit Task(Handle h) noexcept : h_(h) {}
    Task(Task&& other) noexcept : h_(std::exchange(other.h_, {})) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            Reset();
            h_ = std::exchange(other.h_, {});
        }
        return *this;
    }
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;
    ~Task() { Reset(); }

    // co_await task：记下上层，再对称转移进子协程。
    auto operator co_await() && noexcept {
        struct Awaiter {
            Handle h;
            bool await_ready() const noexcept { return !h || h.done(); }
            std::coroutine_handle<> await_suspend(
                std::coroutine_handle<> caller) noexcept {
                h.promise().continuation = caller;
                return h;
            }
            T await_resume() {
                if constexpr (!std::is_void_v<T>) {
                    return std::move(*h.promise().value);
                }
            }
        };
        return Awaiter{h_};
    }

    // 交给 Spawn：放弃所有权，帧结束时自毁。
    Handle Release() noexcept { return std::exchange(h_, {}); }

   private:
    void Reset() noexcept {
        if (h_) h_.destroy();
        h_ = {};
    }

    Handle h_{};
};

namespace detail {

template <typename T>
Task<T> Promise<T>::get_return_object() noexcept {
    return Task<T>{std::coroutine_handle<Promise<T>>::from_promise(*this)};
}

inline Task<void> Promise<void>::get_return_object() noexcept {
    return Task<void>{std::coroutine_handle<Promise<void>>::from_promise(*this)};
}

}  // namespace detail

// 在当前线程立刻开跑；第一次挂起时返回。协程跑完后自己释放帧。
inline void Spawn(Task<void> task) {
    auto h = task.Release();
    if (!h) return;
    h.promise().detached = true;
    h.resume();
}

namespace detail {

// 0 个参数（join 一类）只关心「来没来」；1 个取本身；多个打包成 tuple。
template <typename... Args>
struct CallbackResult {
    using type = std::tuple<std::decay_t<Args>...>;
};
template <typename A>
struct CallbackResult<A> {
    using type = std::decay_t<A>;
};
template <>
struct CallbackResult<> {
    using type = std::monostate;
};

}  // namespace detail

// 由 co::Await<Args...>(starter) 构造；Starter 是模板参数，不经 std::function，
// 不额外分配。不可拷贝也不可移动：回调里存的是指向本对象 state_ 的指针。
template <typename Starter, typename... Args>
class [[nodiscard]] CallbackAwaiter {
   public:
    using Result = typename detail::CallbackResult<Args...>::type;

    explicit CallbackAwaiter(Starter starter) : starter_(std::move(starter)) {}
    CallbackAwaiter(const CallbackAwaiter&) = delete;
    CallbackAwaiter& operator=(const CallbackAwaiter&) = delete;

    bool await_ready() const noexcept { return false; }

    // 返回 false = 回调已经在 starter 里同步来过，不挂起直接继续。
    bool await_suspend(std::coroutine_handle<> h) {
        state_.handle = h;
        starter_(Callback{&state_});
        return !state_.arrived.exchange(true, std::memory_order_acq_rel);
    }

    // 0 个参数返回 void；1 个返回它本身；多个返回 tuple（可结构化绑定）。
    auto await_resume() {
        if constexpr (sizeof...(Args) == 0) {
            return;
        } else {
            return std::move(*state_.value);
        }
    }

   private:
    struct State {
        std::coroutine_handle<> handle;
        std::optional<Result> value;
        // 回调与 await_suspend 谁后到谁负责 resume，跨线程也只 resume 一次。
        std::atomic<bool> arrived{false};

        template <typename... Vs>
        void Fire(Vs&&... vs) {
            value.emplace(std::forward<Vs>(vs)...);
            if (arrived.exchange(true, std::memory_order_acq_rel)) {
                handle.resume();  // 之后本对象可能已随协程帧销毁，不能再碰
            }
        }
    };

#ifndef NDEBUG
    // 只在 Debug 编：回调被丢弃（协程永远挂起）或被调两次，都是调用方的 bug。
    struct DropGuard {
        std::atomic<bool> fired{false};
        ~DropGuard() {
            if (!fired.load(std::memory_order_acquire)) {
                LOG_CRITICAL("co::Await callback dropped without being called");
                std::abort();
            }
        }
    };
#endif

    // 交给 std::function 的回调对象。
    struct Callback {
        State* state;
#ifndef NDEBUG
        std::shared_ptr<DropGuard> guard{std::make_shared<DropGuard>()};
#endif
        void operator()(Args... args) const {
#ifndef NDEBUG
            if (guard->fired.exchange(true, std::memory_order_acq_rel)) {
                LOG_CRITICAL("co::Await callback invoked more than once");
                std::abort();
            }
#endif
            state->Fire(std::forward<Args>(args)...);
        }
    };
#ifdef NDEBUG
    // libstdc++ 的 std::function 只把「可平凡拷贝且不超过 16 字节」的对象
    // 放进内联缓冲区；这条断言保证 Release 下每次 co_await 零堆分配。
    static_assert(std::is_trivially_copyable_v<Callback> &&
                      sizeof(Callback) <= 16,
                  "Release Callback must fit std::function's local storage");
#endif

    Starter starter_;
    State state_;
};

// Args 是回调的参数类型，显式写；Starter 自动推导。
template <typename... Args, typename Starter>
CallbackAwaiter<std::decay_t<Starter>, Args...> Await(Starter&& starter) {
    return CallbackAwaiter<std::decay_t<Starter>, Args...>(
        std::forward<Starter>(starter));
}

}  // namespace zvcast::co
