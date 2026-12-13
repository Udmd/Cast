#pragma once

// Result<T>：要么是 T，要么是带 HTTP 风格错误码的 Error。
// GCC 11 没有 C++23 std::expected，这里是够本项目用的最小版本。
//
// 替代的写法：bool Parse(..., Out* out) + out->err_code / out->err_msg。
// 那种写法的问题：返回值可以不看；失败时 out 里半填的字段照样能读。
// Result 用 [[nodiscard]] 逼调用方处理，失败时拿不到 T。

#include <string>
#include <utility>
#include <variant>

namespace zvcast {

struct Error {
    int code{500};
    std::string message;
};

template <typename T>
class [[nodiscard]] Result {
   public:
    Result(T value) : v_(std::in_place_index<0>, std::move(value)) {}  // NOLINT
    Result(Error error) : v_(std::in_place_index<1>, std::move(error)) {}  // NOLINT

    [[nodiscard]] bool ok() const noexcept { return v_.index() == 0; }
    explicit operator bool() const noexcept { return ok(); }

    // 调用方必须先判 ok()；判错了 std::get 抛 bad_variant_access，不会静默读脏值。
    T& value() & { return std::get<0>(v_); }
    const T& value() const& { return std::get<0>(v_); }
    T&& value() && { return std::get<0>(std::move(v_)); }
    T* operator->() { return &value(); }
    const T* operator->() const { return &value(); }

    const Error& error() const& { return std::get<1>(v_); }

   private:
    std::variant<T, Error> v_;
};

// std::visit 的多 lambda 写法：Overloaded{[](A){}, [](B){}}。
template <typename... Fs>
struct Overloaded : Fs... {
    using Fs::operator()...;
};
template <typename... Fs>
Overloaded(Fs...) -> Overloaded<Fs...>;

}  // namespace zvcast
