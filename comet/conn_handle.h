#pragma once

#include <cstdint>
#include <functional>

namespace zvcast {

// 本进程连接身份证：单调 uint64，0 非法。Unregister 不回收号，
// 避免 TCP 四元组 / 堆上 ws* 复用后，延迟回调写到下一任连接。
class ConnToken {
   public:
    constexpr ConnToken() noexcept = default;
    explicit constexpr ConnToken(uint64_t value) noexcept : value_(value) {}

    constexpr uint64_t value() const noexcept { return value_; }
    constexpr bool valid() const noexcept { return value_ != 0; }
    explicit constexpr operator bool() const noexcept { return valid(); }

    friend constexpr bool operator==(ConnToken lhs, ConnToken rhs) noexcept {
        return lhs.value_ == rhs.value_;
    }
    friend constexpr bool operator!=(ConnToken lhs, ConnToken rhs) noexcept {
        return !(lhs == rhs);
    }
    friend constexpr bool operator<(ConnToken lhs, ConnToken rhs) noexcept {
        return lhs.value_ < rhs.value_;
    }

   private:
    uint64_t value_{0};  // 0 表示无效；合法值由 ConnTable::NextValue 发放
};

// ConnRegistry 仍使用此兼容别名，但存的是不透明整数令牌，不再是连接地址。
using ConnHandle = ConnToken;

}  // namespace zvcast

namespace std {

template <>
struct hash<zvcast::ConnToken> {
    size_t operator()(zvcast::ConnToken token) const noexcept {
        return hash<uint64_t>{}(token.value());
    }
};

}  // namespace std
