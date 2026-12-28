#pragma once

// 强类型 ID：UserId / RoomId 底层都是 int64_t，但彼此不能隐式转换，
// 也不能从裸整数隐式构造。把 to_user 和 room_id 传反在编译期就报错。
//
// 运行时零开销：可平凡拷贝、和 int64_t 一样大，SysV ABI 下照样走寄存器传参，
// -O2 生成的汇编与直接用 int64_t 相同（见 docs/cpp/02）。
//
// 只在 Logic 上行链路落地；RedisStore / DAO / proto 仍是 int64_t，
// 跨边界时显式 .value() 或 UserId{x}，边界在哪一眼可见。

#include "fmt.h"

#include <compare>
#include <cstdint>
#include <functional>
#include <type_traits>

namespace zvcast {

template <typename Tag, typename Rep = int64_t>
class StrongId {
   public:
    using rep_type = Rep;

    constexpr StrongId() noexcept = default;
    explicit constexpr StrongId(Rep value) noexcept : value_(value) {}

    [[nodiscard]] constexpr Rep value() const noexcept { return value_; }
    // 本项目所有业务 ID 都从 1 开始，0 / 负数表示缺省或非法。
    [[nodiscard]] constexpr bool valid() const noexcept { return value_ > 0; }

    // C++20：一行生成 == != < <= > >=，只在同一种 ID 之间比较。
    friend constexpr auto operator<=>(StrongId, StrongId) noexcept = default;

   private:
    Rep value_{0};
};

struct UserIdTag;
struct RoomIdTag;
using UserId = StrongId<UserIdTag>;
using RoomId = StrongId<RoomIdTag>;

// 零开销是要证明的，不是嘴上说的。
static_assert(sizeof(UserId) == sizeof(int64_t));
static_assert(std::is_trivially_copyable_v<UserId>);
static_assert(!std::is_convertible_v<int64_t, UserId>, "禁止裸整数隐式变 ID");
static_assert(std::is_constructible_v<UserId, int64_t>, "显式 UserId{x} 必须可用");
static_assert(!std::is_convertible_v<UserId, RoomId>, "禁止不同 ID 互转");
static_assert(!std::is_convertible_v<RoomId, UserId>, "禁止不同 ID 互转");
static_assert(!std::is_constructible_v<RoomId, UserId>, "禁止不同 ID 构造");
static_assert(!std::is_constructible_v<UserId, RoomId>, "禁止不同 ID 构造");

}  // namespace zvcast

template <typename Tag, typename Rep>
struct std::hash<zvcast::StrongId<Tag, Rep>> {
    size_t operator()(zvcast::StrongId<Tag, Rep> id) const noexcept {
        return std::hash<Rep>{}(id.value());
    }
};

// LOG_*("uid={}", user_id) 直接打底层数值。
template <typename Tag, typename Rep>
struct fmt::formatter<zvcast::StrongId<Tag, Rep>> : fmt::formatter<Rep> {
    template <typename FormatContext>
    auto format(zvcast::StrongId<Tag, Rep> id, FormatContext& ctx) const {
        return fmt::formatter<Rep>::format(id.value(), ctx);
    }
};
