#include "model.h"
#include "result.h"
#include "strong_id.h"

#include <cstdint>
#include <string>
#include <type_traits>
#include <unordered_set>
#include <variant>

#include <gtest/gtest.h>

using namespace zvcast;

// ---- 编译期：误用写不出来 ----
// 这些断言不跑也生效：谁把签名改回 int64_t，unit_tests 直接编译失败。

// 正确写法可调用。
static_assert(std::is_invocable_v<decltype(&MakeSingleSessionId), UserId, UserId>);
// 裸整数：编译不过，必须写明 UserId{x}。
static_assert(!std::is_invocable_v<decltype(&MakeSingleSessionId), int64_t, int64_t>);
// 不同 ID 不能互相顶替（v0.4 加回聊天室时 RoomId 就靠这一条）。
static_assert(!std::is_invocable_v<decltype(&MakeSingleSessionId), RoomId, UserId>);

// ---- 运行时 ----

TEST(StrongId, ComparesAndHashesLikeUnderlying) {
    EXPECT_LT(UserId{1}, UserId{2});
    EXPECT_EQ(UserId{7}, UserId{7});
    EXPECT_FALSE(UserId{}.valid());
    EXPECT_TRUE(RoomId{1001}.valid());

    std::unordered_set<UserId> seen{UserId{1}, UserId{2}, UserId{1}};
    EXPECT_EQ(seen.size(), 2u);
    EXPECT_EQ(fmt::format("uid={} room={}", UserId{42}, RoomId{1001}),
              "uid=42 room=1001");
}

TEST(SessionId, SingleIsOrderIndependentAndParsesBack) {
    EXPECT_EQ(MakeSingleSessionId(UserId{9}, UserId{3}), "single:3:9");
    EXPECT_EQ(MakeSingleSessionId(UserId{3}, UserId{9}), "single:3:9");
    const auto peers = ParseSingleSessionPeers("single:3:9");
    ASSERT_TRUE(peers);
    EXPECT_EQ(peers->low, UserId{3});
    EXPECT_EQ(peers->high, UserId{9});
    EXPECT_FALSE(ParseSingleSessionPeers("single:3:9x"));
    EXPECT_FALSE(ParseSingleSessionPeers("room:3"));
    EXPECT_FALSE(ParseSingleSessionPeers("single:0:9"));
}

TEST(Result, CarriesValueOrError) {
    auto half = [](int v) -> Result<int> {
        if (v % 2 != 0) return Error{400, "odd"};
        return v / 2;
    };
    const auto ok = half(8);
    ASSERT_TRUE(ok);
    EXPECT_EQ(ok.value(), 4);

    const auto bad = half(3);
    ASSERT_FALSE(bad);
    EXPECT_EQ(bad.error().code, 400);
    EXPECT_EQ(bad.error().message, "odd");
}

TEST(Result, VisitOverloadedPicksAlternative) {
    const std::variant<int, std::string> v = std::string("x");
    const std::string got = std::visit(
        Overloaded{
            [](int) { return std::string("int"); },
            [](const std::string& s) { return s; },
        },
        v);
    EXPECT_EQ(got, "x");
}
