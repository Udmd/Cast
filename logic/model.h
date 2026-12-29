#pragma once

#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "strong_id.h"

namespace zvcast {

struct User {
    int64_t id{0};              // 用户主键
    std::string account;        // 登录账号
    std::string name;           // 展示名
    std::string password_algo;  // 加密算法标识，如 pbkdf2_sha256
    int password_iterations{0}; // 迭代次数（全库统一配置写入）
    std::string password_salt;  // 每个用户唯一的 16 字节随机盐（hex）
    std::string password_hash;  // 派生哈希（hex）；旧行可能是 32 位 MD5 或组合串
    bool password_legacy_format{false};  // 旧组合串已拆解到字段，需回写分列
};

enum class SessionType {
    kSingle = 0,
    kGroup = 1,
    kRoom = 2,
};

// 会话 ID 约定（Redis / MySQL / Kafka 共用同一套字符串）：
//   单聊   single:{较小 uid}:{较大 uid}
inline constexpr std::string_view kSingleSessionPrefix = "single:";
inline constexpr std::string_view kGroupSessionPrefix = "group:";
inline constexpr std::string_view kRoomSessionPrefix = "room:";

inline bool StartsWithPrefix(const std::string& s, std::string_view prefix) {
    return s.size() >= prefix.size() &&
           s.compare(0, prefix.size(), prefix.data(), prefix.size()) == 0;
}

inline std::string MakeSingleSessionId(UserId user_a, UserId user_b) {
    if (user_a > user_b) std::swap(user_a, user_b);
    return fmt::format("{}{}:{}", kSingleSessionPrefix, user_a, user_b);
}

inline std::string MakeGroupSessionId(int64_t gid) {
    return fmt::format("{}{}", kGroupSessionPrefix, gid);
}

inline std::string MakeRoomSessionId(RoomId room) {
    return fmt::format("{}{}", kRoomSessionPrefix, room);
}


// 整段必须是正整数。from_chars 不分配、不抛异常、不认前导空格和尾随垃圾；
// 原来的 stoll 会把 "2x" 读成 2，还要 try/catch 兜底。
inline std::optional<int64_t> ParsePositiveId(std::string_view text) {
    int64_t value = 0;
    const char* end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, value);
    if (ec != std::errc{} || ptr != end || value <= 0) return std::nullopt;
    return value;
}

inline std::optional<RoomId> ParseRoomSessionId(std::string_view session_id) {
    if (!session_id.starts_with(kRoomSessionPrefix)) return std::nullopt;
    session_id.remove_prefix(kRoomSessionPrefix.size());
    const auto id = ParsePositiveId(session_id);
    if (!id) return std::nullopt;
    return RoomId{*id};
}

inline std::optional<int64_t> ParseGroupSessionId(std::string_view session_id) {
    if (!session_id.starts_with(kGroupSessionPrefix)) return std::nullopt;
    session_id.remove_prefix(kGroupSessionPrefix.size());
    return ParsePositiveId(session_id);
}

struct SinglePeers {
    UserId low;   // 较小 uid
    UserId high;  // 较大 uid
};

inline std::optional<SinglePeers> ParseSingleSessionPeers(
    std::string_view session_id) {
    if (!session_id.starts_with(kSingleSessionPrefix)) return std::nullopt;
    session_id.remove_prefix(kSingleSessionPrefix.size());
    const auto sep = session_id.find(':');
    if (sep == std::string_view::npos) return std::nullopt;
    const auto a = ParsePositiveId(session_id.substr(0, sep));
    const auto b = ParsePositiveId(session_id.substr(sep + 1));
    if (!a || !b) return std::nullopt;
    return SinglePeers{UserId{*a}, UserId{*b}};
}

struct Session {
    std::string id;  // 见上方会话 ID 约定
    SessionType type{SessionType::kSingle};
    int64_t user1_id{0};      // 单聊较小 uid；其它场景为 0
    int64_t user2_id{0};      // 单聊较大 uid
    int64_t room_id{0};       // 聊天室房间 id（type=2）
    int64_t last_msg_seq{0};  // MySQL 已落盘水位 persisted，不是 Redis issued
};

struct Message {
    std::string msg_id;         // 通常 session_id-msg_seq
    std::string session_id;
    int64_t msg_seq{0};         // 会话内游标（热路径由 Redis INCR 发放）
    int64_t sender_id{0};
    int64_t timestamp_ms{0};
    std::string msg_type;       // "text" / ...
    std::string content_json;   // 推送/落盘共用的 JSON 正文
    std::string client_msg_id;  // 客户端幂等键，可空
    bool recalled{false};       // 原消息已撤回：content_json 置空，只保留占位
};

struct UserSessionState {
    int64_t read_seq{0};  // 该用户在该会话上的已读游标
};

}  // namespace zvcast
