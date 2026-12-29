#pragma once

#include <cstdint>
#include <string>

namespace zvcast {

// 上行 JSON 里 Comet 要看的字段；完整 payload 仍原样交给 Logic。
struct UpstreamMessageMeta {
    std::string type;           // single_chat / recall / delete / ...
    int64_t to_user_id{0};      // 单聊对端
    std::string session_id;     // recall / delete / group 目标会话
    int64_t msg_seq{0};         // recall / delete 目标消息序号
    int64_t group_id{0};        // group_chat 群 id
    int64_t room_id{0};         // chatroom / chatroom_join / chatroom_leave 房间 id
    std::string client_msg_id;  // 客户端生成，ACK 原样带回供匹配
};

// 解析上行 JSON。整数可用字符串形式。至少包含 type 或 to_user_id 时返回 true。
bool ParseUpstreamMessage(const std::string& json, UpstreamMessageMeta* meta);

std::string MakeWsAckFrame(const std::string& client_msg_id,
                           const std::string& msg_id);
std::string MakeWsErrorFrame(const std::string& client_msg_id,
                             const std::string& message, int code = 0);

}  // namespace zvcast
