#include "websocket_utils.h"

#include "json_util.h"

namespace zvcast {

bool ParseUpstreamMessage(const std::string& json_str,
                          UpstreamMessageMeta* meta) {
    if (!meta) return false;
    JsonDoc d;
    if (!JsonParse(json_str, &d) || !d.IsObject()) return false;

    UpstreamMessageMeta parsed;
    JsonGetString(d, "type", &parsed.type);
    JsonGetString(d, "client_msg_id", &parsed.client_msg_id);
    JsonGetInt64Loose(d, "to_user_id", &parsed.to_user_id);
    JsonGetString(d, "session_id", &parsed.session_id);
    JsonGetInt64Loose(d, "msg_seq", &parsed.msg_seq);
    JsonGetInt64Loose(d, "group_id", &parsed.group_id);
    JsonGetInt64Loose(d, "room_id", &parsed.room_id);
    if (parsed.room_id <= 0 && parsed.session_id.starts_with("room:")) {
        int64_t rid = 0;
        if (JsonParseInt64Text(parsed.session_id.substr(5), &rid) && rid > 0) {
            parsed.room_id = rid;
        }
    }

    if (parsed.type.empty() && parsed.to_user_id <= 0) return false;
    *meta = std::move(parsed);
    return true;
}

std::string MakeWsAckFrame(const std::string& client_msg_id,
                           const std::string& msg_id) {
    return JsonObj()
        .Str("client_msg_id", client_msg_id)
        .Str("type", "ack")
        .Str("msg_id", msg_id)
        .Dump();
}

std::string MakeWsErrorFrame(const std::string& client_msg_id,
                             const std::string& message, int code) {
    JsonObj o;
    o.Str("client_msg_id", client_msg_id)
        .Str("type", "error")
        .Str("message", message);
    if (code > 0) o.I64("code", code);
    return o.Dump();
}

}  // namespace zvcast
