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
                             const std::string& message) {
    return JsonObj()
        .Str("client_msg_id", client_msg_id)
        .Str("type", "error")
        .Str("message", message)
        .Dump();
}

}  // namespace zvcast
