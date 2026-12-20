#pragma once

// 热窗口里单条消息的序列化格式 = HTTP /api/sync、/api/session/history 的
// Message JSON（content 直接内嵌推送帧原文，不再二次转义）。
// Logic 发送成功后写入 Redis，读路径把它与 MySQL 结果按 msg_seq 合并去重。
#include <string>

#include "json_util.h"
#include "model.h"
#include "proto_enums.h"
#include "zvcast.pb.h"

namespace zvcast {

inline std::string JsonQuoted(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 2);
    out.push_back('"');
    out.append(JsonEscape(s));
    out.push_back('"');
    return out;
}

// content_json 通常是合法 JSON 对象（推送帧）；直接内嵌避免 parse + 再序列化。
// 非法/非对象时退回 JSON 字符串。热窗口按行存储，顺带压掉原始换行/制表符。
inline std::string EmbeddedContent(std::string_view content_json) {
    size_t b = 0;
    while (b < content_json.size() &&
           (content_json[b] == ' ' || content_json[b] == '\r' ||
            content_json[b] == '\n' || content_json[b] == '\t')) {
        ++b;
    }
    if (b < content_json.size() &&
        (content_json[b] == '{' || content_json[b] == '[')) {
        if (content_json.find_first_of("\r\n\t") == std::string_view::npos) {
            return std::string(content_json);
        }
        JsonDoc d;
        if (JsonParse(std::string(content_json), &d)) {
            return d.Dump();  // 紧凑序列化，去掉换行
        }
    }
    return JsonQuoted(content_json);
}

inline std::string ChatMessageToHttpJson(const ChatMessage& msg) {
    std::string out;
    out.reserve(msg.content_json().size() + 160);
    out += "{\"msg_id\":";
    out += JsonQuoted(msg.msg_id());
    out += ",\"client_msg_id\":";
    out += JsonQuoted(msg.client_msg_id());
    out += ",\"msg_seq\":";
    out += std::to_string(msg.msg_seq());
    out += ",\"sender_id\":";
    out += std::to_string(msg.sender_id());
    out += ",\"timestamp_ms\":";
    out += std::to_string(msg.timestamp_ms());
    out += ",\"msg_type\":";
    out += JsonQuoted(MsgTypeToString(msg.msg_type()));
    out += ",\"content\":";
    out += EmbeddedContent(msg.content_json());
    out += ",\"recalled\":false}";
    return out;
}

inline std::string MessageToHttpJson(const Message& m) {
    std::string out;
    out.reserve(m.content_json.size() + 160);
    out += "{\"msg_id\":";
    out += JsonQuoted(m.msg_id);
    out += ",\"client_msg_id\":";
    out += JsonQuoted(m.client_msg_id);
    out += ",\"msg_seq\":";
    out += std::to_string(m.msg_seq);
    out += ",\"sender_id\":";
    out += std::to_string(m.sender_id);
    out += ",\"timestamp_ms\":";
    out += std::to_string(m.timestamp_ms);
    out += ",\"msg_type\":";
    out += JsonQuoted(m.msg_type);
    out += ",\"content\":";
    out += EmbeddedContent(m.content_json);
    out += m.recalled ? ",\"recalled\":true}" : ",\"recalled\":false}";
    return out;
}

inline std::string HotMessageToJson(const ChatMessage& msg) {
    return ChatMessageToHttpJson(msg);
}

// 解析热窗口/HTTP Message JSON 的元数据（召回校验与热窗口替换用）。
// content 不还原为 content_json（调用方不需要原文）。
inline bool HttpMessageJsonToMessage(const std::string& json, Message* out) {
    if (!out) return false;
    JsonDoc d;
    if (!JsonParse(json, &d) || !d.IsObject()) return false;
    Message m;
    JsonGetString(d, "msg_id", &m.msg_id);
    JsonGetString(d, "session_id", &m.session_id);
    JsonGetInt64(d, "msg_seq", &m.msg_seq);
    JsonGetInt64(d, "sender_id", &m.sender_id);
    JsonGetInt64(d, "timestamp_ms", &m.timestamp_ms);
    JsonGetString(d, "msg_type", &m.msg_type);
    JsonGetString(d, "client_msg_id", &m.client_msg_id);
    const JsonVal recalled = d.Get("recalled");
    if (recalled.IsBool()) m.recalled = recalled.Dump() == "true";
    if (m.msg_seq <= 0) return false;
    if (m.msg_id.empty() && !m.session_id.empty()) {
        m.msg_id = fmt::format("{}-{}", m.session_id, m.msg_seq);
    }
    if (m.msg_type.empty()) m.msg_type = "text";
    *out = std::move(m);
    return true;
}

// 撤回控制消息的 content_json。注意顶层 msg_seq 引用的是“被撤回的原消息”
// （msg_seq/recall_msg_seq/target_msg_seq 等别名），控制消息自己的新序号在
// new_msg_seq / control_msg_seq，外层 ChatMessage.msg_seq 仍是新序号。
inline std::string BuildRecallContentJson(const std::string& session_id,
                                          const std::string& recall_msg_id,
                                          int64_t control_seq,
                                          int64_t target_seq,
                                          int64_t sender_id, int64_t peer_id,
                                          int64_t now_ms) {
    JsonObj o;
    o.Str("type", "recall")
        .Str("session_id", session_id)
        .Str("msg_id", recall_msg_id)
        .I64("msg_seq", target_seq)
        .I64("recall_msg_seq", target_seq)
        .I64("target_msg_seq", target_seq)
        .I64("recalled_msg_seq", target_seq)
        .I64("ref_msg_seq", target_seq)
        .I64("new_msg_seq", control_seq)
        .I64("control_msg_seq", control_seq)
        .Str("msg_type", "recall")
        .I64("from_user_id", sender_id)
        .I64("sender_id", sender_id)
        .I64("to_user_id", peer_id)
        .I64("create_time", now_ms)
        .I64("timestamp_ms", now_ms);
    JsonVal inner = JsonVal::Object();
    JsonPutI64(&inner, "msg_seq", target_seq);
    JsonPutI64(&inner, "recall_msg_seq", target_seq);
    JsonPutI64(&inner, "target_msg_seq", target_seq);
    JsonPutVal(&o.Raw(), "content", std::move(inner));
    return o.Dump();
}

}  // namespace zvcast
