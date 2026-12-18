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
    out += "}";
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
    out += "}";
    return out;
}

inline std::string HotMessageToJson(const ChatMessage& msg) {
    return ChatMessageToHttpJson(msg);
}

}  // namespace zvcast
