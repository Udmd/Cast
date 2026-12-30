// ZVCast - proto 枚举 与 外部字符串 的双向映射（header-only）
//
// 浏览器 WS/HTTP 的 JSON、MySQL 的 message.msg_type 列都用字符串，属于外部边界，
// 取值不能变。内部 proto 用强类型 enum。只在边界转换处使用本头文件。
#pragma once

#include <string>

#include "zvcast.pb.h"

namespace zvcast {

inline MsgType MsgTypeFromString(const std::string& s) {
    if (s == "text") return MSG_TYPE_TEXT;
    if (s == "system") return MSG_TYPE_SYSTEM;
    if (s == "recall") return MSG_TYPE_RECALL;
    if (s == "broadcast") return MSG_TYPE_BROADCAST;
    return MSG_TYPE_UNSPECIFIED;
}

inline const char* MsgTypeToString(MsgType v) {
    switch (v) {
        case MSG_TYPE_TEXT:
            return "text";
        case MSG_TYPE_SYSTEM:
            return "system";
        case MSG_TYPE_RECALL:
            return "recall";
        case MSG_TYPE_BROADCAST:
            return "broadcast";
        default:
            return "";
    }
}

}  // namespace zvcast
