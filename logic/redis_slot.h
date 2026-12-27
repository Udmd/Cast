#pragma once

// Redis Cluster 槽位计算（CRC16-CCITT/XMODEM）与 `{hash tag}` 解析。
// 规则：key 中第一个 '{' 与其后第一个 '}' 之间非空子串参与哈希；
// 没有合法 hash tag 时对整个 key 计算。多 key Lua 必须共享同一个 hash tag。

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace zvcast {

inline constexpr uint16_t kRedisClusterSlots = 16384;

inline uint16_t RedisCrc16(const char* data, size_t len) {
    uint16_t crc = 0;
    for (size_t i = 0; i < len; ++i) {
        crc ^= static_cast<uint16_t>(static_cast<unsigned char>(data[i])) << 8;
        for (int bit = 0; bit < 8; ++bit) {
            if (crc & 0x8000) {
                crc = static_cast<uint16_t>((crc << 1) ^ 0x1021);
            } else {
                crc = static_cast<uint16_t>(crc << 1);
            }
        }
    }
    return crc;
}

inline std::string_view RedisHashTag(std::string_view key) {
    const size_t open = key.find('{');
    if (open == std::string_view::npos) return key;
    const size_t close = key.find('}', open + 1);
    if (close == std::string_view::npos || close == open + 1) return key;
    return key.substr(open + 1, close - open - 1);
}

inline uint16_t RedisKeySlot(std::string_view key) {
    const std::string_view tag = RedisHashTag(key);
    return static_cast<uint16_t>(RedisCrc16(tag.data(), tag.size()) &
                                 (kRedisClusterSlots - 1));
}

}  // namespace zvcast
