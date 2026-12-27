#pragma once

// 消息发送幂等：指纹计算、owner 生成，以及 packed（完整 ChatMessage）编解码。
//
// 指纹把五个业务字段以 '\x1f' 分隔拼接后做 SHA-256：分隔符不可出现在
// 十进制整数里，但 content_json 是客户端任意字符串，必须用不可见控制字符
// 而不是逗号之类的可打印字符，避免 "a,b" + "c" 与 "a" + "b,c" 这类歧义。
//
// packed 是完整 ChatMessage 的 protobuf 序列化结果，存进 Redis 幂等记录：
//   PREPARED 重试时直接复用原 msg_seq / content / timestamp 重投 Kafka；
//   DONE 重试时直接回放原 ACK，并补写一次热窗口。

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <random>
#include <string>
#include <thread>
#include <utility>

#include <openssl/evp.h>

#include "zvcast.pb.h"

namespace zvcast {

inline std::string ComputeMsgFingerprint(int64_t from_user_id, int scene,
                                         int64_t to_user_id, int64_t room_id,
                                         const std::string& content_json) {
    std::string joined;
    joined.reserve(content_json.size() + 64);
    joined += std::to_string(from_user_id);
    joined.push_back('\x1f');
    joined += std::to_string(scene);
    joined.push_back('\x1f');
    joined += std::to_string(to_user_id);
    joined.push_back('\x1f');
    joined += std::to_string(room_id);
    joined.push_back('\x1f');
    joined += content_json;

    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_len = 0;
    if (EVP_Digest(joined.data(), joined.size(), digest, &digest_len,
                   EVP_sha256(), nullptr) != 1) {
        return {};
    }
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(static_cast<size_t>(digest_len) * 2);
    for (unsigned int i = 0; i < digest_len; ++i) {
        out.push_back(kHex[digest[i] >> 4]);
        out.push_back(kHex[digest[i] & 0x0f]);
    }
    return out;
}

// 每次请求唯一的 owner：时间戳 + 线程本地随机数。
inline std::string MakeIdempOwner() {
    static thread_local std::mt19937_64 rng([] {
        std::random_device rd;
        const uint64_t t = static_cast<uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count());
        const uint64_t h = static_cast<uint64_t>(
            std::hash<std::thread::id>{}(std::this_thread::get_id()));
        uint64_t seed =
            (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
        seed ^= t ^ (h * 0x9e3779b97f4a7c15ULL);
        return seed;
    }());
    const int64_t now_ns = static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    const uint64_t rand_val = rng();
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%lld-%016llx", static_cast<long long>(now_ns),
                  static_cast<unsigned long long>(rand_val));
    return std::string(buf);
}

inline std::string MakeIdempKey(int64_t user_id,
                                const std::string& client_msg_id) {
    return "idemp:{" + std::to_string(user_id) + "}:" + client_msg_id;
}

// 把完整 ChatMessage 序列化为 packed（失败返回空串）。
inline std::string PackFullIdempotency(const ChatMessage& msg) {
    std::string packed;
    if (!msg.SerializeToString(&packed)) return {};
    return packed;
}

// 反序列化 packed；空串 / 损坏数据返回 false，不修改 *out。
inline bool UnpackFullIdempotency(const std::string& packed,
                                  ChatMessage* out) {
    if (!out || packed.empty()) return false;
    ChatMessage tmp;
    if (!tmp.ParseFromString(packed)) return false;
    *out = std::move(tmp);
    return true;
}

inline bool UnpackFullIdempotency(const std::string& packed,
                                  ChatMessage& out) {
    return UnpackFullIdempotency(packed, &out);
}

}  // namespace zvcast
