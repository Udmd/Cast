#pragma once

// WebSocket 短票：Logic 签发、Comet 本地验签（HMAC-SHA256）。
// 格式：v1|{uid}|{exp_unix}|{nonce}.{hex(HMAC-SHA256(secret, payload))}
//   payload = v1|{uid}|{exp_unix}|{nonce}
//   nonce   = 128-bit 随机数（32 位小写 hex）
// 空密钥安全兜底：secret 为空时 IssueWsTicket / VerifyWsTicket 一律返回 false。

#include <cstdint>
#include <string>

namespace zvcast {

inline constexpr const char* kWsTicketVersion = "v1";
inline constexpr size_t kWsTicketNonceHexLen = 32;
inline constexpr size_t kWsTicketMacHexLen = 64;

// 解析/验签后的短票内容。
struct WsTicketClaims {
    int64_t user_id{0};
    int64_t expires_at{0};
    int64_t exp_unix{0};  // 与 expires_at 相同（兼容不同命名）
    std::string nonce;
};

// 当前 Unix 秒。
int64_t NowUnixSeconds();

// 签发短票（TTL 秒）。空密钥 / 非法 uid / 随机数失败时返回 false。
bool IssueWsTicket(const std::string& secret, int64_t user_id,
                   int64_t ttl_sec, std::string* ticket,
                   int64_t* expires_at = nullptr);

// 可注入 now_unix 的签发版本。
bool IssueWsTicket(const std::string& secret, int64_t user_id,
                   int64_t ttl_sec, int64_t now_unix, std::string* ticket,
                   int64_t* expires_at = nullptr);

// 指定绝对过期时间（Unix 秒）签发；测试与特殊场景用。
bool IssueWsTicketAt(const std::string& secret, int64_t user_id,
                     int64_t expires_at_unix, std::string* ticket,
                     std::string* nonce_out = nullptr);

// 验签：secret 为空、格式非法、签名不匹配、已过期均返回 false。
bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t now_unix, WsTicketClaims* claims);

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t now_unix, int64_t* user_id,
                    int64_t* expires_at = nullptr,
                    std::string* nonce = nullptr);

// 以当前时间验签。
bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    WsTicketClaims* claims);

inline bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                           WsTicketClaims* claims, int64_t now_unix) {
    return VerifyWsTicket(secret, ticket, now_unix, claims);
}

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t* user_id, int64_t* expires_at = nullptr,
                    std::string* nonce = nullptr);

}  // namespace zvcast
