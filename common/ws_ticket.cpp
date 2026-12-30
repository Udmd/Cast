#include "ws_ticket.h"

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>

#include <charconv>
#include <chrono>
#include <string>
#include <string_view>
#include <vector>

namespace zvcast {
namespace {

constexpr size_t kNonceBytes = 16;  // 128-bit
constexpr size_t kMacBytes = 32;    // HMAC-SHA256

std::string HexEncode(const unsigned char* data, size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(len * 2);
    for (size_t i = 0; i < len; ++i) {
        out.push_back(kHex[data[i] >> 4]);
        out.push_back(kHex[data[i] & 0x0f]);
    }
    return out;
}

int HexNibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

bool IsLowerHex(std::string_view s, size_t expected_len) {
    if (s.size() != expected_len) return false;
    for (char c : s) {
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return false;
    }
    return true;
}

bool HexDecode(std::string_view hex, std::vector<unsigned char>* out) {
    if (!out || (hex.size() % 2) != 0) return false;
    out->clear();
    out->reserve(hex.size() / 2);
    for (size_t i = 0; i < hex.size(); i += 2) {
        const int hi = HexNibble(hex[i]);
        const int lo = HexNibble(hex[i + 1]);
        if (hi < 0 || lo < 0) return false;
        out->push_back(static_cast<unsigned char>((hi << 4) | lo));
    }
    return true;
}

bool ComputeHmacSha256(std::string_view secret, std::string_view payload,
                       std::string* mac_hex) {
    if (!mac_hex || secret.empty()) return false;
    mac_hex->resize(kMacBytes * 2);
    unsigned int mac_len = 0;
    unsigned char mac[EVP_MAX_MD_SIZE];
    if (!HMAC(EVP_sha256(), secret.data(), static_cast<int>(secret.size()),
              reinterpret_cast<const unsigned char*>(payload.data()),
              payload.size(), mac, &mac_len)) {
        mac_hex->clear();
        return false;
    }
    if (mac_len != kMacBytes) {
        mac_hex->clear();
        return false;
    }
    *mac_hex = HexEncode(mac, kMacBytes);
    return true;
}

bool ParseInt64Strict(std::string_view text, int64_t* out) {
    if (!out || text.empty()) return false;
    int64_t value = 0;
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) return false;
    *out = value;
    return true;
}

}  // namespace

int64_t NowUnixSeconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

bool IssueWsTicketAt(const std::string& secret, int64_t user_id,
                     int64_t expires_at_unix, std::string* ticket,
                     std::string* nonce_out) {
    if (ticket) ticket->clear();
    if (nonce_out) nonce_out->clear();
    if (secret.empty() || !ticket || user_id <= 0) return false;

    unsigned char nonce_bytes[kNonceBytes];
    if (RAND_bytes(nonce_bytes, static_cast<int>(sizeof(nonce_bytes))) != 1) {
        return false;
    }
    const std::string nonce = HexEncode(nonce_bytes, sizeof(nonce_bytes));
    const std::string body = std::string(kWsTicketVersion) + "|" +
                             std::to_string(user_id) + "|" +
                             std::to_string(expires_at_unix) + "|" + nonce;
    std::string mac_hex;
    if (!ComputeHmacSha256(secret, body, &mac_hex)) return false;

    *ticket = body + "." + mac_hex;
    if (nonce_out) *nonce_out = nonce;
    return true;
}

bool IssueWsTicket(const std::string& secret, int64_t user_id,
                   int64_t ttl_sec, std::string* ticket,
                   int64_t* expires_at) {
    const int64_t now = NowUnixSeconds();
    const bool ok =
        IssueWsTicket(secret, user_id, ttl_sec, now, ticket, expires_at);
    return ok;
}

bool IssueWsTicket(const std::string& secret, int64_t user_id,
                   int64_t ttl_sec, int64_t now_unix, std::string* ticket,
                   int64_t* expires_at) {
    if (ticket) ticket->clear();
    if (expires_at) *expires_at = 0;
    if (secret.empty() || !ticket || user_id <= 0) return false;
    const int64_t exp = now_unix + ttl_sec;
    std::string out;
    if (!IssueWsTicketAt(secret, user_id, exp, &out, nullptr)) return false;
    *ticket = std::move(out);
    if (expires_at) *expires_at = exp;
    return true;
}

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t now_unix, WsTicketClaims* claims) {
    if (!claims) return false;
    *claims = WsTicketClaims{};
    if (secret.empty() || ticket.empty()) return false;

    const size_t dot = ticket.find('.');
    if (dot == std::string::npos) return false;
    // 只允许一个分隔点。
    if (ticket.find('.', dot + 1) != std::string::npos) return false;

    const std::string body = ticket.substr(0, dot);
    const std::string mac_hex = ticket.substr(dot + 1);

    // body = v1|uid|exp|nonce
    const size_t p1 = body.find('|');
    if (p1 == std::string::npos) return false;
    const size_t p2 = body.find('|', p1 + 1);
    if (p2 == std::string::npos) return false;
    const size_t p3 = body.find('|', p2 + 1);
    if (p3 == std::string::npos) return false;
    if (body.find('|', p3 + 1) != std::string::npos) return false;

    const std::string_view ver(body.data(), p1);
    if (ver != kWsTicketVersion) return false;
    const std::string_view uid_s(body.data() + p1 + 1, p2 - p1 - 1);
    const std::string_view exp_s(body.data() + p2 + 1, p3 - p2 - 1);
    const std::string_view nonce_s(body.data() + p3 + 1,
                                   body.size() - p3 - 1);
    int64_t uid = 0;
    int64_t exp = 0;
    if (!ParseInt64Strict(uid_s, &uid) || uid <= 0) return false;
    if (!ParseInt64Strict(exp_s, &exp) || exp <= 0) return false;
    if (!IsLowerHex(nonce_s, kWsTicketNonceHexLen)) return false;
    if (!IsLowerHex(mac_hex, kWsTicketMacHexLen)) return false;

    std::string expected_hex;
    if (!ComputeHmacSha256(secret, body, &expected_hex)) return false;
    std::vector<unsigned char> expected;
    std::vector<unsigned char> actual;
    if (!HexDecode(expected_hex, &expected) ||
        !HexDecode(mac_hex, &actual)) {
        return false;
    }
    if (expected.size() != kMacBytes || actual.size() != kMacBytes) return false;
    if (CRYPTO_memcmp(expected.data(), actual.data(), kMacBytes) != 0) {
        return false;
    }
    if (now_unix >= exp) return false;

    claims->user_id = uid;
    claims->expires_at = exp;
    claims->exp_unix = exp;
    claims->nonce.assign(nonce_s.data(), nonce_s.size());
    return true;
}

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t now_unix, int64_t* user_id,
                    int64_t* expires_at, std::string* nonce) {
    WsTicketClaims claims;
    if (!VerifyWsTicket(secret, ticket, now_unix, &claims)) return false;
    if (user_id) *user_id = claims.user_id;
    if (expires_at) *expires_at = claims.expires_at;
    if (nonce) *nonce = claims.nonce;
    return true;
}

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    WsTicketClaims* claims) {
    return VerifyWsTicket(secret, ticket, NowUnixSeconds(), claims);
}

bool VerifyWsTicket(const std::string& secret, const std::string& ticket,
                    int64_t* user_id, int64_t* expires_at,
                    std::string* nonce) {
    WsTicketClaims claims;
    if (!VerifyWsTicket(secret, ticket, NowUnixSeconds(), &claims)) return false;
    if (user_id) *user_id = claims.user_id;
    if (expires_at) *expires_at = claims.expires_at;
    if (nonce) *nonce = claims.nonce;
    return true;
}

}  // namespace zvcast
