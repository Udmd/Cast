#include "ip_utils.h"

#include <arpa/inet.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <string>
#include <vector>

namespace zvcast {
namespace {

std::string_view Trim(std::string_view s) {
    size_t b = 0;
    while (b < s.size() &&
           (s[b] == ' ' || s[b] == '\t' || s[b] == '\r' || s[b] == '\n')) {
        ++b;
    }
    size_t e = s.size();
    while (e > b &&
           (s[e - 1] == ' ' || s[e - 1] == '\t' || s[e - 1] == '\r' ||
            s[e - 1] == '\n')) {
        --e;
    }
    return s.substr(b, e - b);
}

struct ParsedIp {
    int family{0};  // AF_INET / AF_INET6
    unsigned char bytes[16]{};
    int bits{0};  // 前缀长度
};

bool ParseIpOrCidr(std::string_view text, ParsedIp* out) {
    if (!out) return false;
    const std::string_view trimmed = Trim(text);
    if (trimmed.empty()) return false;
    std::string_view ip_part = trimmed;
    int prefix = -1;
    const size_t slash = trimmed.find('/');
    if (slash != std::string_view::npos) {
        ip_part = Trim(trimmed.substr(0, slash));
        const std::string_view p = Trim(trimmed.substr(slash + 1));
        if (p.empty()) return false;
        int value = 0;
        for (char c : p) {
            if (!std::isdigit(static_cast<unsigned char>(c))) return false;
            value = value * 10 + (c - '0');
            if (value > 128) return false;
        }
        prefix = value;
    }
    const std::string ip(ip_part);
    ParsedIp parsed;
    if (inet_pton(AF_INET, ip.c_str(), parsed.bytes) == 1) {
        parsed.family = AF_INET;
        parsed.bits = prefix >= 0 ? prefix : 32;
        if (parsed.bits > 32) return false;
        *out = parsed;
        return true;
    }
    if (inet_pton(AF_INET6, ip.c_str(), parsed.bytes) == 1) {
        parsed.family = AF_INET6;
        parsed.bits = prefix >= 0 ? prefix : 128;
        if (parsed.bits > 128) return false;
        *out = parsed;
        return true;
    }
    return false;
}

bool IpMatchesPrefix(const ParsedIp& ip, const ParsedIp& network) {
    if (ip.family != network.family) return false;
    const int full_bytes = network.bits / 8;
    const int remain_bits = network.bits % 8;
    if (full_bytes > 0 &&
        std::memcmp(ip.bytes, network.bytes,
                    static_cast<size_t>(full_bytes)) != 0) {
        return false;
    }
    if (remain_bits > 0) {
        const unsigned char mask =
            static_cast<unsigned char>(0xff << (8 - remain_bits));
        if ((ip.bytes[full_bytes] & mask) !=
            (network.bytes[full_bytes] & mask)) {
            return false;
        }
    }
    return true;
}

std::string NormalizeEntry(std::string_view entry) {
    std::string_view s = Trim(entry);
    if (s.empty()) return {};
    // 兼容 "[ipv6]:port" 与 "ip:port" 形式的代理追加地址。
    if (s.front() == '[') {
        const size_t close = s.find(']');
        if (close == std::string_view::npos) return {};
        s = s.substr(1, close - 1);
    } else if (s.find(':') != std::string_view::npos &&
               s.find(':') == s.rfind(':')) {
        // 仅一个冒号：可能是 IPv4:port
        const size_t colon = s.find(':');
        bool all_digits = colon + 1 < s.size();
        for (size_t i = colon + 1; i < s.size() && all_digits; ++i) {
            if (!std::isdigit(static_cast<unsigned char>(s[i]))) {
                all_digits = false;
            }
        }
        if (all_digits) s = s.substr(0, colon);
    }
    ParsedIp parsed;
    if (!ParseIpOrCidr(s, &parsed)) return {};
    if (parsed.family == AF_INET) {
        char buf[INET_ADDRSTRLEN]{};
        if (!inet_ntop(AF_INET, parsed.bytes, buf, sizeof(buf))) return {};
        return std::string(buf);
    }
    char buf[INET6_ADDRSTRLEN]{};
    if (!inet_ntop(AF_INET6, parsed.bytes, buf, sizeof(buf))) return {};
    return std::string(buf);
}

}  // namespace

bool IsTrustedProxy(std::string_view ip, std::string_view trusted_proxies) {
    if (Trim(trusted_proxies).empty()) return false;
    ParsedIp target;
    if (!ParseIpOrCidr(ip, &target)) return false;
    size_t pos = 0;
    while (pos <= trusted_proxies.size()) {
        size_t end = trusted_proxies.find(',', pos);
        if (end == std::string_view::npos) end = trusted_proxies.size();
        ParsedIp network;
        if (ParseIpOrCidr(trusted_proxies.substr(pos, end - pos), &network)) {
            if (IpMatchesPrefix(target, network)) return true;
        }
        pos = end + 1;
    }
    return false;
}

std::string ResolveClientIp(std::string_view peer_ip,
                            std::string_view x_forwarded_for,
                            std::string_view trusted_proxies) {
    const std::string peer = NormalizeEntry(peer_ip);
    if (peer.empty()) return std::string(Trim(peer_ip));
    if (!IsTrustedProxy(peer, trusted_proxies)) return peer;
    if (Trim(x_forwarded_for).empty()) return peer;

    std::vector<std::string> hops;
    size_t pos = 0;
    while (pos <= x_forwarded_for.size()) {
        size_t end = x_forwarded_for.find(',', pos);
        if (end == std::string_view::npos) end = x_forwarded_for.size();
        const std::string hop =
            NormalizeEntry(x_forwarded_for.substr(pos, end - pos));
        if (!hop.empty()) hops.push_back(hop);
        pos = end + 1;
    }
    for (auto it = hops.rbegin(); it != hops.rend(); ++it) {
        if (!IsTrustedProxy(*it, trusted_proxies)) return *it;
    }
    return peer;
}

}  // namespace zvcast
