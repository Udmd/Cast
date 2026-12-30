#include "discovery/registry.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include <unistd.h>

namespace zvcast::discovery {
namespace {

std::string Trim(std::string s) {
    const auto b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos) return {};
    const auto e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

}  // namespace

std::string NormalizeNamingPrefix(const std::string& prefix) {
    std::string p = Trim(prefix);
    if (p.empty()) return kDefaultNamingPrefix;
    if (p.front() != '/') p.insert(p.begin(), '/');
    while (p.size() > 1 && p.back() == '/') p.pop_back();
    return p;
}

std::string NamingServicePrefix(const std::string& prefix,
                                const std::string& service) {
    std::string base = NormalizeNamingPrefix(prefix);
    std::string svc = Trim(service);
    while (!svc.empty() && svc.front() == '/') svc.erase(svc.begin());
    while (!svc.empty() && svc.back() == '/') svc.pop_back();
    if (base == "/") return "/" + svc + "/";
    return base + "/" + svc + "/";
}

std::string NamingKey(const std::string& prefix, const std::string& service,
                      const std::string& id) {
    std::string i = Trim(id);
    while (!i.empty() && i.front() == '/') i.erase(i.begin());
    return NamingServicePrefix(prefix, service) + i;
}

std::string EncodeInstanceValue(const std::string& owner,
                                const std::string& addr) {
    // 文档契约：v2\n<owner>\n<addr>
    return "v2\n" + owner + "\n" + addr;
}

bool DecodeInstanceValue(const std::string& raw, std::string* owner,
                         std::string* addr) {
    if (owner) owner->clear();
    if (addr) addr->clear();
    if (raw.empty()) return false;
    if (raw.rfind("v2\n", 0) == 0) {
        const size_t p1 = 3;  // owner 起点
        const size_t p2 = raw.find('\n', p1);
        if (p2 == std::string::npos) return false;
        std::string ow = Trim(raw.substr(p1, p2 - p1));
        std::string ad = Trim(raw.substr(p2 + 1));
        // 只取第三行（容忍尾部换行/额外字段）。
        const size_t eol = ad.find('\n');
        if (eol != std::string::npos) ad.resize(eol);
        ad = Trim(ad);
        if (ad.empty()) return false;
        if (owner) *owner = ow;
        if (addr) *addr = ad;
        return true;
    }
    // 兼容旧格式：整段就是 addr。
    std::string ad = Trim(raw);
    if (ad.empty() || ad.find('\n') != std::string::npos) return false;
    if (addr) *addr = ad;
    return true;
}

std::string MakeInstanceId() {
    char host[256] = {0};
    if (gethostname(host, sizeof(host) - 1) != 0 || host[0] == '\0') {
        std::snprintf(host, sizeof(host), "host");
    }
    static std::mt19937_64 rng(std::random_device{}());
    const auto now = std::chrono::duration_cast<std::chrono::microseconds>(
                         std::chrono::steady_clock::now().time_since_epoch())
                         .count();
    const uint64_t r = static_cast<uint64_t>(rng());
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%llx",
                  static_cast<unsigned long long>(r));
    return std::string(host) + "-" + std::to_string(static_cast<long>(getpid())) +
           "-" + std::to_string(now) + "-" + buf;
}

std::vector<std::string> SplitEndpoints(const std::string& endpoints) {
    std::vector<std::string> out;
    size_t pos = 0;
    while (pos <= endpoints.size()) {
        size_t comma = endpoints.find(',', pos);
        std::string item = Trim(endpoints.substr(
            pos, comma == std::string::npos ? std::string::npos : comma - pos));
        if (!item.empty()) {
            if (item.find("://") == std::string::npos) {
                item = "http://" + item;
            }
            // 去掉尾部 '/'
            while (item.size() > 8 && item.back() == '/') item.pop_back();
            if (std::find(out.begin(), out.end(), item) == out.end()) {
                out.push_back(std::move(item));
            }
        }
        if (comma == std::string::npos) break;
        pos = comma + 1;
    }
    return out;
}

// CreateRegistry / CreateRegistryFromConfig 定义在 etcd_registry.cpp，
// 避免 registry.cpp 依赖 etcd 实现细节。

}  // namespace zvcast::discovery
