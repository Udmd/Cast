#include "discovery/etcd_registry.h"

#include "config.h"
#include "json_util.h"
#include "logging.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace zvcast::discovery {
namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

std::string Base64Encode(const std::string& in) {
    static const char* kTable =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((in.size() + 2) / 3) * 4);
    size_t i = 0;
    while (i + 2 < in.size()) {
        const unsigned int v =
            (static_cast<unsigned char>(in[i]) << 16) |
            (static_cast<unsigned char>(in[i + 1]) << 8) |
            static_cast<unsigned char>(in[i + 2]);
        out.push_back(kTable[(v >> 18) & 63]);
        out.push_back(kTable[(v >> 12) & 63]);
        out.push_back(kTable[(v >> 6) & 63]);
        out.push_back(kTable[v & 63]);
        i += 3;
    }
    if (i + 1 == in.size()) {
        const unsigned int v = static_cast<unsigned char>(in[i]) << 16;
        out.push_back(kTable[(v >> 18) & 63]);
        out.push_back(kTable[(v >> 12) & 63]);
        out.push_back('=');
        out.push_back('=');
    } else if (i + 2 == in.size()) {
        const unsigned int v = (static_cast<unsigned char>(in[i]) << 16) |
                               (static_cast<unsigned char>(in[i + 1]) << 8);
        out.push_back(kTable[(v >> 18) & 63]);
        out.push_back(kTable[(v >> 12) & 63]);
        out.push_back(kTable[(v >> 6) & 63]);
        out.push_back('=');
    }
    return out;
}

bool Base64Decode(const std::string& in, std::string* out) {
    if (!out) return false;
    out->clear();
    int table[256];
    std::fill(std::begin(table), std::end(table), -1);
    const char* chars =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (int i = 0; i < 64; ++i) {
        table[static_cast<unsigned char>(chars[i])] = i;
    }
    int val = 0;
    int bits = -8;
    for (unsigned char c : in) {
        if (c == '=') break;
        if (c == '\r' || c == '\n' || c == ' ' || c == '\t') continue;
        const int d = table[c];
        if (d < 0) return false;
        val = (val << 6) + d;
        bits += 6;
        if (bits >= 0) {
            out->push_back(static_cast<char>((val >> bits) & 0xFF));
            bits -= 8;
        }
    }
    return true;
}

// etcd prefix range_end：prefix 最后一个非 0xff 字节 +1，截断其后。
std::string PrefixRangeEnd(const std::string& prefix) {
    if (prefix.empty()) return std::string("\0", 1);
    std::string end = prefix;
    for (int i = static_cast<int>(end.size()) - 1; i >= 0; --i) {
        const unsigned char c = static_cast<unsigned char>(end[i]);
        if (c < 0xFF) {
            end.resize(static_cast<size_t>(i) + 1);
            end[i] = static_cast<char>(c + 1);
            return end;
        }
    }
    return std::string("\0", 1);
}

struct ParsedEndpoint {
    std::string host;
    std::string port;
    std::string host_header;
};

bool ParseEndpoint(const std::string& url, ParsedEndpoint* out) {
    if (!out) return false;
    const std::string http = "http://";
    if (url.rfind(http, 0) != 0) return false;  // 仅支持明文 http
    std::string rest = url.substr(http.size());
    // 忽略路径部分（etcd gateway 无 base path）。
    const size_t slash = rest.find('/');
    if (slash != std::string::npos) rest.resize(slash);
    if (rest.empty()) return false;
    std::string host;
    std::string port;
    if (rest.front() == '[') {
        const size_t close = rest.find(']');
        if (close == std::string::npos) return false;
        host = rest.substr(1, close - 1);
        if (close + 1 < rest.size() && rest[close + 1] == ':') {
            port = rest.substr(close + 2);
        }
    } else {
        const size_t colon = rest.rfind(':');
        if (colon == std::string::npos) {
            host = rest;
        } else {
            host = rest.substr(0, colon);
            port = rest.substr(colon + 1);
        }
    }
    if (host.empty()) return false;
    if (port.empty()) port = "80";
    out->host = host;
    out->port = port;
    out->host_header = host + ":" + port;
    return true;
}

int WaitFd(int fd, short events, int64_t deadline_ms) {
    while (true) {
        const int64_t remain = deadline_ms - NowMs();
        if (remain <= 0) return 0;
        struct pollfd pfd {};
        pfd.fd = fd;
        pfd.events = events;
        const int rc = ::poll(&pfd, 1, static_cast<int>(remain));
        if (rc > 0) return pfd.revents;
        if (rc == 0) return 0;
        if (errno == EINTR) continue;
        return -1;
    }
}

int TcpConnect(const ParsedEndpoint& ep, int64_t deadline_ms) {
    struct addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* res = nullptr;
    if (::getaddrinfo(ep.host.c_str(), ep.port.c_str(), &hints, &res) != 0) {
        return -1;
    }
    int fd = -1;
    for (struct addrinfo* ai = res; ai; ai = ai->ai_next) {
        const int s = ::socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC,
                               ai->ai_protocol);
        if (s < 0) continue;
        const int flags = ::fcntl(s, F_GETFL, 0);
        if (flags >= 0) ::fcntl(s, F_SETFL, flags | O_NONBLOCK);
        int rc = ::connect(s, ai->ai_addr, ai->ai_addrlen);
        if (rc == 0) {
            fd = s;
            break;
        }
        if (errno == EINPROGRESS) {
            const int ev = WaitFd(s, POLLOUT, deadline_ms);
            if (ev > 0) {
                int err = 0;
                socklen_t len = sizeof(err);
                if (::getsockopt(s, SOL_SOCKET, SO_ERROR, &err, &len) == 0 &&
                    err == 0) {
                    fd = s;
                    break;
                }
            }
        }
        ::close(s);
    }
    ::freeaddrinfo(res);
    return fd;
}

bool SendAll(int fd, const std::string& data, int64_t deadline_ms) {
    size_t off = 0;
    while (off < data.size()) {
        const int ev = WaitFd(fd, POLLOUT, deadline_ms);
        if (ev <= 0) return false;
        const ssize_t n = ::send(fd, data.data() + off, data.size() - off,
                                 MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            off += static_cast<size_t>(n);
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK ||
                             errno == EINTR)) {
            continue;
        } else {
            return false;
        }
    }
    return true;
}

bool RecvAll(int fd, std::string* out, int64_t deadline_ms) {
    if (!out) return false;
    out->clear();
    char buf[8192];
    while (true) {
        const int ev = WaitFd(fd, POLLIN, deadline_ms);
        if (ev <= 0) return false;
        const ssize_t n = ::recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n > 0) {
            out->append(buf, static_cast<size_t>(n));
            if (out->size() > 16 * 1024 * 1024) return false;
        } else if (n == 0) {
            return true;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK ||
                   errno == EINTR) {
            continue;
        } else {
            return false;
        }
    }
}

std::string DecodeChunked(const std::string& body) {
    std::string out;
    size_t pos = 0;
    while (pos < body.size()) {
        const size_t eol = body.find("\r\n", pos);
        if (eol == std::string::npos) break;
        std::string size_str = body.substr(pos, eol - pos);
        const size_t semi = size_str.find(';');
        if (semi != std::string::npos) size_str.resize(semi);
        char* endp = nullptr;
        const unsigned long sz = std::strtoul(size_str.c_str(), &endp, 16);
        if (sz == 0) break;
        pos = eol + 2;
        if (pos + sz > body.size()) {
            out.append(body, pos, body.size() - pos);
            break;
        }
        out.append(body, pos, sz);
        pos += sz;
        if (pos + 2 <= body.size() && body.compare(pos, 2, "\r\n") == 0) {
            pos += 2;
        }
    }
    return out;
}

struct RawHttpResponse {
    bool transport_ok{false};
    int status{0};
    std::string body;
    std::string error;
};

RawHttpResponse PostToEndpoint(const ParsedEndpoint& ep,
                               const std::string& path,
                               const std::string& body, int timeout_ms) {
    RawHttpResponse resp;
    const int64_t deadline = NowMs() + std::max(1, timeout_ms);
    const int fd = TcpConnect(ep, deadline);
    if (fd < 0) {
        resp.error = "connect failed";
        return resp;
    }
    std::string req;
    req.reserve(256 + body.size());
    req += "POST ";
    req += path;
    req += " HTTP/1.1\r\nHost: ";
    req += ep.host_header;
    req += "\r\nContent-Type: application/json\r\nAccept: application/json\r\n"
           "Content-Length: ";
    req += std::to_string(body.size());
    req += "\r\nConnection: close\r\n\r\n";
    req += body;
    if (!SendAll(fd, req, deadline)) {
        resp.error = "send failed";
        ::close(fd);
        return resp;
    }
    std::string raw;
    if (!RecvAll(fd, &raw, deadline)) {
        resp.error = "recv failed/timeout";
        ::close(fd);
        return resp;
    }
    ::close(fd);

    const size_t hdr_end = raw.find("\r\n\r\n");
    if (hdr_end == std::string::npos) {
        resp.error = "malformed http response";
        return resp;
    }
    const std::string headers = raw.substr(0, hdr_end);
    std::string payload = raw.substr(hdr_end + 4);
    int status = 0;
    const size_t sp1 = headers.find(' ');
    if (sp1 != std::string::npos) {
        status = std::atoi(headers.c_str() + sp1 + 1);
    }
    std::string lower_headers;
    lower_headers.reserve(headers.size());
    for (char c : headers) {
        lower_headers.push_back(static_cast<char>(
            std::tolower(static_cast<unsigned char>(c))));
    }
    const bool chunked =
        lower_headers.find("\r\ntransfer-encoding: chunked") !=
        std::string::npos;
    if (chunked) {
        payload = DecodeChunked(payload);
    } else {
        const size_t cl_pos = lower_headers.find("\r\ncontent-length:");
        if (cl_pos != std::string::npos) {
            size_t p = cl_pos + std::strlen("\r\ncontent-length:");
            while (p < lower_headers.size() && lower_headers[p] == ' ') ++p;
            const size_t eol = lower_headers.find("\r\n", p);
            const long long len = std::atoll(
                lower_headers.substr(p, eol == std::string::npos
                                            ? std::string::npos
                                            : eol - p)
                    .c_str());
            if (len >= 0 && static_cast<size_t>(len) < payload.size()) {
                payload.resize(static_cast<size_t>(len));
            }
        }
    }
    resp.transport_ok = true;
    resp.status = status;
    resp.body = std::move(payload);
    return resp;
}

bool JsonFieldInt(const JsonVal& obj, const char* key, int64_t* out) {
    if (!obj.RawPtr() || !obj.IsObject()) return false;
    return JsonGetInt64Loose(obj, key, out);
}

int64_t JsonFieldIntOr(const JsonVal& obj, const char* key, int64_t def) {
    int64_t v = def;
    if (JsonFieldInt(obj, key, &v)) return v;
    return def;
}

bool JsonFieldBool(const JsonVal& obj, const char* key, bool* out) {
    if (!out || !obj.IsObject()) return false;
    const JsonVal v = obj.Get(key);
    if (!v.RawPtr()) return false;
    const int t = json_value_type(v.RawPtr());
    if (t != JSON_VALUE_TRUE && t != JSON_VALUE_FALSE) return false;
    *out = (t == JSON_VALUE_TRUE);
    return true;
}

// 把 keepalive 的 grpc-gateway 包装 {"result":{...}} 拆开。
JsonVal UnwrapResult(const JsonVal& doc) {
    JsonVal inner;
    if (doc.IsObject() && doc.GetObj("result", &inner)) return inner;
    return doc;
}

std::string ShortBody(const std::string& body) {
    const size_t max_len = 256;
    return body.size() > max_len ? body.substr(0, max_len) + "..." : body;
}

}  // namespace

struct EtcdClient::Impl {
    std::vector<ParsedEndpoint> endpoints;
    std::vector<std::string> raw_endpoints;
    std::atomic<size_t> next{0};
    std::atomic<bool> use_v3alpha{false};  // 兼容 etcd 3.3（仅 /v3alpha）
    int timeout_ms{2000};

    RawHttpResponse Post(const std::string& path, const std::string& body) {
        RawHttpResponse last;
        const size_t n = endpoints.size();
        if (n == 0) {
            last.error = "no valid etcd endpoint";
            return last;
        }
        const size_t start = next.fetch_add(1, std::memory_order_relaxed) % n;
        for (size_t i = 0; i < n; ++i) {
            const auto& ep = endpoints[(start + i) % n];
            RawHttpResponse r = PostToEndpoint(ep, path, body, timeout_ms);
            if (!r.transport_ok) {
                last = std::move(r);
                continue;
            }
            // 5xx 可能是该节点故障，尝试下一个 endpoint；4xx 是确定业务错误。
            if (r.status >= 500 && i + 1 < n) {
                last = std::move(r);
                continue;
            }
            return r;
        }
        return last;
    }

    // suffix 形如 "/lease/grant"；默认走 etcd v3 HTTP/JSON 网关 /v3/*，
    // 若返回 404（etcd 3.3 只有 /v3alpha/*）则自动退化并记住该前缀。
    bool PostJson(const std::string& suffix, const std::string& body,
                  JsonDoc* out) {
        const char* prefixes[2] = {use_v3alpha.load(std::memory_order_relaxed)
                                       ? "/v3alpha"
                                       : "/v3",
                                   use_v3alpha.load(std::memory_order_relaxed)
                                       ? "/v3"
                                       : "/v3alpha"};
        RawHttpResponse r;
        std::string used_path;
        bool got = false;
        for (int i = 0; i < 2 && !got; ++i) {
            used_path = std::string(prefixes[i]) + suffix;
            r = Post(used_path, body);
            if (!r.transport_ok) {
                LOG_WARN("etcd POST {} failed: {}", used_path, r.error);
                return false;
            }
            if (r.status == 404 && i == 0) {
                continue;  // 尝试另一版本前缀
            }
            if (r.status >= 200 && r.status < 300) {
                use_v3alpha.store(std::string(prefixes[i]) == "/v3alpha",
                                  std::memory_order_relaxed);
            }
            got = true;
        }
        if (r.status < 200 || r.status >= 300) {
            LOG_WARN("etcd POST {} status={} body={}", used_path, r.status,
                     ShortBody(r.body));
            return false;
        }
        if (!JsonParse(r.body, out) || !out->IsObject()) {
            LOG_WARN("etcd POST {} invalid json: {}", used_path,
                     ShortBody(r.body));
            return false;
        }
        if (out->Has("error")) {
            LOG_WARN("etcd POST {} error body={}", used_path,
                     ShortBody(r.body));
            return false;
        }
        return true;
    }
};

EtcdClient::EtcdClient(const std::string& endpoints, int timeout_ms)
    : impl_(std::make_unique<Impl>()) {
    impl_->timeout_ms = timeout_ms > 0 ? timeout_ms : 2000;
    const std::vector<std::string> raw = SplitEndpoints(endpoints);
    for (const auto& url : raw) {
        ParsedEndpoint ep;
        if (!ParseEndpoint(url, &ep)) continue;
        impl_->endpoints.push_back(std::move(ep));
        impl_->raw_endpoints.push_back(url);
    }
}

EtcdClient::~EtcdClient() = default;

bool EtcdClient::Valid() const {
    return impl_ && !impl_->endpoints.empty();
}

std::string EtcdClient::Endpoints() const {
    if (!impl_) return {};
    std::string out;
    for (const auto& e : impl_->raw_endpoints) {
        if (!out.empty()) out += ",";
        out += e;
    }
    return out;
}

bool EtcdClient::LeaseGrant(int ttl_sec, int64_t* lease_id) {
    if (!lease_id || ttl_sec <= 0) return false;
    JsonObj req;
    req.I64("TTL", ttl_sec);
    JsonDoc doc;
    if (!impl_->PostJson("/lease/grant", req.Dump(), &doc)) return false;
    const JsonVal obj = UnwrapResult(doc);
    int64_t id = 0;
    if (!JsonFieldInt(obj, "ID", &id) && !JsonFieldInt(obj, "id", &id)) {
        LOG_WARN("etcd lease grant missing ID: {}", ShortBody(doc.Dump()));
        return false;
    }
    *lease_id = id;
    return true;
}

bool EtcdClient::LeaseKeepAlive(int64_t lease_id, int64_t* ttl_sec) {
    if (ttl_sec) *ttl_sec = 0;
    if (lease_id == 0) return false;
    JsonObj req;
    req.Str("ID", std::to_string(lease_id));
    JsonDoc doc;
    if (!impl_->PostJson("/lease/keepalive", req.Dump(), &doc)) {
        return false;
    }
    const JsonVal obj = UnwrapResult(doc);
    int64_t ttl = 0;
    if (!JsonFieldInt(obj, "TTL", &ttl) && !JsonFieldInt(obj, "ttl", &ttl)) {
        LOG_WARN("etcd keepalive missing TTL: {}", ShortBody(doc.Dump()));
        return false;
    }
    if (ttl_sec) *ttl_sec = ttl;
    return true;
}

bool EtcdClient::LeaseRevoke(int64_t lease_id) {
    if (lease_id == 0) return true;
    JsonObj req;
    req.Str("ID", std::to_string(lease_id));
    JsonDoc doc;
    return impl_->PostJson("/lease/revoke", req.Dump(), &doc);
}

bool EtcdClient::Range(const std::string& key, std::vector<EtcdKv>* out) {
    if (out) out->clear();
    if (!out) return false;
    JsonObj req;
    req.Str("key", Base64Encode(key));
    JsonDoc doc;
    if (!impl_->PostJson("/kv/range", req.Dump(), &doc)) return false;
    const JsonVal kvs = doc.Get("kvs");
    if (!kvs.RawPtr() || kvs.IsNull()) return true;
    if (!kvs.IsArray()) return false;
    const json_array_t* arr = json_value_array(kvs.RawPtr());
    const json_value_t* item = nullptr;
    json_array_for_each(item, arr) {
        const JsonVal kv = JsonVal::CopyOf(item);
        if (!kv.IsObject()) continue;
        EtcdKv e;
        std::string b64;
        if (kv.GetString("key", &b64)) Base64Decode(b64, &e.key);
        if (kv.GetString("value", &b64)) Base64Decode(b64, &e.value);
        e.create_revision = JsonFieldIntOr(kv, "create_revision", 0);
        e.mod_revision = JsonFieldIntOr(kv, "mod_revision", 0);
        e.version = JsonFieldIntOr(kv, "version", 0);
        e.lease = JsonFieldIntOr(kv, "lease", 0);
        out->push_back(std::move(e));
    }
    return true;
}

bool EtcdClient::RangePrefix(const std::string& prefix,
                             std::vector<EtcdKv>* out) {
    if (out) out->clear();
    if (!out) return false;
    if (prefix.empty()) return false;
    JsonObj req;
    req.Str("key", Base64Encode(prefix));
    req.Str("range_end", Base64Encode(PrefixRangeEnd(prefix)));
    JsonDoc doc;
    if (!impl_->PostJson("/kv/range", req.Dump(), &doc)) return false;
    const JsonVal kvs = doc.Get("kvs");
    if (!kvs.RawPtr() || kvs.IsNull()) return true;
    if (!kvs.IsArray()) return false;
    const json_array_t* arr = json_value_array(kvs.RawPtr());
    const json_value_t* item = nullptr;
    json_array_for_each(item, arr) {
        const JsonVal kv = JsonVal::CopyOf(item);
        if (!kv.IsObject()) continue;
        EtcdKv e;
        std::string b64;
        if (kv.GetString("key", &b64)) Base64Decode(b64, &e.key);
        if (kv.GetString("value", &b64)) Base64Decode(b64, &e.value);
        e.create_revision = JsonFieldIntOr(kv, "create_revision", 0);
        e.mod_revision = JsonFieldIntOr(kv, "mod_revision", 0);
        e.version = JsonFieldIntOr(kv, "version", 0);
        e.lease = JsonFieldIntOr(kv, "lease", 0);
        // 双保险：某些网关/proxy 可能忽略 range_end，这里再过滤一次。
        if (e.key.rfind(prefix, 0) != 0) continue;
        out->push_back(std::move(e));
    }
    return true;
}

bool EtcdClient::DeleteKey(const std::string& key) {
    JsonObj req;
    req.Str("key", Base64Encode(key));
    JsonDoc doc;
    return impl_->PostJson("/kv/deleterange", req.Dump(), &doc);
}

bool EtcdClient::PutIfAbsent(const std::string& key, const std::string& value,
                             int64_t lease_id, bool* succeeded) {
    if (succeeded) *succeeded = false;
    JsonObj req;
    {
        JsonVal cmp = JsonVal::Object();
        cmp.Put("result", JsonVal("EQUAL"));
        cmp.Put("target", JsonVal("VERSION"));
        cmp.Put("key", JsonVal(Base64Encode(key)));
        cmp.Put("version", JsonVal("0"));
        JsonArrRef arr = req.Arr("compare");
        arr.PushBack(std::move(cmp));
    }
    {
        JsonVal kv = JsonVal::Object();
        kv.Put("key", JsonVal(Base64Encode(key)));
        kv.Put("value", JsonVal(Base64Encode(value)));
        kv.Put("lease", JsonVal(std::to_string(lease_id)));
        JsonVal op = JsonVal::Object();
        op.Put("request_put", std::move(kv));
        JsonArrRef arr = req.Arr("success");
        arr.PushBack(std::move(op));
    }
    {
        JsonVal range = JsonVal::Object();
        range.Put("key", JsonVal(Base64Encode(key)));
        JsonVal op = JsonVal::Object();
        op.Put("request_range", std::move(range));
        JsonArrRef arr = req.Arr("failure");
        arr.PushBack(std::move(op));
    }
    JsonDoc doc;
    if (!impl_->PostJson("/kv/txn", req.Dump(), &doc)) return false;
    bool ok = false;
    if (!JsonFieldBool(doc, "succeeded", &ok)) {
        LOG_WARN("etcd txn missing succeeded: {}", ShortBody(doc.Dump()));
        return false;
    }
    if (succeeded) *succeeded = ok;
    return true;
}

bool EtcdClient::PutIfModRevision(const std::string& key,
                                  const std::string& value, int64_t lease_id,
                                  int64_t expect_mod_revision,
                                  bool* succeeded) {
    if (succeeded) *succeeded = false;
    JsonObj req;
    {
        JsonVal cmp = JsonVal::Object();
        cmp.Put("result", JsonVal("EQUAL"));
        cmp.Put("target", JsonVal("MOD"));
        cmp.Put("key", JsonVal(Base64Encode(key)));
        cmp.Put("mod_revision", JsonVal(std::to_string(expect_mod_revision)));
        JsonArrRef arr = req.Arr("compare");
        arr.PushBack(std::move(cmp));
    }
    {
        JsonVal kv = JsonVal::Object();
        kv.Put("key", JsonVal(Base64Encode(key)));
        kv.Put("value", JsonVal(Base64Encode(value)));
        kv.Put("lease", JsonVal(std::to_string(lease_id)));
        JsonVal op = JsonVal::Object();
        op.Put("request_put", std::move(kv));
        JsonArrRef arr = req.Arr("success");
        arr.PushBack(std::move(op));
    }
    {
        JsonVal range = JsonVal::Object();
        range.Put("key", JsonVal(Base64Encode(key)));
        JsonVal op = JsonVal::Object();
        op.Put("request_range", std::move(range));
        JsonArrRef arr = req.Arr("failure");
        arr.PushBack(std::move(op));
    }
    JsonDoc doc;
    if (!impl_->PostJson("/kv/txn", req.Dump(), &doc)) return false;
    bool ok = false;
    if (!JsonFieldBool(doc, "succeeded", &ok)) {
        LOG_WARN("etcd txn missing succeeded: {}", ShortBody(doc.Dump()));
        return false;
    }
    if (succeeded) *succeeded = ok;
    return true;
}

EtcdRegistry::EtcdRegistry(const EtcdRegistryOptions& options)
    : opts_(options), prefix_(NormalizeNamingPrefix(options.prefix)) {
    opts_.prefix = prefix_;
    if (opts_.lease_ttl_sec <= 0) opts_.lease_ttl_sec = 10;
    if (opts_.keepalive_interval_ms <= 0) {
        opts_.keepalive_interval_ms = opts_.lease_ttl_sec * 1000 / 3;
    }
    if (opts_.request_timeout_ms <= 0) opts_.request_timeout_ms = 2000;
    owner_ = opts_.instance_id.empty() ? MakeInstanceId() : opts_.instance_id;
    client_ = std::make_unique<EtcdClient>(opts_.endpoints,
                                           opts_.request_timeout_ms);
}

EtcdRegistry::~EtcdRegistry() { Stop(); }

bool EtcdRegistry::CASRegister(const std::string& key,
                               const std::string& value, int64_t lease_id) {
    for (int attempt = 0; attempt < 4; ++attempt) {
        std::vector<EtcdKv> kvs;
        if (!client_->Range(key, &kvs)) {
            LOG_ERROR("etcd CAS range failed key={}", key);
            return false;
        }
        if (kvs.empty()) {
            bool ok = false;
            if (!client_->PutIfAbsent(key, value, lease_id, &ok)) {
                LOG_ERROR("etcd CAS put-if-absent request failed key={}", key);
                return false;
            }
            if (ok) return true;
            continue;  // 并发创建，重读一次
        }
        std::string existing_owner;
        std::string existing_addr;
        DecodeInstanceValue(kvs[0].value, &existing_owner, &existing_addr);
        if (existing_owner != owner_) {
            LOG_ERROR(
                "etcd CAS conflict key={} existing_owner={} addr={} ours={}",
                key, existing_owner, existing_addr, owner_);
            return false;
        }
        bool ok = false;
        if (!client_->PutIfModRevision(key, value, lease_id,
                                       kvs[0].mod_revision, &ok)) {
            LOG_ERROR("etcd CAS reclaim request failed key={}", key);
            return false;
        }
        if (ok) return true;
    }
    LOG_ERROR("etcd CAS registration failed after retries key={}", key);
    return false;
}

bool EtcdRegistry::Register(const std::string& service, const std::string& id,
                            const std::string& addr) {
    if (service.empty() || id.empty() || addr.empty()) {
        LOG_ERROR("EtcdRegistry::Register invalid args service={} id={} addr={}",
                  service, id, addr);
        return false;
    }
    if (!client_ || !client_->Valid()) {
        LOG_ERROR("EtcdRegistry::Register no valid etcd endpoint: '{}'",
                  opts_.endpoints);
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (registered_) {
            LOG_WARN("EtcdRegistry::Register already registered key={}", key_);
            return true;
        }
    }
    int64_t lease_id = 0;
    if (!client_->LeaseGrant(opts_.lease_ttl_sec, &lease_id)) {
        LOG_ERROR("EtcdRegistry lease grant failed ttl={} endpoints='{}'",
                  opts_.lease_ttl_sec, opts_.endpoints);
        return false;
    }
    const std::string key = NamingKey(prefix_, service, id);
    const std::string value = EncodeInstanceValue(owner_, addr);
    if (!CASRegister(key, value, lease_id)) {
        client_->LeaseRevoke(lease_id);
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(mu_);
        lease_id_ = lease_id;
        key_ = key;
        value_ = value;
        stop_ = false;
        registered_ = true;
        healthy_.store(true, std::memory_order_release);
        last_ok_ms_ = NowMs();
    }
    if (keepalive_thread_.joinable()) keepalive_thread_.join();
    keepalive_thread_ = std::thread([this]() { KeepAliveLoop(); });
    LOG_INFO("EtcdRegistry registered key={} owner={} lease={}", key, owner_,
             lease_id);
    return true;
}

bool EtcdRegistry::VerifyOwnKey() {
    std::string key;
    {
        std::lock_guard<std::mutex> lock(mu_);
        key = key_;
    }
    if (key.empty()) return false;
    std::vector<EtcdKv> kvs;
    if (!client_->Range(key, &kvs)) return true;  // 查询失败按瞬时错误处理
    if (kvs.empty()) return false;
    std::string owner;
    std::string addr;
    if (!DecodeInstanceValue(kvs[0].value, &owner, &addr)) return false;
    return owner == owner_;
}

void EtcdRegistry::KeepAliveLoop() {
    const int64_t ttl_ms = static_cast<int64_t>(opts_.lease_ttl_sec) * 1000;
    int interval = opts_.keepalive_interval_ms;
    if (interval <= 0) interval = static_cast<int>(ttl_ms / 3);
    interval = std::max(50, std::min(interval, static_cast<int>(
                                                  std::max<int64_t>(50, ttl_ms / 2))));
    std::unique_lock<std::mutex> lock(mu_);
    while (!stop_) {
        cv_.wait_for(lock, std::chrono::milliseconds(interval),
                     [this] { return stop_; });
        if (stop_) break;
        const int64_t lease_id = lease_id_;
        const std::string key = key_;
        lock.unlock();

        int64_t ttl = 0;
        const bool ka = client_->LeaseKeepAlive(lease_id, &ttl);
        bool lost = false;
        bool ok = false;
        if (ka && ttl <= 0) {
            LOG_ERROR("etcd lease expired lease={} key={}", lease_id, key);
            lost = true;
        } else if (ka) {
            // 额外核对 key owner：防止 lease 仍在但 key 被删除/覆盖。
            std::vector<EtcdKv> kvs;
            if (client_->Range(key, &kvs)) {
                std::string owner;
                std::string addr;
                if (kvs.empty() ||
                    !DecodeInstanceValue(kvs[0].value, &owner, &addr) ||
                    owner != owner_) {
                    LOG_ERROR("etcd registration key lost/overwritten key={}",
                              key);
                    lost = true;
                } else {
                    ok = true;
                }
            } else {
                // range 查询失败：若已超过租约期限则视为丢失，否则下轮重试。
                if (NowMs() - last_ok_ms_ >= ttl_ms) {
                    LOG_ERROR("etcd lease lost (range timeout past ttl) key={}",
                              key);
                    lost = true;
                }
            }
        } else {
            // keepalive 失败：先核对 key 是否已被删除/覆盖（etcd 仍可达时能
            // 立刻发现租约丢失）；若查询也失败则允许短暂抖动，超过租约 TTL
            // 才判定丢失。
            if (!VerifyOwnKey()) {
                LOG_ERROR("etcd registration key lost/overwritten key={}", key);
                lost = true;
            } else if (NowMs() - last_ok_ms_ >= ttl_ms) {
                LOG_ERROR("etcd lease lost (keepalive failed past ttl) key={}",
                          key);
                lost = true;
            }
        }

        if (ok) {
            last_ok_ms_ = NowMs();
            healthy_.store(true, std::memory_order_release);
        } else if (lost) {
            lock.lock();
            registered_ = false;
            healthy_.store(false, std::memory_order_release);
            break;
        }
        lock.lock();
    }
}

void EtcdRegistry::StopThread() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        stop_ = true;
    }
    cv_.notify_all();
    if (keepalive_thread_.joinable()) keepalive_thread_.join();
}

bool EtcdRegistry::Unregister() {
    StopThread();
    int64_t lease_id = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        registered_ = false;
        healthy_.store(false, std::memory_order_release);
        lease_id = lease_id_;
        lease_id_ = 0;
    }
    bool ok = true;
    if (lease_id != 0 && client_ && client_->Valid()) {
        ok = client_->LeaseRevoke(lease_id);
        if (!ok) {
            // 某些 etcd 版本（如 3.3）网关未暴露 /lease/revoke；退回按 key 删除。
            const std::string key = key_;
            if (!key.empty()) {
                ok = client_->DeleteKey(key);
            }
            if (!ok) {
                LOG_WARN("EtcdRegistry unregister failed lease={} key={}",
                         lease_id, key);
            }
        }
    }
    return ok;
}

void EtcdRegistry::Stop() { Unregister(); }

bool EtcdRegistry::Healthy() const {
    return healthy_.load(std::memory_order_acquire);
}

bool EtcdRegistry::Registered() const {
    std::lock_guard<std::mutex> lock(mu_);
    return registered_;
}

std::string EtcdRegistry::Owner() const { return owner_; }

std::string EtcdRegistry::Key() const {
    std::lock_guard<std::mutex> lock(mu_);
    return key_;
}

std::string EtcdRegistry::LeaseIdString() const {
    std::lock_guard<std::mutex> lock(mu_);
    return lease_id_ ? std::to_string(lease_id_) : std::string();
}

namespace {

bool EntryFromKv(const std::string& service_prefix, const EtcdKv& kv,
                 NamingEntry* out) {
    if (!out || kv.key.rfind(service_prefix, 0) != 0) return false;
    NamingEntry e;
    e.key = kv.key;
    e.id = kv.key.substr(service_prefix.size());
    e.raw_value = kv.value;
    e.lease_id = kv.lease;
    e.create_revision = kv.create_revision;
    e.mod_revision = kv.mod_revision;
    e.version = kv.version;
    DecodeInstanceValue(kv.value, &e.owner, &e.addr);
    *out = std::move(e);
    return true;
}

}  // namespace

bool EtcdRegistry::List(const std::string& service,
                        std::vector<NamingEntry>* out) const {
    if (out) out->clear();
    if (!out || !client_ || !client_->Valid()) return false;
    const std::string prefix = NamingServicePrefix(prefix_, service);
    std::vector<EtcdKv> kvs;
    if (!client_->RangePrefix(prefix, &kvs)) return false;
    for (const auto& kv : kvs) {
        NamingEntry e;
        if (EntryFromKv(prefix, kv, &e)) out->push_back(std::move(e));
    }
    return true;
}

bool EtcdRegistry::Lookup(const std::string& service, const std::string& id,
                          NamingEntry* out) const {
    if (!out || !client_ || !client_->Valid()) return false;
    const std::string key = NamingKey(prefix_, service, id);
    std::vector<EtcdKv> kvs;
    if (!client_->Range(key, &kvs)) return false;
    if (kvs.empty()) return false;
    return EntryFromKv(NamingServicePrefix(prefix_, service), kvs[0], out);
}

std::unique_ptr<Registry> CreateRegistry(const std::string& endpoints,
                                         const std::string& prefix,
                                         const std::string& instance_id,
                                         int lease_ttl_sec,
                                         int keepalive_interval_ms,
                                         int request_timeout_ms) {
    if (SplitEndpoints(endpoints).empty()) return nullptr;
    EtcdRegistryOptions opts;
    opts.endpoints = endpoints;
    opts.prefix = prefix;
    opts.instance_id = instance_id;
    opts.lease_ttl_sec = lease_ttl_sec;
    opts.keepalive_interval_ms = keepalive_interval_ms;
    opts.request_timeout_ms = request_timeout_ms;
    return std::make_unique<EtcdRegistry>(opts);
}

std::unique_ptr<Registry> CreateRegistryFromConfig(const Config& cfg) {
    if (SplitEndpoints(cfg.etcd_endpoints).empty()) return nullptr;
    return CreateRegistry(cfg.etcd_endpoints, cfg.naming_prefix,
                          cfg.instance_id, cfg.etcd_lease_ttl_sec,
                          cfg.etcd_keepalive_ms, cfg.etcd_request_timeout_ms);
}

}  // namespace zvcast::discovery
