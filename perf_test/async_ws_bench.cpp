/**
 * async_ws_bench.cpp - 高性能异步WebSocket压测工具
 *
 * 设计原则：
 * 1. 零等待：发送不阻塞，立即入队
 * 2. 事件驱动：epoll管理所有IO
 * 3. 批量发送：一次性填充发送队列
 * 4. 流水线：发送和接收并行
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "fmt.h"

#include "json_util.h"

using zvcast::JsonDoc;
using zvcast::JsonGetInt64;
using zvcast::JsonGetInt64Or;
using zvcast::JsonGetObj;
using zvcast::JsonGetString;
using zvcast::JsonObj;
using zvcast::JsonParse;
using zvcast::JsonPutTextObj;
using zvcast::JsonVal;
#include <vector>

// ============================================================================
// 工具函数
// ============================================================================

namespace {

[[maybe_unused]] bool SetNonBlocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) >= 0;
}

bool SetTcpNoDelay(int fd) {
    int opt = 1;
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt)) == 0;
}

bool SetSendBuf(int fd, int size) {
    return setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0;
}

uint32_t RandomMask() {
    static thread_local std::mt19937 gen(std::random_device{}());
    return gen();
}

std::string Base64Encode(const unsigned char* data, size_t len) {
    static const char kTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((len + 2) / 3) * 4);
    size_t i = 0;
    while (i + 2 < len) {
        unsigned int n = (data[i] << 16) | (data[i + 1] << 8) | data[i + 2];
        out.push_back(kTable[(n >> 18) & 0x3F]);
        out.push_back(kTable[(n >> 12) & 0x3F]);
        out.push_back(kTable[(n >> 6) & 0x3F]);
        out.push_back(kTable[n & 0x3F]);
        i += 3;
    }
    if (i < len) {
        unsigned int n = data[i] << 16;
        if (i + 1 < len) n |= (data[i + 1] << 8);
        out.push_back(kTable[(n >> 18) & 0x3F]);
        out.push_back(kTable[(n >> 12) & 0x3F]);
        out.push_back(i + 1 < len ? kTable[(n >> 6) & 0x3F] : '=');
        out.push_back('=');
    }
    return out;
}

std::string GenerateWebSocketKey() {
    unsigned char bytes[16];
    std::mt19937 gen(std::random_device{}());
    for (int i = 0; i < 16; ++i)
        bytes[i] = static_cast<unsigned char>(gen() & 0xFF);
    return Base64Encode(bytes, 16);
}

std::string UrlEncode(const std::string& s) {
    std::ostringstream encoded;
    encoded << std::hex << std::uppercase;
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            encoded << static_cast<char>(c);
        } else {
            encoded << '%' << std::setw(2) << std::setfill('0')
                    << static_cast<int>(c);
        }
    }
    return encoded.str();
}

// 预生成WebSocket帧，避免运行时构造开销
std::string BuildWebSocketFrame(const std::string& payload) {
    std::string frame;
    size_t len = payload.size();
    frame.reserve(len + 14);

    frame.push_back(static_cast<char>(0x81));  // FIN + 文本帧

    if (len < 126) {
        frame.push_back(static_cast<char>(0x80 | len));
    } else if (len < 65536) {
        frame.push_back(static_cast<char>(0xFE));
        frame.push_back(static_cast<char>((len >> 8) & 0xFF));
        frame.push_back(static_cast<char>(len & 0xFF));
    } else {
        frame.push_back(static_cast<char>(0xFF));
        for (int i = 7; i >= 0; --i)
            frame.push_back(static_cast<char>((len >> (i * 8)) & 0xFF));
    }

    uint32_t mask = RandomMask();
    unsigned char mb[4] = {(unsigned char)((mask >> 24) & 0xFF),
                           (unsigned char)((mask >> 16) & 0xFF),
                           (unsigned char)((mask >> 8) & 0xFF),
                           (unsigned char)(mask & 0xFF)};
    frame.append(reinterpret_cast<char*>(mb), 4);

    for (size_t i = 0; i < len; ++i) frame.push_back(payload[i] ^ mb[i % 4]);

    return frame;
}

}  // namespace

// ============================================================================
// 统计
// ============================================================================

struct Stats {
    std::atomic<int64_t> conn_attempted{0};
    std::atomic<int64_t> conn_established{0};
    std::atomic<int64_t> conn_failed{0};
    std::atomic<int64_t> msg_sent{0};
    std::atomic<int64_t> ack_recv{0};
    std::atomic<int64_t> error_recv{0};
    std::atomic<int64_t> push_recv{0};
    std::atomic<int64_t> join_sent{0};
    std::atomic<int64_t> join_ack{0};
    std::atomic<int64_t> unmatched_ack{0};
    std::atomic<int64_t> bytes_sent{0};
    std::atomic<int64_t> bytes_recv{0};
    std::atomic<int64_t> send_eagain{0};
    std::atomic<int64_t> send_errors{0};
    std::atomic<int64_t> seq_dup{0};

    void RecordLatency(int64_t latency_us) {
        std::lock_guard<std::mutex> lock(latencies_mutex);
        latencies_us.push_back(latency_us);
    }

    void NoteMsgId(const std::string& msg_id) {
        if (msg_id.empty()) return;
        std::lock_guard<std::mutex> lock(msgid_mutex);
        if (!msg_ids.insert(msg_id).second) seq_dup++;
    }

    std::vector<int64_t> Latencies() const {
        std::lock_guard<std::mutex> lock(latencies_mutex);
        return latencies_us;
    }

   private:
    mutable std::mutex latencies_mutex;
    std::vector<int64_t> latencies_us;
    mutable std::mutex msgid_mutex;
    std::unordered_set<std::string> msg_ids;
};

int64_t Percentile(const std::vector<int64_t>& sorted, double percentile) {
    if (sorted.empty()) return 0;
    const size_t index = static_cast<size_t>(
        percentile * static_cast<double>(sorted.size() - 1));
    return sorted[index];
}

// ============================================================================
// 高性能异步客户端
// ============================================================================

class AsyncClient {
   public:
    enum State {
        kInit,
        kConnecting,
        kHandshaking,
        kConnected,
        kSending,
        kDraining,
        kDone,
        kClosed
    };

    AsyncClient(int id, Stats* stats, std::atomic<bool>* send_enabled,
                bool handshake_only, int pipeline)
        : id_(id),
          stats_(stats),
          send_enabled_(send_enabled),
          fd_(-1),
          state_(kInit),
          send_offset_(0),
          msg_to_send_(0),
          msg_sent_(0),
          handshake_only_(handshake_only),
          pipeline_(pipeline) {}

    ~AsyncClient() { Close(); }

    int fd() const { return fd_; }
    State state() const { return state_; }
    int id() const { return id_; }

    bool StartConnect(const std::string& host, int port,
                      const std::string& ws_query) {
        host_ = host;
        port_ = port;
        ws_query_ = ws_query;

        fd_ = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd_ < 0) return false;

        SetTcpNoDelay(fd_);
        SetSendBuf(fd_, 256 * 1024);  // 256KB发送缓冲区

        struct sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

        stats_->conn_attempted++;
        int ret = connect(fd_, (struct sockaddr*)&addr, sizeof(addr));
        if (ret == 0 || errno == EINPROGRESS) {
            state_ = kConnecting;
            return true;
        }
        close(fd_);
        fd_ = -1;
        stats_->conn_failed++;
        return false;
    }

    // 连接完成，发送握手
    void OnConnected() {
        int error = 0;
        socklen_t len = sizeof(error);
        if (getsockopt(fd_, SOL_SOCKET, SO_ERROR, &error, &len) < 0 ||
            error != 0) {
            state_ = kClosed;
            stats_->conn_failed++;
            return;
        }
        // 构造握手请求
        std::string key = GenerateWebSocketKey();
        handshake_req_ = fmt::format(
            "GET /ws?{} HTTP/1.1\r\n"
            "Host: {}:{}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: {}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n",
            ws_query_, host_, port_, key);

        send_buf_ = handshake_req_;
        send_offset_ = 0;
        state_ = kHandshaking;
    }

    // 准备发送消息（预先填充队列）
    void PrepareMessages(int count, int to_user_id, int room_id,
                         const std::string& run_nonce) {
        msg_to_send_ = count;
        msg_sent_ = 0;
        to_user_id_ = to_user_id;
        room_id_ = room_id;

        msg_frames_.clear();
        client_msg_ids_.clear();
        msg_frames_.reserve(count + (room_id > 0 ? 1 : 0));
        client_msg_ids_.reserve(count + (room_id > 0 ? 1 : 0));

        // 如果是房间模式，先发送加入房间消息
        if (room_id > 0) {
            JsonObj join_msg;
            join_msg.Str("type", "chatroom_join").I64("room_id", room_id);
            msg_frames_.push_back(BuildWebSocketFrame(join_msg.Dump()));
            client_msg_ids_.push_back("");
            msg_to_send_++;
        }

        for (int i = 0; i < count; ++i) {
            JsonObj j;
            if (room_id > 0) {
                j.Str("type", "chatroom").I64("room_id", room_id);
            } else {
                j.Str("type", "single_chat").I64("to_user_id", to_user_id);
            }
            std::string client_msg_id =
                fmt::format("{}-{}-{}", run_nonce, id_, i);
            j.Str("client_msg_id", client_msg_id);
            JsonPutTextObj(&j.Raw(), "b");
            msg_frames_.push_back(BuildWebSocketFrame(j.Dump()));
            client_msg_ids_.push_back(std::move(client_msg_id));
        }
    }

    // 处理可写事件 - 核心发送逻辑
    // 返回: true=继续, false=关闭连接
    bool OnWritable() {
        // 先发送缓冲区中的数据
        while (send_offset_ < send_buf_.size()) {
            ssize_t n = ::send(fd_, send_buf_.data() + send_offset_,
                               send_buf_.size() - send_offset_, MSG_NOSIGNAL);
            if (n > 0) {
                stats_->bytes_sent += n;
                send_offset_ += n;
            } else if (n == 0) {
                return false;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    stats_->send_eagain++;
                    return true;  // 等待下次EPOLLOUT
                }
                stats_->send_errors++;
                return false;
            }
        }

        // 缓冲区发完了
        if (state_ == kHandshaking) {
            // 握手请求已发送，等待响应
            send_buf_.clear();
            send_offset_ = 0;
            return true;
        }

        if (state_ == kConnected || state_ == kSending) {
            send_buf_.clear();
            send_offset_ = 0;
            const size_t kMaxBatch = 64 * 1024;
            while (msg_sent_ < msg_to_send_ && send_buf_.size() < kMaxBatch) {
                const size_t index = static_cast<size_t>(msg_sent_);
                // 房间 join 立刻发；业务消息等 EnableSending，给 ReportRoomJoin 留时间。
                if (!client_msg_ids_[index].empty() &&
                    !send_enabled_->load(std::memory_order_acquire)) {
                    break;
                }
                if (!client_msg_ids_[index].empty() && pipeline_ > 0 &&
                    pending_sent_at_.size() >=
                        static_cast<size_t>(pipeline_)) {
                    break;
                }
                send_buf_ += msg_frames_[index];
                if (client_msg_ids_[index].empty()) {
                    stats_->join_sent++;
                } else {
                    pending_sent_at_[client_msg_ids_[index]] =
                        std::chrono::steady_clock::now();
                    stats_->msg_sent++;
                }
                msg_sent_++;
            }

            if (send_buf_.empty()) {
                if (send_enabled_->load(std::memory_order_acquire) &&
                    msg_sent_ >= msg_to_send_) {
                    state_ = pending_sent_at_.empty() ? kDone : kDraining;
                }
                return true;
            }
            state_ = kSending;
            return OnWritable();
        }

        return true;
    }

    // 处理可读事件
    bool OnReadable() {
        char buf[8192];
        while (true) {
            ssize_t n = ::recv(fd_, buf, sizeof(buf), 0);
            if (n > 0) {
                stats_->bytes_recv += n;
                recv_buf_.append(buf, n);

                if (state_ == kHandshaking) {
                    if (recv_buf_.find("\r\n\r\n") != std::string::npos) {
                        if (recv_buf_.find("101") != std::string::npos) {
                            state_ = handshake_only_ ? kDone : kConnected;
                            stats_->conn_established++;
                            auto pos = recv_buf_.find("\r\n\r\n");
                            recv_buf_ = recv_buf_.substr(pos + 4);
                        } else {
                            return false;
                        }
                    }
                } else {
                    ParseFrames();
                }
            } else if (n == 0) {
                return false;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    return true;
                }
                return false;
            }
        }
    }

    bool HasPendingWrite() const {
        if (send_offset_ < send_buf_.size()) return true;
        if (state_ != kConnected && state_ != kSending) return false;
        if (msg_sent_ >= msg_to_send_) return false;
        const size_t index = static_cast<size_t>(msg_sent_);
        if (index < client_msg_ids_.size() && client_msg_ids_[index].empty()) {
            return true;
        }
        if (pipeline_ > 0 &&
            pending_sent_at_.size() >= static_cast<size_t>(pipeline_)) {
            return false;
        }
        return send_enabled_->load(std::memory_order_acquire);
    }

    bool IsDone() const { return state_ == kDone; }

    void Close() {
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
        state_ = kClosed;
    }

   private:
    void ParseFrames() {
        while (recv_buf_.size() >= 2) {
            const unsigned char* d = (const unsigned char*)recv_buf_.data();
            uint64_t plen = d[1] & 0x7F;
            size_t hlen = 2;

            if (plen == 126) {
                if (recv_buf_.size() < 4) return;
                plen = (d[2] << 8) | d[3];
                hlen = 4;
            } else if (plen == 127) {
                if (recv_buf_.size() < 10) return;
                plen = 0;
                for (int i = 0; i < 8; ++i) plen = (plen << 8) | d[2 + i];
                hlen = 10;
            }

            if (recv_buf_.size() < hlen + plen) return;

            unsigned char opcode = d[0] & 0x0F;
            if (opcode == 0x01) {
                HandleTextFrame(recv_buf_.substr(hlen, plen));
            }
            recv_buf_.erase(0, hlen + plen);
        }
    }

    void HandleTextFrame(const std::string& payload) {
        JsonDoc j;
        if (!JsonParse(payload, &j) || !j.IsObject()) {
            stats_->push_recv++;
            return;
        }
        std::string type;
        JsonGetString(j, "type", &type);
        if (type != "ack" && type != "error") {
            stats_->push_recv++;
            return;
        }

        std::string client_msg_id;
        JsonGetString(j, "client_msg_id", &client_msg_id);
        if (client_msg_id.empty()) {
            std::string op;
            JsonGetString(j, "op", &op);
            if (type == "ack" && op == "chatroom_join") {
                stats_->join_ack++;
            } else if (type == "error") {
                stats_->error_recv++;
            }
            return;
        }

        auto it = pending_sent_at_.find(client_msg_id);
        if (it == pending_sent_at_.end()) {
            stats_->unmatched_ack++;
            return;
        }
        const int64_t latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - it->second)
                .count();
        pending_sent_at_.erase(it);
        stats_->RecordLatency(latency_us);
        if (type == "ack") {
            stats_->ack_recv++;
            std::string msg_id;
            JsonGetString(j, "msg_id", &msg_id);
            stats_->NoteMsgId(msg_id);
        } else {
            stats_->error_recv++;
        }
        if (state_ == kDraining && pending_sent_at_.empty()) {
            state_ = kDone;
        }
    }

    int id_;
    Stats* stats_;
    std::atomic<bool>* send_enabled_;
    int fd_;
    State state_;

    std::string host_;
    int port_;
    std::string ws_query_;
    int to_user_id_;
    int room_id_;

    std::string handshake_req_;
    std::string send_buf_;
    size_t send_offset_;
    std::string recv_buf_;

    int msg_to_send_;
    int msg_sent_;
    bool handshake_only_{false};
    int pipeline_{32};
    std::vector<std::string> msg_frames_;
    std::vector<std::string> client_msg_ids_;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point>
        pending_sent_at_;
};

// ============================================================================
// Worker线程
// ============================================================================

class Worker {
   public:
    Worker(int id, const std::string& host, int port,
           const std::vector<std::string>& ws_queries, int msgs_per_conn,
           int to_user_id, int room_id, Stats* stats, bool handshake_only,
           std::string run_nonce, int pipeline)
        : id_(id),
          host_(host),
          port_(port),
          ws_queries_(ws_queries),
          msgs_per_conn_(msgs_per_conn),
          to_user_id_(to_user_id),
          room_id_(room_id),
          stats_(stats),
          running_(false),
          send_enabled_(false),
          handshake_only_(handshake_only),
          run_nonce_(std::move(run_nonce)),
          pipeline_(pipeline) {}

    void Start() {
        running_ = true;
        thread_ = std::thread(&Worker::Run, this);
    }

    void EnableSending() {
        send_enabled_.store(true, std::memory_order_release);
    }

    void Stop() {
        running_ = false;
        if (thread_.joinable()) thread_.join();
    }

   private:
    void Run() {
        int epfd = epoll_create1(0);
        if (epfd < 0) return;

        std::unordered_map<int, std::unique_ptr<AsyncClient>> clients;

        // 创建所有连接
        for (size_t i = 0; i < ws_queries_.size(); ++i) {
            auto c = std::make_unique<AsyncClient>(id_ * 10000 + i, stats_,
                                                   &send_enabled_,
                                                   handshake_only_, pipeline_);
            if (c->StartConnect(host_, port_, ws_queries_[i])) {
                if (!handshake_only_) {
                    c->PrepareMessages(msgs_per_conn_, to_user_id_, room_id_,
                                       run_nonce_);
                }

                struct epoll_event ev;
                ev.events = EPOLLIN | EPOLLOUT | EPOLLET;
                ev.data.ptr = c.get();
                epoll_ctl(epfd, EPOLL_CTL_ADD, c->fd(), &ev);

                clients[c->fd()] = std::move(c);
            }
        }

        struct epoll_event events[512];

        while (running_) {
            int n = epoll_wait(epfd, events, 512, 1);  // 1ms超时，快速响应

            for (int i = 0; i < n; ++i) {
                AsyncClient* c = (AsyncClient*)events[i].data.ptr;
                uint32_t ev = events[i].events;
                bool should_close = false;

                if (ev & (EPOLLERR | EPOLLHUP)) {
                    should_close = true;
                } else {
                    // 处理连接完成
                    if (c->state() == AsyncClient::kConnecting &&
                        (ev & EPOLLOUT)) {
                        c->OnConnected();
                    }

                    // 处理读
                    if (ev & EPOLLIN) {
                        if (!c->OnReadable()) should_close = true;
                    }

                    // 处理写
                    if (ev & EPOLLOUT) {
                        if (!c->OnWritable()) should_close = true;
                    }
                    // ACK 完成后仍保持连接，给 Job 房间扇出留时间；由 Stop() 再关。
                }

                if (should_close) {
                    epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd(), nullptr);
                    clients.erase(c->fd());
                }
            }

            // 主动触发写（处理EAGAIN后的重试）
            for (auto& kv : clients) {
                AsyncClient* c = kv.second.get();
                if (c->HasPendingWrite() &&
                    c->state() >= AsyncClient::kConnected) {
                    c->OnWritable();
                }
            }
        }

        close(epfd);
    }

    int id_;
    std::string host_;
    int port_;
    std::vector<std::string> ws_queries_;
    int msgs_per_conn_;
    int to_user_id_;
    int room_id_;
    Stats* stats_;
    std::atomic<bool> running_;
    std::atomic<bool> send_enabled_;
    bool handshake_only_{false};
    std::string run_nonce_;
    int pipeline_{32};
    std::thread thread_;
};

// ============================================================================
// HTTP登录
// ============================================================================

int ConnectHttp(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    timeval tv{};
    tv.tv_sec = 10;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);
    if (connect(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// Logic HTTP 是 keep-alive，不能等对端关连接；按 Content-Length 读完正文。
bool RecvHttpBody(int fd, std::string* body_out) {
    if (!body_out) return false;
    std::string header;
    char buf[2048];
    while (header.find("\r\n\r\n") == std::string::npos) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) return false;
        header.append(buf, static_cast<size_t>(n));
        if (header.size() > 64 * 1024) return false;
    }
    const auto pos = header.find("\r\n\r\n");
    std::string body = header.substr(pos + 4);
    size_t content_length = 0;
    const std::string key = "Content-Length:";
    auto p = header.find(key);
    if (p == std::string::npos) {
        auto lower = header;
        for (char& c : lower) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        p = lower.find("content-length:");
        if (p != std::string::npos) p += sizeof("content-length:") - 1;
    } else {
        p += key.size();
    }
    if (p != std::string::npos) {
        while (p < header.size() && (header[p] == ' ' || header[p] == '\t')) ++p;
        size_t end = p;
        while (end < header.size() && std::isdigit(static_cast<unsigned char>(header[end]))) {
            ++end;
        }
        if (end > p) content_length = std::stoul(header.substr(p, end - p));
    }
    while (body.size() < content_length) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        body.append(buf, static_cast<size_t>(n));
    }
    *body_out = std::move(body);
    return content_length == 0 || body_out->size() >= content_length;
}

bool HttpLogin(const std::string& host, int port, const std::string& account,
               const std::string& password, int64_t* uid, std::string* token) {
    int fd = ConnectHttp(host, port);
    if (fd < 0) return false;

    JsonObj body;
    body.Str("account", account).Str("password", password);
    std::string bs = body.Dump();

    std::string req = fmt::format(
        "POST /api/login HTTP/1.1\r\n"
        "Host: {}\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: {}\r\n"
        "Connection: close\r\n\r\n{}",
        host, bs.size(), bs);

    if (send(fd, req.data(), req.size(), 0) != static_cast<ssize_t>(req.size())) {
        close(fd);
        return false;
    }

    std::string resp;
    bool ok = RecvHttpBody(fd, &resp);
    close(fd);
    if (!ok) return false;

    JsonDoc j;
    if (!JsonParse(resp, &j) || !j.IsObject()) return false;
    if (JsonGetInt64Or(j, "code", -1) != 0) return false;
    JsonVal data;
    if (!JsonGetObj(j, "data", &data) || !JsonGetInt64(data, "user_id", uid) ||
        !JsonGetString(data, "token", token)) {
        return false;
    }
    return true;
}

bool HttpWsTicket(const std::string& host, int port, const std::string& token,
                  std::string* ticket) {
    if (!ticket || token.empty()) return false;
    int fd = ConnectHttp(host, port);
    if (fd < 0) return false;

    std::string req = fmt::format(
        "POST /api/ws_ticket HTTP/1.1\r\n"
        "Host: {}\r\n"
        "Authorization: Bearer {}\r\n"
        "Content-Length: 0\r\n"
        "Connection: close\r\n\r\n",
        host, token);

    if (send(fd, req.data(), req.size(), 0) != static_cast<ssize_t>(req.size())) {
        close(fd);
        return false;
    }

    std::string resp;
    bool ok = RecvHttpBody(fd, &resp);
    close(fd);
    if (!ok) return false;

    JsonDoc j;
    if (!JsonParse(resp, &j) || !j.IsObject()) return false;
    if (JsonGetInt64Or(j, "code", -1) != 0) return false;
    JsonVal data;
    if (!JsonGetObj(j, "data", &data) || !JsonGetString(data, "ticket", ticket))
        return false;
    return !ticket->empty();
}

bool HttpJoinChatroom(const std::string& host, int port,
                      const std::string& token, int64_t room_id) {
    if (token.empty() || room_id <= 0) return false;
    int fd = ConnectHttp(host, port);
    if (fd < 0) return false;

    JsonObj body;
    body.I64("room_id", room_id);
    std::string bs = body.Dump();

    std::string req = fmt::format(
        "POST /api/chatroom/join HTTP/1.1\r\n"
        "Host: {}\r\n"
        "Authorization: Bearer {}\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: {}\r\n"
        "Connection: close\r\n\r\n{}",
        host, token, bs.size(), bs);

    if (send(fd, req.data(), req.size(), 0) != static_cast<ssize_t>(req.size())) {
        close(fd);
        return false;
    }

    std::string resp;
    bool ok = RecvHttpBody(fd, &resp);
    close(fd);
    if (!ok) return false;

    JsonDoc j;
    if (!JsonParse(resp, &j) || !j.IsObject()) return false;
    return JsonGetInt64Or(j, "code", -1) == 0;
}

bool HttpRegister(const std::string& host, int port, const std::string& account,
                  const std::string& password) {
    int fd = ConnectHttp(host, port);
    if (fd < 0) return false;

    JsonObj body;
    body.Str("account", account).Str("password", password).Str("name", account);
    std::string bs = body.Dump();

    std::string req = fmt::format(
        "POST /api/register HTTP/1.1\r\n"
        "Host: {}\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: {}\r\n"
        "Connection: close\r\n\r\n{}",
        host, bs.size(), bs);

    if (send(fd, req.data(), req.size(), 0) != static_cast<ssize_t>(req.size())) {
        close(fd);
        return false;
    }
    std::string resp;
    RecvHttpBody(fd, &resp);
    close(fd);
    return true;
}

// ============================================================================
// 入口
// ============================================================================

void PrintUsage(const char* prog) {
    std::cout << "用法: " << prog << " [选项]\n"
              << "  --logic-host HOST     Logic地址 (127.0.0.1)\n"
              << "  --logic-port PORT     Logic端口 (9101)\n"
              << "  --comet-host HOST     Comet地址 (127.0.0.1)\n"
              << "  --comet-port PORT     Comet端口 (9200)\n"
              << "  --connections N       连接数 (100)\n"
              << "  --workers N           线程数 (4)\n"
              << "  --messages N          每连接消息数 (1000)\n"
              << "  --connect-timeout SEC 建连等待上限 (30)\n"
              << "  --drain-timeout SEC   ACK排空等待上限 (30)\n"
              << "  --to-user ID          目标用户ID，单聊模式 (1)\n"
              << "  --room-id ID          房间ID，房间聊天模式 (0=禁用)\n"
              << "  --account PREFIX      账号前缀 (bench_)\n"
              << "  --password PWD        密码 (bench123)\n"
              << "  --auth ticket|token   WS 握手凭据，默认 ticket（HMAC 短票）\n"
              << "  --handshake-only      只测握手建连，不发业务消息\n"
              << "  --join-wait-ms MS     房间模式建连后等待 join 上报 (500)\n"
              << "  --catchup-timeout SEC ACK 后保持连接等扇出，0=不等 (0)\n"
              << "  --pipeline N          每连接未完成 ACK 上限，对齐 Comet "
                 "ws_upstream_inflight (32；0=不限制)\n";
}

int main(int argc, char* argv[]) {
    std::string logic_host = "127.0.0.1";
    int logic_port = 9101;
    std::string comet_host = "127.0.0.1";
    int comet_port = 9200;
    int connections = 100;
    int workers = 4;
    int messages = 1000;
    int connect_timeout_sec = 30;
    int drain_timeout_sec = 30;
    int to_user_id = 1;
    int room_id = 0;  // 0=单聊模式，>0=房间聊天模式
    std::string account_prefix = "bench_";
    std::string password = "bench123";
    std::string auth_mode = "token";
    bool handshake_only = false;
    int join_wait_ms = 500;
    int catchup_timeout_sec = 0;
    int pipeline = 32;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            return i + 1 < argc ? argv[++i] : "";
        };

        if (arg == "--logic-host")
            logic_host = next();
        else if (arg == "--logic-port")
            logic_port = std::stoi(next());
        else if (arg == "--comet-host")
            comet_host = next();
        else if (arg == "--comet-port")
            comet_port = std::stoi(next());
        else if (arg == "--connections")
            connections = std::stoi(next());
        else if (arg == "--workers")
            workers = std::stoi(next());
        else if (arg == "--messages")
            messages = std::stoi(next());
        else if (arg == "--connect-timeout")
            connect_timeout_sec = std::stoi(next());
        else if (arg == "--drain-timeout")
            drain_timeout_sec = std::stoi(next());
        else if (arg == "--to-user")
            to_user_id = std::stoi(next());
        else if (arg == "--room-id")
            room_id = std::stoi(next());
        else if (arg == "--account")
            account_prefix = next();
        else if (arg == "--password")
            password = next();
        else if (arg == "--auth")
            auth_mode = next();
        else if (arg == "--handshake-only")
            handshake_only = true;
        else if (arg == "--join-wait-ms")
            join_wait_ms = std::stoi(next());
        else if (arg == "--catchup-timeout")
            catchup_timeout_sec = std::stoi(next());
        else if (arg == "--pipeline")
            pipeline = std::stoi(next());
        else if (arg == "-h" || arg == "--help") {
            PrintUsage(argv[0]);
            return 0;
        }
    }

    if (auth_mode != "ticket" && auth_mode != "token") {
        std::cerr << "--auth 仅支持 ticket 或 token\n";
        return 1;
    }
    if (handshake_only) messages = 0;

    std::string mode =
        room_id > 0 ? fmt::format("房间聊天(room_id={})", room_id)
                    : fmt::format("单聊(to_user={})", to_user_id);
    std::cout << "========================================\n"
              << "   高性能异步WebSocket压测 (epoll)\n"
              << "========================================\n"
              << "Comet: " << comet_host << ":" << comet_port << "\n"
              << "模式: " << mode << "\n"
              << "鉴权: " << auth_mode
              << (handshake_only ? "  (handshake-only)\n" : "\n")
              << "连接数: " << connections << ", 线程数: " << workers << "\n"
              << "每连接消息: " << messages << "\n"
              << "每连接 pipeline: " << pipeline << "\n"
              << "预期总消息: " << (int64_t)connections * messages << "\n"
              << "========================================\n\n";

    // 1. 准备用户
    std::cout << "[1/3] 准备用户...\n";
    std::vector<std::string> ws_queries;
    ws_queries.reserve(connections);
    int ticket_ok = 0;
    int token_fallback = 0;
    int room_join_ok = 0;
    int room_join_fail = 0;

    for (int i = 0; i < connections; ++i) {
        std::string acc = fmt::format("{}{}", account_prefix, i);
        HttpRegister(logic_host, logic_port, acc, password);

        int64_t uid;
        std::string tok;
        if (HttpLogin(logic_host, logic_port, acc, password, &uid, &tok)) {
            if (room_id > 0) {
                if (HttpJoinChatroom(logic_host, logic_port, tok, room_id)) {
                    room_join_ok++;
                } else {
                    room_join_fail++;
                }
            }
            std::string query;
            if (auth_mode == "ticket") {
                std::string ticket;
                if (HttpWsTicket(logic_host, logic_port, tok, &ticket)) {
                    query = fmt::format("ticket={}", UrlEncode(ticket));
                    ticket_ok++;
                } else {
                    query = fmt::format("token={}", UrlEncode(tok));
                    token_fallback++;
                }
            } else {
                query = fmt::format("token={}", UrlEncode(tok));
            }
            ws_queries.push_back(query);
        }

        if ((i + 1) % 50 == 0 || i + 1 == connections) {
            std::cout << "\r  进度: " << (i + 1) << "/" << connections
                      << std::flush;
        }
    }
    std::cout << "\n  获得 " << ws_queries.size() << " 条握手凭据";
    if (auth_mode == "ticket") {
        std::cout << " (ticket=" << ticket_ok
                  << " token回退=" << token_fallback << ")";
    }
    if (room_id > 0) {
        std::cout << "\n  HTTP 订阅房间: ok=" << room_join_ok
                  << " fail=" << room_join_fail;
    }
    std::cout << "\n\n";

    if (ws_queries.empty()) {
        std::cerr << "无可用握手凭据\n";
        return 1;
    }

    // 2. 启动压测
    std::cout << "[2/3] 开始压测...\n\n";
    Stats stats;
    std::vector<std::unique_ptr<Worker>> ws;
    const std::string run_nonce = std::to_string(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    int per = (ws_queries.size() + workers - 1) / workers;
    int idx = 0;
    for (int w = 0; w < workers && idx < (int)ws_queries.size(); ++w) {
        std::vector<std::string> wt;
        for (int j = 0; j < per && idx < (int)ws_queries.size(); ++j)
            wt.push_back(ws_queries[idx++]);
        ws.push_back(std::make_unique<Worker>(w, comet_host, comet_port, wt,
                                              messages, to_user_id, room_id,
                                              &stats, handshake_only,
                                              run_nonce, pipeline));
    }

    for (auto& w : ws) w->Start();

    const int64_t expected = static_cast<int64_t>(ws_queries.size()) * messages;
    const auto connect_started = std::chrono::steady_clock::now();
    while (stats.conn_established.load() + stats.conn_failed.load() <
           static_cast<int64_t>(ws_queries.size())) {
        if (std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                          connect_started)
                .count() >= connect_timeout_sec) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    const int64_t established = stats.conn_established.load();
    if (established != static_cast<int64_t>(ws_queries.size())) {
        std::cerr << "建连未完成: established=" << established
                  << " expected=" << ws_queries.size() << "\n";
        for (auto& w : ws) w->Stop();
        return 1;
    }

    const double handshake_sec =
        std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                      connect_started)
            .count();

    if (handshake_only) {
        std::cout << "\n[3/3] 握手风暴结果\n"
                  << "========================================\n"
                  << "连接成功: " << established << "/"
                  << stats.conn_attempted.load() << "\n"
                  << "连接失败: " << stats.conn_failed.load() << "\n"
                  << "握手耗时: " << std::fixed << std::setprecision(2)
                  << handshake_sec << " s\n"
                  << "握手QPS: "
                  << (handshake_sec > 0
                          ? static_cast<int>(established / handshake_sec)
                          : 0)
                  << "\n"
                  << "鉴权: " << auth_mode
                  << "（ticket 路径不在 WS 线程同步打 Logic）\n"
                  << "========================================\n";
        for (auto& w : ws) w->Stop();
        return 0;
    }

    if (room_id > 0) {
        const auto join_started = std::chrono::steady_clock::now();
        const int join_ack_timeout_ms = std::max(join_wait_ms, 1000);
        while (stats.join_ack.load() < established) {
            const double ms =
                std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - join_started)
                    .count();
            std::cout << "\r  等待 chatroom_join ACK: sent="
                      << stats.join_sent.load() << " ack=" << stats.join_ack.load()
                      << "/" << established << "   " << std::flush;
            if (ms >= join_ack_timeout_ms) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        std::cout << "\n  join 帧 sent=" << stats.join_sent.load()
                  << " ack=" << stats.join_ack.load() << "/" << established
                  << "\n";
        if (stats.join_ack.load() < established) {
            std::cerr << "警告: 未收齐 chatroom_join ACK，Redis 房间路由可能为空，"
                         "随后消息会走 persist_only（无实时扇出）\n";
        }
        if (join_wait_ms > 0) {
            std::cout << "  再等待 ReportRoomJoin 写入 Redis " << join_wait_ms
                      << "ms\n";
            std::this_thread::sleep_for(std::chrono::milliseconds(join_wait_ms));
        }
    }
    std::cout << "  所有连接已建立，开始发送\n";
    const auto send_started = std::chrono::steady_clock::now();
    for (auto& w : ws) w->EnableSending();

    bool sending_done = false;
    auto send_finished = send_started;
    auto last_print = send_started;
    while (!sending_done) {
        // 10ms 判完成、0.5s 打进度：发送阶段计时误差从 0.5s 降到 10ms。
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        const auto now = std::chrono::steady_clock::now();
        const double sec = std::chrono::duration<double>(now - send_started).count();
        const int64_t sent = stats.msg_sent.load();
        const int64_t ack = stats.ack_recv.load();
        const int64_t errors = stats.error_recv.load();
        const int64_t pending = sent - ack - errors;
        sending_done = sent >= expected;
        if (sending_done) send_finished = now;
        if (sec > 120) break;
        if (!sending_done && now - last_print < std::chrono::milliseconds(500)) {
            continue;
        }
        last_print = now;

        std::cout << "\r[发送 " << std::fixed << std::setprecision(1) << sec
                  << "s] sent=" << sent << " ack=" << ack
                  << " error=" << errors << " pending=" << pending
                  << " EAGAIN=" << stats.send_eagain.load() << "   "
                  << std::flush;
    }

    std::cout << "\n  停止产生新消息，等待 ACK 排空\n";
    const auto drain_started = std::chrono::steady_clock::now();
    while (stats.ack_recv.load() + stats.error_recv.load() <
           stats.msg_sent.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        const auto now = std::chrono::steady_clock::now();
        const double drain_sec =
            std::chrono::duration<double>(now - drain_started).count();
        const int64_t pending = stats.msg_sent.load() - stats.ack_recv.load() -
                                stats.error_recv.load();
        std::cout << "\r[排空 " << std::fixed << std::setprecision(1)
                  << drain_sec << "s] pending=" << pending << "   "
                  << std::flush;
        if (drain_sec >= drain_timeout_sec) break;
    }

    const auto drain_finished = std::chrono::steady_clock::now();

    // ACK 只保证 Logic 已写入 Kafka。房间扇出还要等 Job→Comet，必须在关连接前等。
    auto catchup_finished = drain_finished;
    const int64_t fanout_want =
        (room_id > 0) ? stats.msg_sent.load() * established : 0;
    if (catchup_timeout_sec > 0 && fanout_want > 0) {
        std::cout << "\n  保持连接，等待房间扇出（期望其他下行帧 >= "
                  << fanout_want << "）\n";
        while (true) {
            const auto now = std::chrono::steady_clock::now();
            const double sec =
                std::chrono::duration<double>(now - drain_finished).count();
            const int64_t push = stats.push_recv.load();
            std::cout << "\r[扇出 " << std::fixed << std::setprecision(1) << sec
                      << "s] push_recv=" << push << " want=" << fanout_want
                      << "   " << std::flush;
            if (push >= fanout_want || sec >= catchup_timeout_sec) {
                catchup_finished = now;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        std::cout << "\n";
    }

    std::cout << "\n[3/3] 统计结果\n";
    for (auto& w : ws) w->Stop();

    const double send_sec =
        std::chrono::duration<double>(send_finished - send_started).count();
    const double drain_sec =
        std::chrono::duration<double>(drain_finished - drain_started).count();
    const double catchup_sec =
        std::chrono::duration<double>(catchup_finished - drain_finished).count();
    const double ack_total_sec =
        std::chrono::duration<double>(drain_finished - send_started).count();
    const int64_t sent = stats.msg_sent.load();
    const int64_t ack = stats.ack_recv.load();
    const int64_t errors = stats.error_recv.load();
    const int64_t pending = sent - ack - errors;
    const int64_t push = stats.push_recv.load();
    auto latencies = stats.Latencies();
    std::sort(latencies.begin(), latencies.end());

    std::cout << "\n========================================\n"
              << "              压测结果\n"
              << "========================================\n"
              << "连接成功: " << stats.conn_established.load() << "/"
              << stats.conn_attempted.load() << "\n"
              << "业务消息发送: " << sent << "\n"
              << "ACK: " << ack << "\n"
              << "业务错误: " << errors << "\n"
              << "未完成: " << pending << "\n"
              << "其他下行帧: " << push << "\n";
    if (room_id > 0) {
        std::cout << "join 发送/ACK: " << stats.join_sent.load() << "/"
                  << stats.join_ack.load() << "\n"
                  << "期望扇出帧: " << fanout_want << " (连接数 × 发送数)\n"
                  << "扇出阶段: " << std::fixed << std::setprecision(2)
                  << catchup_sec << " s\n";
    }
    std::cout << "无法匹配ACK: " << stats.unmatched_ack.load() << "\n"
              << "重复msg_id: " << stats.seq_dup.load() << "\n"
              << "EAGAIN数: " << stats.send_eagain.load() << "\n"
              << "发送错误: " << stats.send_errors.load() << "\n"
              << "发送字节: " << stats.bytes_sent.load() / 1024 << " KB\n"
              << "接收字节: " << stats.bytes_recv.load() / 1024 << " KB\n"
              << "发送阶段: " << std::fixed << std::setprecision(2) << send_sec
              << " s\n"
              << "排空阶段: " << drain_sec << " s\n"
              << "完整链路总耗时: " << ack_total_sec << " s\n"
              << "----------------------------------------\n"
              << "发送QPS: "
              << (send_sec > 0 ? static_cast<int>(sent / send_sec) : 0) << "\n"
              << "完成ACK QPS: "
              << (ack_total_sec > 0 ? static_cast<int>(ack / ack_total_sec) : 0)
              << "\n"
              << "ACK延迟 P50/P95/P99: "
              << Percentile(latencies, 0.50) / 1000.0 << "/"
              << Percentile(latencies, 0.95) / 1000.0 << "/"
              << Percentile(latencies, 0.99) / 1000.0 << " ms\n"
              << "========================================\n";

    return pending == 0 && errors == 0 && sent == expected &&
                   stats.seq_dup.load() == 0
               ? 0
               : 2;
}
