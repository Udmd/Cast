#include "logic_srpc_client.h"

#include "config.h"
#include "discovery/etcd_registry.h"
#include "discovery/registry.h"
#include "logging.h"
#include "wf_runtime.h"

#include "workflow/UpstreamManager.h"
#include "zvcast.srpc.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace zvcast {
namespace {

bool SplitHostPort(const std::string& addr, std::string* host,
                   unsigned short* port) {
    const auto pos = addr.rfind(':');
    if (pos == std::string::npos || pos == 0 || pos + 1 >= addr.size()) {
        return false;
    }
    *host = addr.substr(0, pos);
    try {
        const int p = std::stoi(addr.substr(pos + 1));
        if (p <= 0 || p > 65535) return false;
        *port = static_cast<unsigned short>(p);
    } catch (...) {
        return false;
    }
    return !host->empty();
}

std::string CanonicalTarget(const std::string& addr) {
    std::string host;
    unsigned short port = 0;
    if (!SplitHostPort(addr, &host, &port)) return {};
    return host + ":" + std::to_string(port);
}

// 一致性哈希 StickyKey 哈希：FNV-1a 32-bit，映射到 0..(2^31-1)。
unsigned int StickyHash(const char* path, const char* query,
                        const char* fragment) {
    std::string key = fragment ? fragment : "";
    if (key.empty()) {
        key = path ? path : "";
        if (query) key += query;
    }
    uint32_t h = 2166136261u;
    for (unsigned char c : key) {
        h ^= c;
        h *= 16777619u;
    }
    return static_cast<unsigned int>(h & 0x7fffffffu);
}

std::string UpstreamNameForNewClient() {
    static std::atomic<uint64_t> counter{0};
    const uint64_t n =
        counter.fetch_add(1, std::memory_order_relaxed) + 1;
    return "zvcast-logic-upstream-" + std::to_string(n);
}

// 会话/连接粘性键：同一会话/同一连接稳定落到同一 Logic。
std::string StickyKeyForRequest(const UpstreamMessageRequest& req) {
    if (!req.session_id().empty()) return "session:" + req.session_id();
    if (req.room_id() > 0) return "room:" + std::to_string(req.room_id());
    if (req.group_id() > 0) return "group:" + std::to_string(req.group_id());
    if (req.to_user_id() > 0) {
        int64_t a = req.from_user_id();
        int64_t b = req.to_user_id();
        if (a > 0) {
            if (a > b) std::swap(a, b);
            return "single:" + std::to_string(a) + ":" + std::to_string(b);
        }
        return "user:" + std::to_string(b);
    }
    if (!req.conn_id().empty()) return "conn:" + req.conn_id();
    return "default";
}

std::string StickyKeyForConn(const std::string& conn_id, int64_t uid) {
    if (!conn_id.empty()) return "conn:" + conn_id;
    if (uid > 0) return "user:" + std::to_string(uid);
    return "default";
}

}  // namespace

class LogicSrpcClient::Impl {
   public:
    std::string comet_id;
    std::string fencing_token;
    std::string upstream_name;
    std::unique_ptr<LogicService::SRPCClient> client;

    // 动态发现状态
    bool dynamic{false};
    std::unique_ptr<discovery::EtcdClient> etcd;
    std::string naming_prefix{discovery::kDefaultNamingPrefix};
    int refresh_ms{5000};
    std::thread refresh_thread;
    std::mutex stop_mu;
    std::condition_variable stop_cv;
    bool stop{false};

    mutable std::mutex targets_mu;
    std::vector<std::string> targets;
    std::mutex refresh_mu;  // 串行化 RefreshTargets（启动/后台线程/测试）

    // 在途 RPC 计数：析构时等待回调结束，避免删除 upstream 时还有任务在选路。
    std::atomic<int> inflight{0};
    std::mutex inflight_mu;
    std::condition_variable inflight_cv;

    template <typename Req, typename Resp, typename Create>
    void Call(Create create, const Req& req, const std::string& sticky_key,
              int timeout_ms, bool require_ok,
              std::function<void(bool, Resp)> cb) {
        if (!client) {
            if (cb) cb(false, Resp());
            return;
        }
        inflight.fetch_add(1, std::memory_order_acq_rel);
        auto* task = (client.get()->*create)(
            [this, require_ok, cb = std::move(cb)](
                Resp* reply, srpc::RPCContext* ctx) mutable {
                const bool transport_ok = ctx && ctx->success();
                Resp resp;
                if (transport_ok && reply) resp = std::move(*reply);
                const bool ok =
                    require_ok
                        ? transport_ok && resp.error().code() == 0
                        : transport_ok;
                if (cb) cb(ok, std::move(resp));
                if (inflight.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    std::lock_guard<std::mutex> lock(inflight_mu);
                    inflight_cv.notify_all();
                }
            });
        if (!sticky_key.empty()) task->set_uri_fragment(sticky_key);
        task->set_receive_timeout(timeout_ms);
        task->set_send_timeout(timeout_ms);
        task->serialize_input(&req);
        task->start();
    }

    bool InitUpstreamAndClient(const std::vector<std::string>& initial_targets) {
        upstream_name = UpstreamNameForNewClient();
        if (UpstreamManager::upstream_create_consistent_hash(
                upstream_name, StickyHash) != 0) {
            LOG_ERROR("LogicSrpcClient create consistent hash upstream failed: {}",
                      upstream_name);
            return false;
        }
        unsigned short default_port = 9100;
        for (const auto& target : initial_targets) {
            std::string host;
            unsigned short port = 0;
            if (!SplitHostPort(target, &host, &port)) {
                LOG_ERROR("invalid logic target '{}'", target);
                UpstreamManager::upstream_delete(upstream_name);
                upstream_name.clear();
                return false;
            }
            if (UpstreamManager::upstream_add_server(upstream_name, target) != 0) {
                LOG_ERROR("LogicSrpcClient add server failed: {}", target);
                UpstreamManager::upstream_delete(upstream_name);
                upstream_name.clear();
                return false;
            }
            default_port = port;
        }
        srpc::RPCClientParams params = srpc::RPC_CLIENT_PARAMS_DEFAULT;
        // host 为 upstream 名称（非数字 IP），任务选路时由 workflow 解析到具体节点。
        params.host = upstream_name;
        params.port = default_port;
        params.task_params.retry_max = 0;
        client = std::make_unique<LogicService::SRPCClient>(&params);
        {
            std::lock_guard<std::mutex> lock(targets_mu);
            targets = initial_targets;
        }
        return true;
    }

    bool InitStatic(const std::string& target, const std::string& cid) {
        comet_id = cid;
        const std::string canonical = CanonicalTarget(target);
        if (canonical.empty()) {
            LOG_ERROR("invalid logic_grpc_target '{}'", target);
            return false;
        }
        if (!InitUpstreamAndClient({canonical})) return false;
        LOG_INFO("LogicSrpcClient static target={} upstream=zvcast-consistent-hash",
                 canonical);
        return true;
    }

    bool InitDynamic(const Config& cfg) {
        comet_id = cfg.comet_id;
        naming_prefix = discovery::NormalizeNamingPrefix(cfg.naming_prefix);
        refresh_ms = cfg.logic_refresh_ms > 0 ? cfg.logic_refresh_ms : 5000;
        etcd = std::make_unique<discovery::EtcdClient>(
            cfg.etcd_endpoints, cfg.etcd_request_timeout_ms);
        if (!etcd->Valid()) {
            LOG_ERROR("LogicSrpcClient invalid etcd_endpoints '{}'",
                      cfg.etcd_endpoints);
            return false;
        }
        dynamic = true;
        if (!InitUpstreamAndClient({})) return false;
        // 启动时先同步拉一次；etcd 暂不可达时保留空表，后台线程继续重试。
        RefreshTargets();
        refresh_thread = std::thread([this]() { RefreshLoop(); });
        LOG_INFO("LogicSrpcClient discovery enabled etcd={} prefix={} refresh_ms={}",
                 etcd->Endpoints(), naming_prefix, refresh_ms);
        return true;
    }

    void RefreshLoop() {
        std::unique_lock<std::mutex> lock(stop_mu);
        while (!stop) {
            stop_cv.wait_for(lock, std::chrono::milliseconds(refresh_ms),
                             [this] { return stop; });
            if (stop) break;
            lock.unlock();
            RefreshTargets();
            lock.lock();
        }
    }

    bool RefreshTargets() {
        if (!dynamic || !etcd) return false;
        std::lock_guard<std::mutex> refresh_lock(refresh_mu);
        const std::string prefix =
            discovery::NamingServicePrefix(naming_prefix, "logic");
        std::vector<discovery::EtcdKv> kvs;
        if (!etcd->RangePrefix(prefix, &kvs)) {
            LOG_WARN("Logic discovery refresh failed prefix={}", prefix);
            return false;
        }
        std::set<std::string> seen;
        std::vector<std::string> new_targets;
        for (const auto& kv : kvs) {
            std::string owner;
            std::string addr;
            if (!discovery::DecodeInstanceValue(kv.value, &owner, &addr)) {
                LOG_WARN("Logic discovery ignore invalid value key={}", kv.key);
                continue;
            }
            const std::string canonical = CanonicalTarget(addr);
            if (canonical.empty()) {
                LOG_WARN("Logic discovery ignore invalid addr key={} addr={}",
                         kv.key, addr);
                continue;
            }
            if (seen.insert(canonical).second) {
                new_targets.push_back(canonical);
            }
        }
        std::sort(new_targets.begin(), new_targets.end());
        std::vector<std::string> old_targets;
        {
            std::lock_guard<std::mutex> lock(targets_mu);
            if (targets == new_targets) return true;  // 目标未变：noop
            old_targets = targets;
            targets = new_targets;
        }
        const std::set<std::string> old_set(old_targets.begin(),
                                            old_targets.end());
        const std::set<std::string> new_set(new_targets.begin(),
                                            new_targets.end());
        int added = 0;
        int removed = 0;
        for (const auto& addr : old_set) {
            if (new_set.count(addr)) continue;
            const int removed_n =
                UpstreamManager::upstream_remove_server(upstream_name, addr);
            if (removed_n >= 0) {
                ++removed;
            } else {
                LOG_WARN("Logic upstream remove failed addr={}", addr);
            }
        }
        for (const auto& addr : new_targets) {
            if (old_set.count(addr)) continue;
            if (UpstreamManager::upstream_add_server(upstream_name, addr) == 0) {
                ++added;
            } else {
                LOG_ERROR("Logic upstream add failed addr={}", addr);
            }
        }
        LOG_INFO("Logic upstream refreshed targets={} added={} removed={}",
                 new_targets.size(), added, removed);
        return true;
    }

    void Shutdown() {
        {
            std::lock_guard<std::mutex> lock(stop_mu);
            stop = true;
        }
        stop_cv.notify_all();
        if (refresh_thread.joinable()) refresh_thread.join();
        // 等待在途 RPC 回调结束再销毁 upstream/client。
        while (inflight.load(std::memory_order_acquire) > 0) {
            std::unique_lock<std::mutex> lock(inflight_mu);
            inflight_cv.wait_for(lock, std::chrono::milliseconds(100),
                                 [this] {
                                     return inflight.load(
                                                std::memory_order_acquire) == 0;
                                 });
        }
        client.reset();
        if (!upstream_name.empty()) {
            UpstreamManager::upstream_delete(upstream_name);
            upstream_name.clear();
        }
    }
};

LogicSrpcClient::LogicSrpcClient() : impl_(std::make_unique<Impl>()) {}
LogicSrpcClient::~LogicSrpcClient() {
    if (impl_) impl_->Shutdown();
}

bool LogicSrpcClient::Init(const std::string& target, const std::string& comet_id) {
    InitWorkflowRuntime();
    return impl_->InitStatic(target, comet_id);
}

bool LogicSrpcClient::Init(const Config& cfg) {
    InitWorkflowRuntime();
    if (cfg.etcd_endpoints.empty()) {
        return impl_->InitStatic(cfg.logic_grpc_target, cfg.comet_id);
    }
    return impl_->InitDynamic(cfg);
}

std::vector<std::string> LogicSrpcClient::CurrentTargets() const {
    std::lock_guard<std::mutex> lock(impl_->targets_mu);
    return impl_->targets;
}

bool LogicSrpcClient::RefreshTargets() {
    return impl_->RefreshTargets();
}

void LogicSrpcClient::VerifyToken(const std::string& token,
                                  const std::string& conn_id,
                                  std::function<void(bool ok, int64_t uid)> cb) {
    if (token.empty() || !impl_->client) {
        if (cb) cb(false, 0);
        return;
    }
    VerifyTokenRequest req;
    req.set_token(token);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    req.set_fencing_token(impl_->fencing_token);
    const std::string sticky =
        conn_id.empty() ? "verify:" + token : StickyKeyForConn(conn_id, 0);
    impl_->Call<VerifyTokenRequest, VerifyTokenReply>(
        &LogicService::SRPCClient::create_VerifyToken_task, req, sticky, 2000,
        true, [cb = std::move(cb)](bool ok, VerifyTokenReply resp) {
            if (cb) cb(ok && resp.user_id() > 0, resp.user_id());
        });
}

bool LogicSrpcClient::SendUpstream(
    const UpstreamMessageRequest& request,
    std::function<void(bool ok, UpstreamMessageReply reply)> cb) {
    if (!impl_->client) return false;
    const std::string sticky = StickyKeyForRequest(request);
    impl_->Call<UpstreamMessageRequest, UpstreamMessageReply>(
        &LogicService::SRPCClient::create_SendUpstreamMessage_task, request,
        sticky, 8000, true, std::move(cb));
    return true;
}

void LogicSrpcClient::ReportOnline(int64_t uid, const std::string& conn_id,
                                   const std::string& fencing_token,
                                   std::function<void(bool ok)> cb) {
    if (uid <= 0 || !impl_->client) {
        if (cb) cb(false);
        return;
    }
    VerifyTokenRequest req;
    req.set_user_id(uid);
    req.set_fencing_token(fencing_token.empty() ? impl_->fencing_token
                                                 : fencing_token);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    impl_->Call<VerifyTokenRequest, VerifyTokenReply>(
        &LogicService::SRPCClient::create_VerifyToken_task, req,
        StickyKeyForConn(conn_id, uid), 2000, true,
        [cb = std::move(cb)](bool ok, VerifyTokenReply resp) {
            if (cb) cb(ok && resp.user_id() > 0);
        });
}

void LogicSrpcClient::ReportOffline(int64_t uid, const std::string& conn_id,
                                    std::function<void(bool ok)> cb) {
    if (!impl_->client) {
        if (cb) cb(false);
        return;
    }
    UserOfflineRequest req;
    req.set_user_id(uid);
    req.set_comet_id(impl_->comet_id);
    req.set_conn_id(conn_id);
    impl_->Call<UserOfflineRequest, SimpleReply>(
        &LogicService::SRPCClient::create_UserOffline_task, req,
        StickyKeyForConn(conn_id, uid), 2000, false,
        [cb = std::move(cb)](bool ok, SimpleReply) {
            if (cb) cb(ok);
        });
}

void LogicSrpcClient::ReportRoomJoin(int64_t user_id, int64_t room_id,
                                     const std::string& comet_id,
                                     const std::string& conn_id,
                                     std::function<void(int code)> cb) {
    if (!impl_->client) {
        if (cb) cb(503);
        return;
    }
    ReportRoomJoinRequest req;
    req.set_user_id(user_id);
    req.set_room_id(room_id);
    req.set_comet_id(comet_id);
    req.set_conn_id(conn_id);
    req.set_fencing_token(impl_->fencing_token);
    impl_->Call<ReportRoomJoinRequest, ReportRoomJoinReply>(
        &LogicService::SRPCClient::create_ReportRoomJoin_task, req,
        StickyKeyForConn(conn_id, user_id), 8000, false,
        [cb = std::move(cb)](bool transport_ok, ReportRoomJoinReply reply) {
            int code = 0;
            if (!transport_ok) {
                code = 503;
            } else {
                code = reply.error().code();
            }
            if (cb) cb(code);
        });
}

void LogicSrpcClient::ReportRoomLeave(int64_t user_id, int64_t room_id,
                                      const std::string& comet_id,
                                      const std::string& conn_id,
                                      std::function<void(int code)> cb) {
    if (!impl_->client) {
        if (cb) cb(503);
        return;
    }
    ReportRoomLeaveRequest req;
    req.set_user_id(user_id);
    req.set_room_id(room_id);
    req.set_comet_id(comet_id);
    req.set_conn_id(conn_id);
    req.set_fencing_token(impl_->fencing_token);
    impl_->Call<ReportRoomLeaveRequest, SimpleReply>(
        &LogicService::SRPCClient::create_ReportRoomLeave_task, req,
        StickyKeyForConn(conn_id, user_id), 8000, false,
        [cb = std::move(cb)](bool transport_ok, SimpleReply reply) {
            int code = 0;
            if (!transport_ok) {
                code = 503;
            } else {
                code = reply.error().code();
            }
            if (cb) cb(code);
        });
}

void LogicSrpcClient::AcquireCometFence(
    const std::string& comet_id,
    std::function<void(bool ok, int64_t fencing_token)> cb) {
    if (comet_id.empty() || !impl_->client) {
        if (cb) cb(false, 0);
        return;
    }
    AcquireCometFenceRequest req;
    req.set_comet_id(comet_id);
    impl_->Call<AcquireCometFenceRequest, AcquireCometFenceReply>(
        &LogicService::SRPCClient::create_AcquireCometFence_task, req,
        "comet:" + comet_id, 5000, false,
        [cb = std::move(cb)](bool transport_ok,
                             AcquireCometFenceReply reply) {
            const bool ok = transport_ok && reply.error().code() == 0 &&
                            reply.fencing_token() > 0;
            if (cb) cb(ok, ok ? reply.fencing_token() : int64_t{0});
        });
}

void LogicSrpcClient::RenewPresence(const RenewPresenceRequest& req,
                                    std::function<void(bool ok, int code)> cb) {
    if (!impl_->client) {
        if (cb) cb(false, 503);
        return;
    }
    const std::string sticky =
        req.comet_id().empty() ? "presence" : "comet:" + req.comet_id();
    impl_->Call<RenewPresenceRequest, RenewPresenceReply>(
        &LogicService::SRPCClient::create_RenewPresence_task, req, sticky, 5000,
        false, [cb = std::move(cb)](bool transport_ok,
                                    RenewPresenceReply reply) {
            const int code =
                transport_ok ? reply.error().code() : 503;
            if (cb) cb(transport_ok && code == 0, code);
        });
}

void LogicSrpcClient::SetFencingToken(const std::string& fencing_token) {
    impl_->fencing_token = fencing_token;
}

}  // namespace zvcast
