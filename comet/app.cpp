#include "app.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "comet_push_service.h"
#include "conn_registry.h"
#include "discovery/registry.h"
#include "logging.h"
#include "logic_srpc_client.h"
#include "presence_batch.h"
#include "signal_handler.h"
#include "wf_runtime.h"
#include "ws_server.h"

namespace zvcast {
namespace {

int64_t CometSteadyMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// 启动期同步调用 AcquireCometFence（主线程等待 workflow 回调）。
bool AcquireFenceSync(LogicClient& logic, const std::string& comet_id,
                      int64_t* fencing_token, int timeout_ms = 6000) {
    struct State {
        std::mutex mu;
        std::condition_variable cv;
        bool done{false};
        bool ok{false};
        int64_t token{0};
    };
    auto state = std::make_shared<State>();
    logic.AcquireCometFence(
        comet_id, [state](bool ok, int64_t token) {
            std::lock_guard<std::mutex> lock(state->mu);
            state->done = true;
            state->ok = ok;
            state->token = token;
            state->cv.notify_all();
        });
    std::unique_lock<std::mutex> lock(state->mu);
    if (!state->cv.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                            [&] { return state->done; })) {
        return false;
    }
    if (!state->ok || state->token <= 0) return false;
    if (fencing_token) *fencing_token = state->token;
    return true;
}

struct RenewRoundResult {
    bool ok{false};
    bool stale{false};
    int code{0};
};

// 并发发送全部批次并等齐回调；任一 409 视为 stale fencing，立即 Fail-Closed。
RenewRoundResult SendRenewBatches(LogicClient& logic,
                                  const PresenceHeartbeat& heartbeat,
                                  const std::vector<PresenceBatch>& batches) {
    struct State {
        std::mutex mu;
        std::condition_variable cv;
        size_t pending{0};
        bool all_ok{true};
        bool stale{false};
        int last_code{0};
    };
    auto state = std::make_shared<State>();
    state->pending = batches.size();
    if (batches.empty()) {
        RenewRoundResult r;
        r.ok = true;
        return r;
    }
    for (const auto& batch : batches) {
        RenewPresenceRequest req;
        req.set_comet_id(heartbeat.comet_id);
        req.set_fencing_token(heartbeat.fencing_token);
        for (const auto& c : batch.conns) {
            auto* pc = req.add_conns();
            pc->set_user_id(c.user_id);
            pc->set_conn_id(c.conn_id);
        }
        for (const auto& r : batch.rooms) {
            auto* pr = req.add_rooms();
            pr->set_room_id(r.room_id);
            pr->set_online_count(r.online_count);
        }
        logic.RenewPresence(req, [state](bool ok, int code) {
            std::lock_guard<std::mutex> lock(state->mu);
            if (code == 409) state->stale = true;
            if (!ok) state->all_ok = false;
            state->last_code = code;
            if (state->pending > 0 && --state->pending == 0) {
                state->cv.notify_all();
            }
        });
    }
    bool completed = false;
    {
        std::unique_lock<std::mutex> lock(state->mu);
        constexpr int64_t kWaitTimeoutMs = 6000;
        completed = state->cv.wait_for(
            lock, std::chrono::milliseconds(kWaitTimeoutMs),
            [&] { return state->pending == 0; });
        if (!completed) {
            state->all_ok = false;
        }
        RenewRoundResult r;
        r.ok = completed && state->all_ok && !state->stale;
        r.stale = state->stale;
        r.code = state->last_code != 0 ? state->last_code : 503;
        return r;
    }
}

}  // namespace

int RunComet(const Config& cfg) {
    std::signal(SIGPIPE, SIG_IGN);
    if (cfg.ws_ticket_required && cfg.ws_ticket_secret.empty()) {
        LOG_ERROR(
            "Comet startup refused: ws_ticket_required=true requires non-empty "
            "ws_ticket_secret");
        return 1;
    }
    InitWorkflowRuntime(cfg.poller_threads, cfg.handler_threads,
                        cfg.compute_threads);

    LogicSrpcClient logic;
    if (!logic.Init(cfg)) {
        LOG_ERROR("LogicSrpcClient init failed");
        return 1;
    }

    ConnRegistry registry;
    WsServer ws;
    CometPushService push(&ws);

    // 严格启动顺序：1) 先起 Push :9205（Job 只连这个口）。
    if (!push.Start(cfg.listen_addr, cfg.comet_grpc_port)) {
        LOG_ERROR("Comet push start failed");
        return 1;
    }

    // 2) etcd 注册 Push 地址（CAS 独占；重复 comet_id 拒绝启动）。
    std::unique_ptr<discovery::Registry> naming;
    bool naming_registered = false;
    if (!cfg.etcd_endpoints.empty()) {
        naming = discovery::CreateRegistryFromConfig(cfg);
        const std::string host =
            cfg.advertise_host.empty() ? "127.0.0.1" : cfg.advertise_host;
        const std::string addr =
            host + ":" + std::to_string(cfg.comet_grpc_port);
        naming_registered =
            naming && naming->Register("comets", cfg.comet_id, addr);
        if (!naming_registered) {
            LOG_ERROR(
                "Comet registry register failed key={} addr={} strict={}",
                discovery::NamingKey(cfg.naming_prefix, "comets", cfg.comet_id),
                addr, cfg.registry_strict ? "true" : "false");
            if (cfg.registry_strict) {
                LOG_ERROR("Comet startup refused: registry_strict=true");
                push.Stop();
                return 1;
            }
            naming.reset();
        } else {
            LOG_INFO("Comet registered key={} addr={}", naming->Key(), addr);
        }
    }

    // 3) 监听外部 WS 前同步获取严格单调递增 fencing_token；失败拒绝启动 WS。
    int64_t fencing_token = 0;
    if (!AcquireFenceSync(logic, cfg.comet_id, &fencing_token)) {
        LOG_ERROR("Comet AcquireCometFence failed comet_id={}",
                  cfg.comet_id);
        if (naming) naming->Stop();
        push.Stop();
        return 1;
    }
    const std::string fencing_token_str = std::to_string(fencing_token);
    logic.SetFencingToken(fencing_token_str);
    LOG_INFO("Comet acquired fencing_token={} comet_id={}", fencing_token,
             cfg.comet_id);

    // 4) 再启动 WsServer（conn_id = comet_id:fencing_token:seq）。
    if (!ws.Start(cfg, &logic, &registry, fencing_token)) {
        LOG_ERROR("WsServer start failed");
        if (naming) naming->Stop();
        push.Stop();
        return 1;
    }

    // 5) 心跳线程：每 presence_heartbeat_ms 无锁收集各 loop local_conns 快照 +
    //    RoomOnlineCounts，分批并发 RenewPresence；按真实时间 Fail-Closed。
    const int64_t heartbeat_ms =
        cfg.presence_heartbeat_ms > 0 ? cfg.presence_heartbeat_ms : 10000;
    const int64_t lease_ms = static_cast<int64_t>(
                                 cfg.presence_lease_sec > 0
                                     ? cfg.presence_lease_sec
                                     : 30) *
                             1000;
    const std::size_t batch_size =
        cfg.presence_renew_batch > 0
            ? static_cast<std::size_t>(cfg.presence_renew_batch)
            : static_cast<std::size_t>(kDefaultPresenceRenewBatch);

    std::mutex hb_mu;
    std::condition_variable hb_cv;
    bool hb_stop = false;
    std::atomic<bool> presence_fatal{false};
    std::thread heartbeat([&]() {
        int64_t last_ok_sent = CometSteadyMs();
        int64_t next_tick = last_ok_sent;  // 启动后立刻发第一轮（含 fence 校验）
        while (true) {
            {
                std::unique_lock<std::mutex> lock(hb_mu);
                const int64_t now = CometSteadyMs();
                if (next_tick > now) {
                    if (hb_cv.wait_for(
                            lock, std::chrono::milliseconds(next_tick - now),
                            [&] { return hb_stop; })) {
                        break;
                    }
                } else if (hb_stop) {
                    break;
                }
            }
            if (hb_stop || ShutdownRequested()) break;

            const int64_t sent_at = CometSteadyMs();
            PresenceHeartbeat hb;
            hb.comet_id = cfg.comet_id;
            hb.fencing_token = fencing_token_str;
            hb.conns = ws.SnapshotPresence();
            const auto room_counts = registry.RoomOnlineCounts();
            hb.rooms.reserve(room_counts.size());
            for (const auto& [room_id, count] : room_counts) {
                if (room_id > 0) hb.rooms.push_back({room_id, count});
            }
            const auto batches = SplitPresenceHeartbeat(hb, batch_size);
            const RenewRoundResult round =
                SendRenewBatches(logic, hb, batches);
            if (round.stale) {
                LOG_ERROR(
                    "Comet presence fail-closed: stale comet fencing token "
                    "(409) comet_id={} fencing_token={}",
                    cfg.comet_id, fencing_token_str);
                presence_fatal.store(true, std::memory_order_release);
                break;
            }
            if (round.ok) {
                last_ok_sent = sent_at;
            } else {
                const int64_t now = CometSteadyMs();
                if (ShouldFailClosed(now, last_ok_sent, heartbeat_ms,
                                     lease_ms)) {
                    LOG_ERROR(
                        "Comet presence fail-closed: next heartbeat misses "
                        "lease now={} last_ok_sent={} heartbeat_ms={} "
                        "lease_ms={} code={}",
                        now, last_ok_sent, heartbeat_ms, lease_ms, round.code);
                    presence_fatal.store(true, std::memory_order_release);
                    break;
                }
                LOG_WARN(
                    "Comet presence renew failed code={} (last_ok_sent={})",
                    round.code, last_ok_sent);
            }
            const int64_t next = sent_at + heartbeat_ms;
            next_tick = next > CometSteadyMs() ? next : CometSteadyMs() + heartbeat_ms;
        }
    });

    InstallSignalHandler();
    bool lease_lost = false;
    bool fail_closed = false;
    while (!ShutdownRequested()) {
        if (presence_fatal.load(std::memory_order_acquire)) {
            fail_closed = true;
            break;
        }
        if (naming && naming_registered && !naming->Healthy()) {
            lease_lost = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    {
        std::lock_guard<std::mutex> lock(hb_mu);
        hb_stop = true;
    }
    hb_cv.notify_all();
    if (heartbeat.joinable()) heartbeat.join();

    // 先停 WS（不再接连接并断开全部客户端），再停 Push。
    if (fail_closed) {
        LOG_ERROR("Comet presence fail-closed, shutting down gracefully...");
    } else if (lease_lost) {
        LOG_ERROR("Comet registry lease lost, shutting down gracefully...");
    } else {
        LOG_INFO("Comet shutting down gracefully...");
    }
    ws.Stop();
    push.Stop();
    if (naming) naming->Stop();
    LOG_INFO("Comet shutdown complete");
    return 0;
}

}  // namespace zvcast
