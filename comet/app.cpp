#include "app.h"

#include <chrono>
#include <csignal>
#include <thread>

#include "comet_push_service.h"
#include "conn_registry.h"
#include "logging.h"
#include "logic_srpc_client.h"
#include "signal_handler.h"
#include "wf_runtime.h"
#include "ws_server.h"

namespace zvcast {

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
    if (!logic.Init(cfg.logic_grpc_target, cfg.comet_id)) {
        LOG_ERROR("LogicSrpcClient init failed");
        return 1;
    }

    // 启动顺序：先起 Push :9205（Job 只连这个口），再开 WS :9200 接浏览器。
    ConnRegistry registry;
    WsServer ws;
    CometPushService push(&ws);
    if (!push.Start(cfg.listen_addr, cfg.comet_grpc_port)) {
        LOG_ERROR("Comet push start failed");
        return 1;
    }
    if (!ws.Start(cfg, &logic, &registry)) {
        LOG_ERROR("WsServer start failed");
        push.Stop();
        return 1;
    }

    InstallSignalHandler();
    while (!ShutdownRequested()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    // 先停 WS（不再接连接），再停 Push。kill -9 时这些都不会跑：
    // Redis 里的 route 会残留，推送打向已死节点（缺口 G5，v0.7 用租约修）。
    LOG_INFO("Comet shutting down gracefully...");
    ws.Stop();
    push.Stop();
    LOG_INFO("Comet shutdown complete");
    return 0;
}

}  // namespace zvcast
