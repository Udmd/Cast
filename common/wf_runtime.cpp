#include "wf_runtime.h"

#include <mutex>

#include "workflow/WFGlobal.h"

namespace zvcast {

void InitWorkflowRuntime(int poller_threads, int handler_threads,
                         int compute_threads) {
    static std::once_flag once;
    std::call_once(once, [=]() {
        WFGlobalSettings settings = GLOBAL_SETTINGS_DEFAULT;
        settings.poller_threads = poller_threads > 0 ? poller_threads : 4;
        settings.handler_threads = handler_threads > 0 ? handler_threads : 64;
        settings.compute_threads = compute_threads > 0 ? compute_threads : 0;
        // 默认 200 会把 Comet→Logic 并发卡死（ACK 压测出现 transport_ok=false）。
        // 这是单地址连接上限，对 RPC / Redis / MySQL 都生效。
        settings.endpoint_params.max_connections = 4096;
        WORKFLOW_library_init(&settings);
    });
}

}  // namespace zvcast
