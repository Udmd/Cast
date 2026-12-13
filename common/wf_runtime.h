#pragma once

namespace zvcast {

// 进程启动时调用一次。请求路径不使用 WFGoTask 时 compute 保持 0。
void InitWorkflowRuntime(int poller_threads = 4, int handler_threads = 64,
                         int compute_threads = 0);

}  // namespace zvcast
