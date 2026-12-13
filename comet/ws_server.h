#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "config.h"
#include "conn_registry.h"
#include "conn_table.h"

namespace zvcast {

struct WsConnContext;
class LogicClient;
class ChatMessage;

// 多 loop WebSocket 接入。四条不变量（docs/2.0），基础版也不能简化：
//   1. 连接一生属于一条 loop：upgrade 时钉死 loop_index，之后不变。
//   2. 异步路径只拿不复用的 ConnToken，用 ConnTable::Resolve 找连接，绝不存 ws*。
//   3. 跨线程碰连接只走 loop->defer，在所属 loop 上 send。
//   4. loop 上不做同步 RPC：只 start() 异步任务，回调里再 defer 回来。
class WsServer {
   public:
    WsServer();
    ~WsServer();

    bool Start(const Config& cfg, LogicClient* logic, ConnRegistry* registry);
    void Stop();

    // 任意线程可调（Job → Comet RPC 线程）。按 loop 分组后逐条 defer。
    void PushToUsers(const ChatMessage& msg, const std::vector<int64_t>& user_ids);

   private:
    struct LoopSlot;

    void ThreadMain(LoopSlot* slot);
    void JoinLoops();
    void HandleOpen(LoopSlot* slot, const std::shared_ptr<WsConnContext>& ctx);
    void HandleClose(const std::shared_ptr<WsConnContext>& ctx);
    void HandleText(ConnToken token, int64_t user_id, const std::string& conn_id,
                    const std::string& payload);
    void SendText(ConnToken token, std::string payload);
    void SendTextMany(const std::vector<ConnRef>& targets,
                      std::shared_ptr<const std::string> payload);

    Config cfg_;                           // comet.conf 快照，Start 时拷入
    LogicClient* logic_{nullptr};          // Comet → Logic；禁止在 loop 上同步等
    ConnRegistry* registry_{nullptr};      // 本机 user → 连接索引
    std::atomic<bool> started_{false};     // Start 只成功一次
    std::atomic<bool> stopped_{false};     // Stop 可重入，后续调用只 join
    std::atomic<uint64_t> conn_id_counter_{0};  // 进程内 conn_id 序号
    std::string boot_id_;                  // 进程启动时间，拼进 conn_id 防重启撞号
    ConnTable conn_table_;                 // token → weak ctx + loop_index
    std::vector<std::unique_ptr<LoopSlot>> loops_;  // 一条 loop 一条 pthread
};

}  // namespace zvcast
