#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "config.h"
#include "presence_batch.h"
#include "conn_registry.h"
#include "conn_table.h"
#include "rate_limit.h"
#include "ws_upgrade.h"

namespace zvcast {

struct WsConnContext;
class LogicClient;
class ChatMessage;

// 一次下行的目标用户。from_self=true 表示发给发送方自己的其它连接：
// 下行帧补 from_self=true，并排除上行来源连接 src_conn_id。
struct PushTarget {
    int64_t user_id{0};
    bool from_self{false};
};

// 多 loop WebSocket 接入。四条不变量（docs/2.0），基础版也不能简化：
//   1. 连接一生属于一条 loop：upgrade 时钉死 loop_index，之后不变。
//   2. 异步路径只拿不复用的 ConnToken，用 ConnTable::Resolve 找连接，绝不存 ws*。
//   3. 跨线程碰连接只走 loop->defer，在所属 loop 上 send。
//   4. loop 上不做同步 RPC：只 start() 异步任务，回调里再 defer 回来。
class WsServer {
   public:
    WsServer();
    ~WsServer();

    // fencing_token 为启动前 AcquireCometFence 获取的严格单调递增代次令牌，
    // 写入每条连接的 conn_id: {comet_id}:{fencing_token}:{seq}。
    bool Start(const Config& cfg, LogicClient* logic, ConnRegistry* registry,
               int64_t fencing_token = 0);
    void Stop();

    // 心跳线程调用：向各 loop defer 收集本 loop 已鉴权连接 (uid, conn_id) 快照。
    // 仅所属 loop 线程读 local_conns，不扫描全局 ConnTable / 不抢其分片锁。
    std::vector<PresenceConnEntry> SnapshotPresence();

    // 任意线程可调（Job → Comet RPC 线程）。按 loop 分组后逐条 defer。
    void PushToUsers(const ChatMessage& msg, const std::vector<PushTarget>& targets,
                     const std::string& src_comet_id,
                     const std::string& src_conn_id);
    void PushToUsers(const ChatMessage& msg, const std::vector<int64_t>& user_ids);
    // 聊天室本机扇出：发给本机该房间所有在线用户（含发送方连接）的全部连接。
    // 源 Comet 在 Logic ACK 后直接调用；其它 Comet 由 Job Push 调 PushToComet 进入。
    void PushToRoom(int64_t room_id, const ChatMessage& msg,
                    const std::string& src_comet_id,
                    const std::string& src_conn_id);
    // 全站广播：RPC 线程只按 loop 投递 pending_broadcasts（O(loop)），
    // 真正遍历各 loop 的 local_conns 并在所属 loop 下发。
    void PushToAll(const ChatMessage& msg);

    // read_sync 帧推给用户在本机的全部连接。
    void PushReadSync(int64_t user_id, const std::string& session_id,
                      int64_t read_seq, int64_t unread);
    // read_receipt 帧推给对端在本机的全部连接。
    void PushReadReceipt(int64_t user_id, const std::string& session_id,
                         int64_t reader, int64_t read_seq);
    // typing 帧推给目标用户在本机的全部连接。
    void PushTyping(int64_t user_id, const std::string& session_id,
                    int64_t from_user_id, int64_t to_user_id);

   private:
    struct LoopSlot;

    void ThreadMain(LoopSlot* slot);
    void JoinLoops();
    void HandleOpen(LoopSlot* slot, const std::shared_ptr<WsConnContext>& ctx);
    void HandleClose(const std::shared_ptr<WsConnContext>& ctx);
    void HandleText(ConnToken token, int64_t user_id, const std::string& conn_id,
                    const std::string& payload);
    void HandleChatroomJoin(ConnToken token, int64_t user_id,
                            const std::string& conn_id, int64_t room_id,
                            const std::string& client_msg_id);
    void HandleChatroomLeave(ConnToken token, int64_t user_id,
                             const std::string& conn_id, int64_t room_id);
    void DrainBroadcasts(LoopSlot* slot);
    void LocalAddConn(LoopSlot* slot, ConnToken token, int64_t user_id,
                      const std::string& conn_id);
    void LocalRemoveConn(LoopSlot* slot, ConnToken token);
    void SendText(ConnToken token, std::string payload);
    void SendTextMany(const std::vector<ConnRef>& targets,
                      std::shared_ptr<const std::string> payload,
                      const std::string& exclude_conn_id = {},
                      bool exclude_enabled = false);

    Config cfg_;                           // comet.conf 快照，Start 时拷入
    LogicClient* logic_{nullptr};          // Comet → Logic；禁止在 loop 上同步等
    ConnRegistry* registry_{nullptr};      // 本机 user → 连接索引
    std::atomic<bool> started_{false};     // Start 只成功一次
    std::atomic<bool> stopped_{false};     // Stop 可重入，后续调用只 join
    std::atomic<uint64_t> conn_id_counter_{0};  // 进程内 conn_id 序号
    int64_t fencing_token_{0};             // 本次启动代次令牌
    std::string fencing_token_str_;        // 写入 conn_id / Logic 校验
    ConnTable conn_table_;                 // token → weak ctx + loop_index
    std::vector<std::unique_ptr<LoopSlot>> loops_;  // 一条 loop 一条 pthread
    RateSpec handshake_spec_;              // 每 loop 分摊后的握手限速
    WsTicketReplayGuard ticket_replay_guard_;  // 本台 Comet 进程内短票防重放
};

}  // namespace zvcast
