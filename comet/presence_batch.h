#pragma once

// 在线心跳分批与 Fail-Closed 纯函数（便于单测，不依赖 workflow/uWS）。
//
// - SplitPresenceHeartbeat：按 presence_renew_batch 切片；0 条连接也返回 1 批
//   （让空实例也能调用 RenewPresence 校验 fencing）。
// - ShouldFailClosed：按真实时间判断下一轮心跳是否已赶不上租约过期时刻：
//     now + heartbeat >= last_ok_sent + lease
//   一旦成立，Comet 必须在路由过期前主动退出并断开全部客户端。

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace zvcast {

constexpr int kDefaultPresenceRenewBatch = 1024;

struct PresenceConnEntry {
    int64_t user_id{0};
    std::string conn_id;
};

struct PresenceRoomEntry {
    int64_t room_id{0};
    int64_t online_count{0};
};

struct PresenceHeartbeat {
    std::string comet_id;
    std::string fencing_token;
    std::vector<PresenceConnEntry> conns;
    std::vector<PresenceRoomEntry> rooms;
};

struct PresenceBatch {
    std::vector<PresenceConnEntry> conns;
    std::vector<PresenceRoomEntry> rooms;
};

// 空连接也返回 1 批；房间快照只在第一批携带（避免重复刷新）。
// batch_size <= 0 时回退默认 1024。
inline std::vector<PresenceBatch> SplitPresenceHeartbeat(
    const PresenceHeartbeat& heartbeat,
    std::size_t batch_size = kDefaultPresenceRenewBatch) {
    const std::size_t effective =
        batch_size > 0 ? batch_size
                       : static_cast<std::size_t>(kDefaultPresenceRenewBatch);
    std::vector<PresenceBatch> batches;
    if (heartbeat.conns.empty()) {
        PresenceBatch batch;
        batch.rooms = heartbeat.rooms;
        batches.push_back(std::move(batch));
        return batches;
    }
    const std::size_t total = heartbeat.conns.size();
    batches.reserve((total + effective - 1) / effective);
    for (std::size_t offset = 0; offset < total; offset += effective) {
        const std::size_t end = std::min(total, offset + effective);
        PresenceBatch batch;
        batch.conns.assign(heartbeat.conns.begin() + offset,
                           heartbeat.conns.begin() + end);
        if (offset == 0) batch.rooms = heartbeat.rooms;
        batches.push_back(std::move(batch));
    }
    return batches;
}

// 仅按连接切片（供只需要 (uid, conn_id) 列表的调用方/测试使用）。
inline std::vector<std::vector<PresenceConnEntry>> SplitPresenceHeartbeat(
    const std::vector<PresenceConnEntry>& conns,
    std::size_t batch_size = kDefaultPresenceRenewBatch) {
    const std::size_t effective =
        batch_size > 0 ? batch_size
                       : static_cast<std::size_t>(kDefaultPresenceRenewBatch);
    std::vector<std::vector<PresenceConnEntry>> batches;
    if (conns.empty()) {
        batches.emplace_back();
        return batches;
    }
    for (std::size_t offset = 0; offset < conns.size(); offset += effective) {
        const std::size_t end = std::min(conns.size(), offset + effective);
        batches.emplace_back(conns.begin() + offset, conns.begin() + end);
    }
    return batches;
}

// now/last_ok_sent/heartbeat/lease 均为毫秒；按真实时间（单调时钟）计算。
inline bool ShouldFailClosed(int64_t now_ms, int64_t last_ok_sent_ms,
                      int64_t heartbeat_ms, int64_t lease_ms) {
    if (lease_ms <= 0) return true;
    if (heartbeat_ms < 0) heartbeat_ms = 0;
    return now_ms + heartbeat_ms >= last_ok_sent_ms + lease_ms;
}

}  // namespace zvcast
