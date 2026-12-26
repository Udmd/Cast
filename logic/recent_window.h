#pragma once

// 会话历史热窗口纯函数：裁剪边界、历史合并与分页、limit 保护。
// Redis key: session:<sid>:recent（ZSET, score=msg_seq, member=序列化 ChatMessage）
//            session:<sid>:recent_acked（STRING, Job 已落盘水位）

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "model.h"

namespace zvcast {

inline constexpr int kDefaultHistoryLimit = 20;
inline constexpr int kMaxHistoryLimit = 100;

// 热窗口只覆盖单聊和聊天室；群聊/广播（msg_seq=0）不入窗。
inline bool IsRecentWindowSession(std::string_view session_id) {
    return (session_id.starts_with("single:") && session_id.size() > 7) ||
           (session_id.starts_with("room:") && session_id.size() > 5);
}

inline int NormalizeHistoryLimit(int limit) {
    if (limit <= 0) return kDefaultHistoryLimit;
    return std::min(limit, kMaxHistoryLimit);
}

// 安全裁窗上界：只删除已落盘水位之前的旧消息（score <= acked - keep），
// 保留最近 keep 条已落盘消息以及所有尚未落盘（score > acked）的消息。
// keep <= 0 表示关闭热窗口，返回 0 不裁剪。
inline int64_t RecentTrimUpperBound(int64_t recent_acked, int64_t keep) {
    if (recent_acked <= 0 || keep <= 0) return 0;
    return recent_acked > keep ? recent_acked - keep : 0;
}

// 按 msg_seq 归并去重：同一 seq 以 recent（Redis）覆盖 mysql；
// anchor_seq > 0 时只保留 msg_seq < anchor_seq；取最新 limit 条后按 msg_seq 升序返回。
inline std::vector<Message> MergeHistoryMessages(
    const std::vector<Message>& mysql_messages,
    const std::vector<Message>& recent_messages, int64_t anchor_seq,
    int limit) {
    limit = NormalizeHistoryLimit(limit);
    std::map<int64_t, Message> by_seq;
    for (const auto& m : mysql_messages) {
        if (m.msg_seq <= 0) continue;
        if (anchor_seq > 0 && m.msg_seq >= anchor_seq) continue;
        by_seq[m.msg_seq] = m;
    }
    for (const auto& m : recent_messages) {
        if (m.msg_seq <= 0) continue;
        if (anchor_seq > 0 && m.msg_seq >= anchor_seq) continue;
        by_seq[m.msg_seq] = m;  // Redis 热窗口覆盖 MySQL 旧行
    }
    std::vector<Message> out;
    out.reserve(std::min<size_t>(by_seq.size(), static_cast<size_t>(limit)));
    // map 按 seq 升序；从尾部取最新 limit 条，再翻回升序。
    auto it = by_seq.rbegin();
    for (; it != by_seq.rend() && static_cast<int>(out.size()) < limit; ++it) {
        out.push_back(it->second);
    }
    std::reverse(out.begin(), out.end());
    return out;
}

// 进程内失败计数；日志里同时带 zvcast_recent_window_fail 便于检索/后续接指标。
inline std::atomic<uint64_t>& RecentWindowFailCounter() {
    static std::atomic<uint64_t> counter{0};
    return counter;
}
inline void RecordRecentWindowFail() {
    RecentWindowFailCounter().fetch_add(1, std::memory_order_relaxed);
}
inline uint64_t RecentWindowFailCount() {
    return RecentWindowFailCounter().load(std::memory_order_relaxed);
}

}  // namespace zvcast
