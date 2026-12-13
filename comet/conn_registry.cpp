#include "conn_registry.h"

#include <functional>

namespace zvcast {

size_t ConnRegistry::ShardIndex(int64_t user_id) {
    return std::hash<int64_t>{}(user_id) % kShardCount;
}

void ConnRegistry::AddConn(int64_t user_id, const ConnHandle& hdl,
                           int loop_index) {
    if (user_id <= 0 || !hdl) return;
    auto& shard = shards_[ShardIndex(user_id)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    shard.conns[user_id].insert(hdl);
    shard.loop_of[hdl] = loop_index;
}

bool ConnRegistry::RemoveConn(const ConnHandle& hdl, int64_t user_id) {
    if (user_id <= 0 || !hdl) return false;
    auto& shard = shards_[ShardIndex(user_id)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.conns.find(user_id);
    if (it == shard.conns.end() || it->second.erase(hdl) == 0) return false;
    shard.loop_of.erase(hdl);
    if (it->second.empty()) shard.conns.erase(it);
    return true;
}

std::vector<ConnRef> ConnRegistry::ConnsForUsers(
    const std::vector<int64_t>& user_ids) const {
    std::vector<ConnRef> conns;
    for (int64_t uid : user_ids) {
        const auto& shard = shards_[ShardIndex(uid)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto it = shard.conns.find(uid);
        if (it == shard.conns.end()) continue;
        for (const ConnHandle& hdl : it->second) {
            auto loop_it = shard.loop_of.find(hdl);
            conns.push_back(
                {hdl, loop_it != shard.loop_of.end() ? loop_it->second : -1});
        }
    }
    return conns;
}

int64_t ConnRegistry::UserIdForConn(const ConnHandle& hdl) const {
    if (!hdl) return 0;
    for (const auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (const auto& entry : shard.conns) {
            if (entry.second.count(hdl)) return entry.first;
        }
    }
    return 0;
}

}  // namespace zvcast
