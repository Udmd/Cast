#include "conn_registry.h"

#include <functional>
#include <utility>

namespace zvcast {

size_t ConnRegistry::ShardIndex(int64_t user_id) {
    return std::hash<int64_t>{}(user_id) % kShardCount;
}

size_t ConnRegistry::RoomShardIndex(int64_t room_id) {
    return std::hash<int64_t>{}(room_id) % kShardCount;
}

void ConnRegistry::AddConn(int64_t user_id, const ConnHandle& hdl,
                           int loop_index) {
    if (user_id <= 0 || !hdl) return;
    auto& shard = shards_[ShardIndex(user_id)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    shard.conns[user_id].insert(hdl);
    shard.loop_of[hdl] = loop_index;
}

bool ConnRegistry::RemoveConnImpl(const ConnHandle& hdl, int64_t user_id,
                                  std::vector<int64_t>* left_rooms) {
    if (left_rooms) left_rooms->clear();
    if (user_id <= 0 || !hdl) return false;
    std::vector<int64_t> rooms_left;
    {
        auto& shard = shards_[ShardIndex(user_id)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto it = shard.conns.find(user_id);
        if (it == shard.conns.end() || it->second.erase(hdl) == 0) {
            return false;
        }
        shard.loop_of.erase(hdl);
        if (!it->second.empty()) return true;
        shard.conns.erase(it);
        auto rit = shard.rooms.find(user_id);
        if (rit != shard.rooms.end()) {
            for (int64_t room_id : rit->second) {
                if (room_id > 0) rooms_left.push_back(room_id);
            }
            shard.rooms.erase(rit);
        }
    }
    // 锁顺序：先 user 分片，释放后再 room 分片，避免嵌套锁死。
    for (int64_t room_id : rooms_left) {
        auto& rshard = room_shards_[RoomShardIndex(room_id)];
        std::lock_guard<std::mutex> lock(rshard.mutex);
        auto it = rshard.users.find(room_id);
        if (it == rshard.users.end()) continue;
        it->second.erase(user_id);
        if (it->second.empty()) rshard.users.erase(it);
    }
    if (left_rooms) *left_rooms = std::move(rooms_left);
    return true;
}

std::vector<int64_t> ConnRegistry::RemoveConnAndRooms(const ConnHandle& hdl,
                                                      int64_t user_id) {
    std::vector<int64_t> left_rooms;
    RemoveConnImpl(hdl, user_id, &left_rooms);
    return left_rooms;
}

bool ConnRegistry::RemoveConn(const ConnHandle& hdl, int64_t user_id) {
    std::vector<int64_t> left_rooms;
    return RemoveConnImpl(hdl, user_id, &left_rooms);
}

std::vector<ConnRef> ConnRegistry::ConnsForUsers(
    const std::vector<int64_t>& user_ids) const {
    std::vector<ConnRef> conns;
    for (int64_t uid : user_ids) {
        if (uid <= 0) continue;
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

bool ConnRegistry::JoinRoom(int64_t user_id, int64_t room_id) {
    if (user_id <= 0 || room_id <= 0) return false;
    bool first = false;
    {
        auto& shard = shards_[ShardIndex(user_id)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto& rooms = shard.rooms[user_id];
        first = rooms.insert(room_id).second;
    }
    auto& rshard = room_shards_[RoomShardIndex(room_id)];
    std::lock_guard<std::mutex> lock(rshard.mutex);
    rshard.users[room_id].insert(user_id);
    return first;
}

bool ConnRegistry::LeaveRoom(int64_t user_id, int64_t room_id) {
    if (user_id <= 0 || room_id <= 0) return false;
    bool removed = false;
    {
        auto& shard = shards_[ShardIndex(user_id)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto it = shard.rooms.find(user_id);
        if (it != shard.rooms.end()) {
            removed = it->second.erase(room_id) > 0;
            if (it->second.empty()) shard.rooms.erase(it);
        }
    }
    if (!removed) return false;
    auto& rshard = room_shards_[RoomShardIndex(room_id)];
    std::lock_guard<std::mutex> lock(rshard.mutex);
    auto it = rshard.users.find(room_id);
    if (it != rshard.users.end()) {
        it->second.erase(user_id);
        if (it->second.empty()) rshard.users.erase(it);
    }
    return true;
}

bool ConnRegistry::UserInRoom(int64_t room_id, int64_t user_id) const {
    if (room_id <= 0 || user_id <= 0) return false;
    const auto& shard = shards_[ShardIndex(user_id)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.rooms.find(user_id);
    return it != shard.rooms.end() && it->second.count(room_id) > 0;
}

std::vector<int64_t> ConnRegistry::RoomsForUser(int64_t user_id) const {
    std::vector<int64_t> out;
    if (user_id <= 0) return out;
    const auto& shard = shards_[ShardIndex(user_id)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto it = shard.rooms.find(user_id);
    if (it == shard.rooms.end()) return out;
    out.assign(it->second.begin(), it->second.end());
    return out;
}

std::vector<ConnRef> ConnRegistry::ConnsInRoom(int64_t room_id) const {
    std::vector<ConnRef> out;
    if (room_id <= 0) return out;
    std::vector<int64_t> users;
    {
        const auto& rshard = room_shards_[RoomShardIndex(room_id)];
        std::lock_guard<std::mutex> lock(rshard.mutex);
        auto it = rshard.users.find(room_id);
        if (it == rshard.users.end()) return out;
        users.assign(it->second.begin(), it->second.end());
    }
    return ConnsForUsers(users);
}

std::unordered_map<int64_t, int64_t> ConnRegistry::RoomOnlineCounts() const {
    std::unordered_map<int64_t, int64_t> out;
    for (const auto& rshard : room_shards_) {
        std::lock_guard<std::mutex> lock(rshard.mutex);
        for (const auto& [room_id, users] : rshard.users) {
            if (room_id > 0 && !users.empty()) {
                out[room_id] = static_cast<int64_t>(users.size());
            }
        }
    }
    return out;
}

}  // namespace zvcast
