#pragma once

#include <array>
#include <cstdint>
#include <mutex>
#include <set>
#include <unordered_map>
#include <vector>

#include "conn_handle.h"

namespace zvcast {

// 扇出用的轻量引用：token + 不可变 loop_index，避免热路径再锁 ConnTable。
struct ConnRef {
    ConnHandle token;    // 本机连接令牌
    int loop_index{-1};  // 所属 uWS loop；未知时为 -1，发送前再查表
};

// 本机 user → 连接索引 + 用户级房间在线索引。
//   - user 分片（64）：user → 连接集合 / conn→loop；user → 已加入房间集合。
//   - room 分片（64）：room → 在线用户集合（同一用户多条连接共享在房状态）。
// 在线人数按用户去重；ConnsInRoom 展开为所有用户在本机的全部连接（带 loop_index）。
// 最后一条连接 RemoveConn/RemoveConnAndRooms 时自动退出该用户加入的全部房间。
class ConnRegistry {
   public:
    void AddConn(int64_t user_id, const ConnHandle& hdl, int loop_index = -1);
    bool RemoveConn(const ConnHandle& hdl, int64_t user_id);
    // 同 RemoveConn，但若这是该用户在本机的最后一条连接，返回自动退出的房间列表。
    std::vector<int64_t> RemoveConnAndRooms(const ConnHandle& hdl,
                                            int64_t user_id);
    std::vector<ConnRef> ConnsForUsers(const std::vector<int64_t>& user_ids) const;
    // O(连接数)，仅测试/诊断。热路径用 close 时带上的 user_id。
    int64_t UserIdForConn(const ConnHandle& hdl) const;

    // ---- 用户级房间在线索引 ----
    // 返回 true 表示该用户此前不在该房间（首次入房）。
    bool JoinRoom(int64_t user_id, int64_t room_id);
    // 返回 true 表示该用户此前在房（本次退出）。
    bool LeaveRoom(int64_t user_id, int64_t room_id);
    bool UserInRoom(int64_t room_id, int64_t user_id) const;
    std::vector<int64_t> RoomsForUser(int64_t user_id) const;
    // 房间内所有在线用户在本机的全部连接（带 loop_index）。
    std::vector<ConnRef> ConnsInRoom(int64_t room_id) const;
    // 本机各房间在线用户数（按 user_id 去重）。
    std::unordered_map<int64_t, int64_t> RoomOnlineCounts() const;

   private:
    static constexpr size_t kShardCount = 64;

    struct UserShard {
        mutable std::mutex mutex;  // const 查询也要加锁
        std::unordered_map<int64_t, std::set<ConnHandle>> conns;  // user → tokens
        std::unordered_map<ConnHandle, int> loop_of;  // token → loop，供扇出分组
        std::unordered_map<int64_t, std::set<int64_t>> rooms;  // user → rooms
    };
    struct RoomShard {
        mutable std::mutex mutex;
        std::unordered_map<int64_t, std::set<int64_t>> users;  // room → users
    };

    bool RemoveConnImpl(const ConnHandle& hdl, int64_t user_id,
                        std::vector<int64_t>* left_rooms);
    static size_t ShardIndex(int64_t user_id);
    static size_t RoomShardIndex(int64_t room_id);

    std::array<UserShard, kShardCount> shards_;       // 按 user_id 分片
    std::array<RoomShard, kShardCount> room_shards_;  // 按 room_id 分片
};

}  // namespace zvcast
