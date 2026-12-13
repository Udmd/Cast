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

// 本机 user → 连接索引。一个用户可以有多条连接（多标签页），每条都收推送。
// 热路径走本机表，不打 Redis。（房间索引在 v0.4 加回来。）
class ConnRegistry {
   public:
    void AddConn(int64_t user_id, const ConnHandle& hdl, int loop_index = -1);
    bool RemoveConn(const ConnHandle& hdl, int64_t user_id);
    std::vector<ConnRef> ConnsForUsers(const std::vector<int64_t>& user_ids) const;
    // O(连接数)，仅测试/诊断。热路径用 close 时带上的 user_id。
    int64_t UserIdForConn(const ConnHandle& hdl) const;

   private:
    static constexpr size_t kShardCount = 64;

    struct Shard {
        mutable std::mutex mutex;  // const 查询也要加锁
        std::unordered_map<int64_t, std::set<ConnHandle>> conns;  // user → tokens
        std::unordered_map<ConnHandle, int> loop_of;  // token → loop，供扇出分组
    };

    static size_t ShardIndex(int64_t user_id);

    std::array<Shard, kShardCount> shards_;  // 按 user_id 分片
};

}  // namespace zvcast
