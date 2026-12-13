#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "conn_handle.h"

namespace zvcast {

// token → weak owner + 不可变 loop_index。异步路径只拿 token，
// Resolve 失败则发送跳过。连接实现细节留在 ws_server.cpp。
class ConnTable {
   public:
    struct Resolved {
        std::shared_ptr<void> owner;  // lock() 后的强引用；空表示已失效
        int loop_index{-1};           // 连接所属 uWS loop，一生不变

        explicit operator bool() const noexcept {
            return static_cast<bool>(owner);
        }
    };

    ConnToken Register(const std::shared_ptr<void>& owner, int loop_index) {
        if (!owner || loop_index < 0) return {};

        for (;;) {
            ConnToken token(NextValue());
            auto& shard = shards_[ShardIndex(token)];
            std::lock_guard<std::mutex> lock(shard.mutex);
            const auto inserted =
                shard.entries.emplace(token, Entry{owner, loop_index});
            if (inserted.second) return token;
        }
    }

    bool Unregister(ConnToken token) {
        if (!token) return false;
        auto& shard = shards_[ShardIndex(token)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        // 只删表项，不把 token 放回池子。
        return shard.entries.erase(token) != 0;
    }

    // 只 lock() weak；owner 已析构或已 Unregister 则返回空，调用方必须跳过。
    Resolved Resolve(ConnToken token) const {
        if (!token) return {};
        const auto& shard = shards_[ShardIndex(token)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        const auto it = shard.entries.find(token);
        if (it == shard.entries.end()) return {};
        return {it->second.owner.lock(), it->second.loop_index};
    }

    bool LoopIndex(ConnToken token, int* loop_index) const {
        if (!token || !loop_index) return false;
        const auto& shard = shards_[ShardIndex(token)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        const auto it = shard.entries.find(token);
        if (it == shard.entries.end()) return false;
        *loop_index = it->second.loop_index;
        return true;
    }

    size_t Size() const {
        size_t size = 0;
        for (const auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mutex);
            size += shard.entries.size();
        }
        return size;
    }

    std::vector<Resolved> Snapshot() const {
        std::vector<Resolved> result;
        for (const auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mutex);
            for (const auto& item : shard.entries) {
                auto owner = item.second.owner.lock();
                if (owner) {
                    result.push_back(
                        {std::move(owner), item.second.loop_index});
                }
            }
        }
        return result;
    }

   private:
    static constexpr size_t kShardCount = 64;

    struct Entry {
        std::weak_ptr<void> owner;  // 不延长连接寿命；析构后 Resolve 为空
        const int loop_index;       // 写入后不再改，下行靠它回到所属 loop
    };

    struct Shard {
        mutable std::mutex mutex;  // const 查询也要加锁
        std::unordered_map<ConnToken, Entry> entries;  // 本分片 token 表
    };

    static size_t ShardIndex(ConnToken token) {
        return std::hash<ConnToken>{}(token) % kShardCount;
    }

    // 只 fetch_add，跳过 0。号用尽是 2^64 的事；复用会让延迟回调打到新连接。
    uint64_t NextValue() {
        for (;;) {
            const uint64_t value =
                next_token_.fetch_add(1, std::memory_order_relaxed);
            if (value != 0) return value;
        }
    }

    std::array<Shard, kShardCount> shards_;  // 64 分片，避免百万连接抢一把锁
    std::atomic<uint64_t> next_token_{1};    // 下一个待发号；从不回绕复用
};

}  // namespace zvcast
