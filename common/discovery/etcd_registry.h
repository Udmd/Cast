#pragma once

// etcd v3 HTTP/JSON 客户端与独占租约注册实现。
//
// 只依赖 POSIX socket + workflow/json_parser，不依赖 etcd 客户端库；
// 所有方法同步阻塞，适合启动注册与后台 KeepAlive/刷新线程。

#include "discovery/registry.h"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace zvcast::discovery {

// etcd kv 条目（原始字段）。
struct EtcdKv {
    std::string key;
    std::string value;
    int64_t create_revision{0};
    int64_t mod_revision{0};
    int64_t version{0};
    int64_t lease{0};
};

// 同步 etcd v3 HTTP/JSON 客户端。endpoints 逗号分隔，支持 http://host:port 或
// 裸 host:port；请求在多个 endpoint 间自动故障转移。
class EtcdClient {
   public:
    explicit EtcdClient(const std::string& endpoints,
                        int timeout_ms = 2000);
    ~EtcdClient();

    EtcdClient(const EtcdClient&) = delete;
    EtcdClient& operator=(const EtcdClient&) = delete;

    bool Valid() const;
    std::string Endpoints() const;

    // ---- lease ----
    bool LeaseGrant(int ttl_sec, int64_t* lease_id);
    bool LeaseKeepAlive(int64_t lease_id, int64_t* ttl_sec);
    bool LeaseRevoke(int64_t lease_id);

    // ---- kv ----
    bool Range(const std::string& key, std::vector<EtcdKv>* out);
    bool RangePrefix(const std::string& prefix, std::vector<EtcdKv>* out);
    bool DeleteKey(const std::string& key);

    // CAS put：仅当 key 不存在（VERSION == 0）时写入。
    bool PutIfAbsent(const std::string& key, const std::string& value,
                     int64_t lease_id, bool* succeeded);
    // CAS put：仅当 key 的 mod_revision 等于 expect_mod_revision 时写入。
    bool PutIfModRevision(const std::string& key, const std::string& value,
                          int64_t lease_id, int64_t expect_mod_revision,
                          bool* succeeded);

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

struct EtcdRegistryOptions {
    std::string endpoints;
    std::string prefix{kDefaultNamingPrefix};
    std::string instance_id;  // 空 = 自动生成唯一 owner
    int lease_ttl_sec{10};
    int keepalive_interval_ms{3000};
    int request_timeout_ms{2000};
};

// 基于 etcd 的服务注册器：
//   - Register：grant lease -> CAS(VERSION==0 或同 owner 回收) -> 启动 KeepAlive 线程
//   - KeepAlive 线程定时续租并核对 key owner；租约丢失置 Healthy=false
//   - Stop/Unregister：停止线程并 revoke lease 删除 key
class EtcdRegistry : public Registry {
   public:
    explicit EtcdRegistry(const EtcdRegistryOptions& options);
    ~EtcdRegistry() override;

    EtcdRegistry(const EtcdRegistry&) = delete;
    EtcdRegistry& operator=(const EtcdRegistry&) = delete;

    bool Register(const std::string& service, const std::string& id,
                  const std::string& addr) override;
    bool Unregister() override;
    void Stop() override;

    bool Healthy() const override;
    bool Registered() const override;
    std::string Owner() const override;
    std::string Key() const override;
    std::string LeaseIdString() const override;

    bool List(const std::string& service,
              std::vector<NamingEntry>* out) const override;
    bool Lookup(const std::string& service, const std::string& id,
                NamingEntry* out) const override;

    const EtcdRegistryOptions& options() const { return opts_; }
    EtcdClient* client() { return client_.get(); }

   private:
    void KeepAliveLoop();
    bool CASRegister(const std::string& key, const std::string& value,
                     int64_t lease_id);
    bool VerifyOwnKey();
    void StopThread();

    EtcdRegistryOptions opts_;
    std::string prefix_;
    std::string owner_;
    std::unique_ptr<EtcdClient> client_;

    mutable std::mutex mu_;
    std::condition_variable cv_;
    bool stop_{false};
    bool registered_{false};
    std::atomic<bool> healthy_{false};
    int64_t lease_id_{0};
    std::string key_;
    std::string value_;
    std::thread keepalive_thread_;
    int64_t last_ok_ms_{0};  // 仅 KeepAlive 线程读写（线程启动前初始化）
};

}  // namespace zvcast::discovery
