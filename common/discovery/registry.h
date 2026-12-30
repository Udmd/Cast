#pragma once

// 服务发现模块公共契约：
//   - Naming 键：{naming_prefix}/logic/{logic_id}、{naming_prefix}/comets/{comet_id}
//   - 注册值：v2\n<owner>\n<addr>（owner 为进程唯一 instance_id，addr 为对外可达地址）
//   - Registry 抽象：独占 CAS 注册、租约续期、Healthy 状态与列表查询。
//
// etcd_endpoints 为空时调用方直接退回静态配置（Comet 读 logic_grpc_target，
// Job 读 comet_targets），本模块不介入。

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace zvcast {
struct Config;
}

namespace zvcast::discovery {

constexpr const char* kDefaultNamingPrefix = "/zvcast";

// 提供给发现侧解析的实例条目。
struct NamingEntry {
    std::string key;              // 完整 etcd key
    std::string id;               // service 前缀后的实例 ID（comet_id / logic_id）
    std::string owner;            // 注册值中的 instance_id
    std::string addr;             // 注册值中的 advertise host:port
    std::string raw_value;        // 原始 value
    int64_t lease_id{0};          // 绑定的 lease
    int64_t create_revision{0};   // etcd create_revision
    int64_t mod_revision{0};      // etcd mod_revision
    int64_t version{0};           // etcd version
};

// 兼容别名，便于阅读。
using ServiceInstance = NamingEntry;

// 规范化命名空间前缀：默认 /zvcast，保证前导 '/'，去掉尾部 '/'（根路径除外）。
std::string NormalizeNamingPrefix(const std::string& prefix);

// 服务前缀，例如 Normalize("/zvcast") + "logic" -> "/zvcast/logic/"。
std::string NamingServicePrefix(const std::string& prefix,
                                const std::string& service);

// 实例 key：{prefix}/{service}/{id}。
std::string NamingKey(const std::string& prefix, const std::string& service,
                      const std::string& id);

// 注册值编解码。
std::string EncodeInstanceValue(const std::string& owner,
                                const std::string& addr);
// 解析 v2\n<owner>\n<addr>；也容忍纯 addr（owner 为空）。
bool DecodeInstanceValue(const std::string& raw, std::string* owner,
                         std::string* addr);

// 生成进程唯一 instance_id（hostname-pid-timestamp-random）。
std::string MakeInstanceId();

// 拆分逗号分隔的 etcd endpoints，去空白并补全 http:// 前缀。
std::vector<std::string> SplitEndpoints(const std::string& endpoints);

// 服务注册/发现抽象。实现见 etcd_registry.*（EtcdRegistry）。
class Registry {
   public:
    virtual ~Registry() = default;

    // 独占 CAS 注册并绑定租约；成功后启动后台 KeepAlive。
    // 同一 service/id 已存在且 owner 不同的存活实例时返回 false，绝不覆盖。
    virtual bool Register(const std::string& service, const std::string& id,
                          const std::string& addr) = 0;

    // 主动注销（回收 lease、删除 key）并停止 KeepAlive。
    virtual bool Unregister() = 0;
    // 停止后台线程并尽力注销；可重复调用。
    virtual void Stop() = 0;

    // 运行期租约/注册是否仍然有效；丢失后进程应主动优雅退出。
    virtual bool Healthy() const = 0;
    virtual bool Registered() const = 0;
    virtual std::string Owner() const = 0;
    virtual std::string Key() const = 0;
    virtual std::string LeaseIdString() const = 0;

    // 列出某个 service 下的全部存活实例。
    virtual bool List(const std::string& service,
                      std::vector<NamingEntry>* out) const = 0;
    // 精确查询某个 service/id。
    virtual bool Lookup(const std::string& service, const std::string& id,
                        NamingEntry* out) const = 0;
};

// 创建 etcd 注册器；endpoints 为空返回 nullptr（静态配置回退）。
// instance_id 为空时自动生成唯一值。
std::unique_ptr<Registry> CreateRegistry(const std::string& endpoints,
                                         const std::string& prefix,
                                         const std::string& instance_id,
                                         int lease_ttl_sec = 10,
                                         int keepalive_interval_ms = 3000,
                                         int request_timeout_ms = 2000);

// 从 Config 创建注册器（读取 etcd_endpoints / naming_prefix / instance_id）。
std::unique_ptr<Registry> CreateRegistryFromConfig(const Config& cfg);

}  // namespace zvcast::discovery
