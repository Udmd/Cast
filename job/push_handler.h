#pragma once

#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "co_task.h"
#include "comet_srpc_client.h"
#include "config.h"
#include "discovery/etcd_registry.h"
#include "kafka_consumer.h"
#include "redis_store.h"

namespace zvcast {

class PushToCometRequest;
class BroadcastTaskRequest;
class ChatMessage;

// Push 消费组 `{kafka_consumer_group}_push`，topic push_to_comet。
// 每条记录：按 targets 查 route:<uid> 得到对端所在 Comet，逐台调 PushToComet。
//
// 基础版的失败处理很朴素：RPC 失败重试 kSendAttempts 次，仍失败只打日志、
// 照样提交 offset（消息丢推送，但已落盘，对端刷新能看到）。DLQ 是 v0.7 的事。
// 对端不在线（没有路由）就什么都不推。
class PushHandler {
   public:
    explicit PushHandler(const Config& cfg) : cfg_(cfg) {}
    ~PushHandler() { Stop(); }

    bool Init();
    void Start() {
        consumer_.Start();
        broadcast_consumer_.Start();
    }
    void Stop() {
        consumer_.Stop();
        broadcast_consumer_.Stop();
        StopCometDiscovery();
    }

   private:
    static constexpr int kSendAttempts = 3;

    co::Task<void> HandleBatch(SeriesWork* series, std::vector<std::string> values,
                               KafkaConsumer::Done done);
    co::Task<void> PushOne(SeriesWork* series, const PushToCometRequest* record);
    // 聊天室扇出：扩散模式经 Registry::List（静态 comet_targets）列出 Comet，
    // 跳过 src_comet_id 后并发推送；定向模式直接发给 record.comet_id。
    co::Task<void> ExpandRoomFanout(SeriesWork* series,
                                    const PushToCometRequest* record);
    co::Task<void> SendRoomRecordToComet(SeriesWork* series,
                                         std::string comet_id,
                                         const PushToCometRequest* record);
    co::Task<bool> SendWithRetry(SeriesWork* series, std::string comet_id,
                                 const PushToCometRequest* req);
    // 广播第三路：独立消费 broadcast_task，把广播发到 Registry 列出的全部 Comet。
    co::Task<void> HandleBroadcastBatch(SeriesWork* series,
                                        std::vector<std::string> values,
                                        KafkaConsumer::Done done);
    co::Task<void> PushBroadcastToComet(SeriesWork* series,
                                        std::string comet_id,
                                        const BroadcastTaskRequest* task,
                                        const ChatMessage* msg);

    // etcd 动态发现：列出 {naming_prefix}/comets/ 并增量更新 comet_addrs_。
    bool RefreshCometsFromEtcd();
    void CometRefreshLoop();
    void StopCometDiscovery();
    std::map<std::string, std::string> SnapshotComets() const;
    bool ResolveCometAddr(const std::string& comet_id,
                          std::string* addr) const;

    Config cfg_;
    std::map<std::string, std::string> comet_addrs_;  // comet_id → host:port
    mutable std::mutex comets_mu_;  // 保护 comet_addrs_
    std::unique_ptr<discovery::EtcdClient> etcd_;
    std::string naming_prefix_{discovery::kDefaultNamingPrefix};
    int comet_refresh_ms_{5000};
    std::thread comet_refresh_thread_;
    std::mutex refresh_stop_mu_;
    std::condition_variable refresh_stop_cv_;
    bool refresh_stop_{false};
    RedisStore redis_;                                // 读 route:<uid>
    CometSrpcClient client_;
    KafkaConsumer consumer_;
    KafkaConsumer broadcast_consumer_;  // 独立消费组，topic broadcast_task
};

// 兼容完整版命名（任务/文档中提到的 PushHandlerSrpc）。
using PushHandlerSrpc = PushHandler;

}  // namespace zvcast
