#pragma once

#include "series_push.h"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "workflow/WFKafkaClient.h"

namespace zvcast {

// Kafka 消费者：一次 fetch 覆盖所有已分配 partition；处理成功才 commit。
// 同一 partition 内按 Kafka key 合并后回调 Handler；不同 partition 可并行。
// WFKafka 同时只能有一个未提交 fetch，Options.max_inflight 实际固定为 1。
class KafkaConsumer {
   public:
    struct Options {
        // 保留字段：FetchMore 硬编码 inflight=1，避免多个 fetch 抢同一 offset。
        size_t max_inflight{1};
        size_t max_batch{32};  // 同一 partition 内连续相同 key 合并条数；1=逐条
    };

    using Done = std::function<void(bool ok)>;
    using Handler = std::function<void(const std::string& key,
                                       const std::vector<std::string>& values,
                                       SeriesWork* cur, Done done)>;

    KafkaConsumer() = default;
    ~KafkaConsumer();

    bool Init(const std::string& brokers, const std::string& group_id,
              const std::string& topic, Handler callback, const Options& options);
    void Start();
    void Stop();

   private:
    struct FetchedRecord;
    struct FetchState;
    void FetchMore();
    void RetryLater();
    void RebuildClient();
    void HandleFetch(WFKafkaTask* task);
    void StartFetch(FetchState* st);
    void ProcessFetch(FetchState* st);
    void CompleteProcess(FetchState* st, bool ok);
    void FinishFetch(FetchState* st, bool commit);
    void DecInflight();

    std::unique_ptr<WFKafkaClient> client_;
    std::string url_;       // BrokersToKafkaUrl，RebuildClient 用
    std::string group_id_;
    std::string topic_;
    Handler callback_;
    Options options_;
    std::atomic<bool> running_{false};
    std::atomic<size_t> inflight_{0};  // 进行中的 fetch；Stop 时等到 0 再 deinit
    std::atomic<int> reset_streak_{0};  // 连续 ECONNRESET；满了重建 client
    std::atomic<int> fetch_shrink_{0};  // EBADMSG 后单分区上限下调的字节数，成功归零
    std::mutex idle_mu_;
    std::condition_variable idle_cv_;  // inflight_ 归零时唤醒 Stop
};

}  // namespace zvcast
