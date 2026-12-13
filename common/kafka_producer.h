#pragma once

#include "series_push.h"
#include "workflow/WFKafkaClient.h"

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace zvcast {

// workflow-kafka 生产者。Produce / ProduceBatch 必须接到调用方 series。
// acks=-1（等全部 ISR 确认）：回调 ok=true 才算「系统已接收」，才能回 ACK。
//
// 基础版逐条发：一次调用一个 Kafka 任务。合批（group commit）是 v0.9 的性能项。
class KafkaProducer {
   public:
    using Record = std::pair<std::string, std::string>;  // {key, value}
    using Done = std::function<void(bool ok)>;

    KafkaProducer() = default;
    ~KafkaProducer();
    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    bool Init(const std::string& brokers, const std::string& topic,
              const std::string& compression = "none");

    void Produce(SeriesWork* cur, const std::string& key, const std::string& value,
                 Done cb);
    void ProduceBatch(SeriesWork* cur, const std::vector<Record>& records, Done cb);

   private:
    std::unique_ptr<WFKafkaClient> client_;
    std::string topic_name_;
    std::string compression_{"none"};  // none / lz4 / snappy / gzip / zstd
};

}  // namespace zvcast
