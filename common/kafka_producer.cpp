#include "kafka_producer.h"

#include "kafka_url.h"
#include "logging.h"
#include "series_push.h"
#include "wf_runtime.h"

#include "workflow/KafkaDataTypes.h"
#include "workflow/WFKafkaClient.h"
#include "workflow/Workflow.h"

namespace zvcast {
namespace {

protocol::KafkaConfig ProduceConfig(const std::string& compression) {
    protocol::KafkaConfig conf;
    conf.set_produce_acks(-1);  // ISR 全部确认
    conf.set_produce_timeout(5000);
    int type = Kafka_NoCompress;
    if (compression == "lz4") {
        type = Kafka_Lz4;
    } else if (compression == "snappy") {
        type = Kafka_Snappy;
    } else if (compression == "gzip") {
        type = Kafka_Gzip;
    } else if (compression == "zstd") {
        type = Kafka_Zstd;
    } else if (!compression.empty() && compression != "none") {
        LOG_WARN("KafkaProducer unknown compression '{}', using none",
                 compression);
    }
    conf.set_compress_type(type);
    return conf;
}

bool ProduceOk(WFKafkaTask* t) {
    const bool ok = t && t->get_state() == WFT_STATE_SUCCESS &&
                    t->get_kafka_error() == 0;
    if (!ok) {
        LOG_ERROR("Kafka produce failed state={} kerr={}",
                  t ? t->get_state() : -1, t ? t->get_kafka_error() : -1);
    }
    return ok;
}

}  // namespace

KafkaProducer::~KafkaProducer() {
    if (client_) {
        client_->deinit();
        client_.reset();
    }
}

bool KafkaProducer::Init(const std::string& brokers, const std::string& topic,
                         const std::string& compression) {
    InitWorkflowRuntime();
    topic_name_ = topic;
    compression_ = compression.empty() ? "none" : compression;
    const std::string url = BrokersToKafkaUrl(brokers);
    if (url.empty() || topic.empty()) {
        LOG_ERROR("KafkaProducer invalid brokers/topic");
        return false;
    }
    client_ = std::make_unique<WFKafkaClient>();
    if (client_->init(url) != 0) {
        LOG_ERROR("KafkaProducer init failed url={}", url);
        client_.reset();
        return false;
    }
    client_->set_config(ProduceConfig(compression_));
    LOG_INFO("KafkaProducer ready topic={} url={} compression={}", topic, url,
             compression_);
    return true;
}

void KafkaProducer::Produce(SeriesWork* cur, const std::string& key,
                            const std::string& value, Done cb) {
    ProduceBatch(cur, {{key, value}}, std::move(cb));
}

// 一次调用一个 Kafka 任务，直接挂在调用方 series 上。
void KafkaProducer::ProduceBatch(SeriesWork* cur, const std::vector<Record>& records,
                                 Done cb) {
    if (!client_ || topic_name_.empty()) {
        if (cb) cb(false);
        return;
    }
    if (records.empty()) {
        if (cb) cb(true);
        return;
    }
    auto* task = client_->create_kafka_task("api=produce", 2, [cb](WFKafkaTask* t) {
        const bool ok = ProduceOk(t);
        if (cb) cb(ok);
    });
    task->set_config(ProduceConfig(compression_));
    for (const auto& rec : records) {
        protocol::KafkaRecord kr;
        kr.set_key(rec.first.data(), rec.first.size());
        kr.set_value(rec.second.data(), rec.second.size());
        // partition=-1：交给 broker 按 key 哈希；同一 session 的 key 进同一分区。
        if (!task->add_produce_record(topic_name_, -1, std::move(kr))) {
            LOG_ERROR("Kafka add_produce_record failed");
            task->dismiss();
            if (cb) cb(false);
            return;
        }
    }
    if (!series_push(cur, task) && cb) cb(false);
}

}  // namespace zvcast
