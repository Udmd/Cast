#include "push_handler.h"

#include <algorithm>
#include <utility>

#include "logging.h"
#include "zvcast.pb.h"

namespace zvcast {

bool PushHandler::Init() {
    comet_addrs_ = ParseCometTargets(cfg_.comet_targets);
    if (comet_addrs_.empty()) {
        LOG_ERROR("[Push] comet_targets is empty, nothing to push to");
        return false;
    }

    RedisStore::Options ro;
    ro.host = cfg_.redis_host;
    ro.port = cfg_.redis_port;
    ro.password = cfg_.redis_password;
    ro.db = cfg_.redis_db;
    ro.timeout_ms = cfg_.redis_rw_timeout_ms;
    if (!redis_.Init(ro)) return false;

    KafkaConsumer::Options opts;
    opts.max_batch = static_cast<size_t>(std::max(1, cfg_.job_max_batch));
    const std::string group = fmt::format("{}_push", cfg_.kafka_consumer_group);
    if (!consumer_.Init(
            cfg_.kafka_brokers, group, cfg_.kafka_push_topic,
            [this](const std::string& /*key*/, const std::vector<std::string>& vs,
                   SeriesWork* cur, KafkaConsumer::Done done) {
                // values 是消费者的局部变量，按值交给协程。
                co::Spawn(HandleBatch(cur, vs, std::move(done)));
            },
            opts)) {
        LOG_ERROR("[Push] Kafka consumer init failed");
        return false;
    }
    LOG_INFO("[Push] consumer ready group={} comets={}", group, comet_addrs_.size());
    return true;
}

// 同一 Kafka key（session_id）的一批：逐条按顺序推，保证同会话不乱序。
co::Task<void> PushHandler::HandleBatch(SeriesWork* series,
                                        std::vector<std::string> values,
                                        KafkaConsumer::Done done) {
    for (const auto& value : values) {
        PushToCometRequest record;
        if (!record.ParseFromString(value)) {
            LOG_ERROR("[Push] bad PushToCometRequest, skipped");
            continue;
        }
        co_await PushOne(series, &record);
    }
    done(true);
}

co::Task<void> PushHandler::PushOne(SeriesWork* series,
                                    const PushToCometRequest* record) {
    for (const auto& target : record->targets()) {
        const int64_t uid = target.user_id();
        auto comets = co_await redis_.GetUserRoutes(series, uid);
        if (!comets) {
            LOG_ERROR("[Push] read route failed uid={} msg={}", uid,
                      record->message().msg_id());
            continue;
        }
        // 每台 Comet 一条 RPC，只带这一个用户。
        PushToCometRequest req;
        *req.mutable_message() = record->message();
        req.add_targets()->set_user_id(uid);
        req.set_scene(record->scene());
        req.set_to_user_id(record->to_user_id());
        for (const auto& comet_id : *comets) {
            req.set_comet_id(comet_id);
            const bool ok = co_await SendWithRetry(series, comet_id, &req);
            if (!ok) {
                // 典型场景：Comet 被 kill -9，route 残留指向它（缺口 G5）。
                LOG_ERROR("[Push] drop push comet={} uid={} msg={}", comet_id, uid,
                          record->message().msg_id());
            }
        }
    }
}

co::Task<bool> PushHandler::SendWithRetry(SeriesWork* series, std::string comet_id,
                                          const PushToCometRequest* req) {
    const auto it = comet_addrs_.find(comet_id);
    if (it == comet_addrs_.end()) {
        LOG_ERROR("[Push] unknown comet_id={} (not in comet_targets)", comet_id);
        co_return false;
    }
    for (int attempt = 1; attempt <= kSendAttempts; ++attempt) {
        const bool ok = co_await co::Await<bool>([&](auto cb) {
            client_.Send(series, it->second, *req, std::move(cb));
        });
        if (ok) co_return true;
        LOG_WARN("[Push] PushToComet failed comet={} attempt={}/{}", comet_id,
                 attempt, kSendAttempts);
    }
    co_return false;
}

}  // namespace zvcast
