#pragma once

#include <functional>
#include <string>
#include <vector>

#include "config.h"
#include "kafka_consumer.h"
#include "redis_store.h"
#include "series_push.h"
#include "zvcast.pb.h"

namespace zvcast {

// 异步落盘：与 Push 共用 topic push_to_comet，消费组 `{group}_persist`。
// 两组独立 offset——落盘慢不挡推送。
//
// 一批（同 session_id）一个事务：多行 INSERT + session.last_msg_seq = GREATEST(...)。
// Kafka 至少一次投递造成的重复由主键 (session_id, msg_seq) 吸收：事务撞 1062 时
// 拆成逐条 INSERT，内容相同当成功，内容不同说明序号被复用（缺口 G3），只打日志。
// 非主键错误重试 kMaxRetries 次，仍失败只打日志并提交 offset（没有 DLQ）。
class PersistHandler {
   public:
    explicit PersistHandler(const Config& cfg) : cfg_(cfg) {}
    ~PersistHandler() { Stop(); }
    bool Init();
    void Start() { consumer_.Start(); }
    void Stop() { consumer_.Stop(); }

   private:
    void HandleBatch(const std::vector<std::string>& values, SeriesWork* cur,
                     KafkaConsumer::Done done);

    Config cfg_;
    KafkaConsumer consumer_;  // group=`{kafka_consumer_group}_persist`
    std::string mysql_url_;   // workflow MySQL URL
    RedisStore redis_;        // 落盘后推进 recent_acked 并裁窗
};

}  // namespace zvcast
