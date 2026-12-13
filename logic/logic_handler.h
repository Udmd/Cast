#pragma once

#include "co_task.h"
#include "kafka_producer.h"
#include "redis_store.h"
#include "series_push.h"
#include "zvcast.pb.h"

namespace zvcast {

// Logic 的三个 RPC 业务。srpc 外壳（srpc_service.cpp）只负责把协程挂到
// 请求 series 上；series 跑完 srpc 才回包，所以 request / response 指针在
// 协程结束前一直有效。
class LogicHandler {
   public:
    LogicHandler(RedisStore* redis, KafkaProducer* producer)
        : redis_(redis), producer_(producer) {}

    // GET token:<token> → uid，再 HSET route:<uid> conn_id comet_id。
    co::Task<void> VerifyToken(SeriesWork* series, const VerifyTokenRequest* req,
                               VerifyTokenReply* resp);

    // 上行单聊：INCR 发号 → 组 ChatMessage → produce(acks=all) → 回 ACK。
    co::Task<void> SendUpstream(SeriesWork* series,
                                const UpstreamMessageRequest* req,
                                UpstreamMessageReply* resp);

    // HDEL route:<uid> conn_id。只删这一条连接。
    co::Task<void> UserOffline(SeriesWork* series, const UserOfflineRequest* req,
                               SimpleReply* resp);

   private:
    RedisStore* redis_;
    KafkaProducer* producer_;  // topic push_to_comet
};

}  // namespace zvcast
