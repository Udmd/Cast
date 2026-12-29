#pragma once

#include <memory>
#include <string>

namespace zvcast {

class GroupCache;
class GroupDao;
class KafkaProducer;
class MessageDao;
class RedisStore;
class RoomDao;
class SessionDao;
struct Config;

// srpc 外壳：LogicService 的三个 RPC 各起一个协程，挂在请求 series 上。
class LogicSrpcService {
   public:
    LogicSrpcService(RedisStore* redis, KafkaProducer* producer,
                     MessageDao* messages, GroupDao* groups,
                     GroupCache* group_cache, SessionDao* sessions,
                     RoomDao* rooms, const Config& cfg);
    ~LogicSrpcService();

    bool Start(const std::string& addr, int port);
    void Stop();

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;  // 真正的 LogicService::Service
};

}  // namespace zvcast
