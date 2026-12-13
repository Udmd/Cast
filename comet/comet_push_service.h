#pragma once

#include <memory>
#include <string>

namespace zvcast {

class WsServer;

// Job → Comet 下行入口（:9205）。CometService.PushToComet 一元 RPC，
// 按 targets 交给 WsServer 本机推送。浏览器永远不碰这个端口。
class CometPushService {
   public:
    explicit CometPushService(WsServer* ws);
    ~CometPushService();
    bool Start(const std::string& addr, int port);
    void Stop();

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;  // CometService::Service
};

}  // namespace zvcast
