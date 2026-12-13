#pragma once

#include <functional>
#include <map>
#include <memory>
#include <string>

#include "series_push.h"

namespace zvcast {

class PushToCometRequest;

// conf 里的 comet_targets：comet-1=127.0.0.1:9205,comet-2=10.0.0.2:9205
// 基础版没有服务发现，comet_id → Push 地址全靠这一行静态配置。
std::map<std::string, std::string> ParseCometTargets(const std::string& spec);

// Job → 一台 Comet :9205。按 host:port 缓存 SRPCClient；task 挂到调用方 series。
class CometSrpcClient {
   public:
    CometSrpcClient();
    ~CometSrpcClient();
    CometSrpcClient(const CometSrpcClient&) = delete;
    CometSrpcClient& operator=(const CometSrpcClient&) = delete;

    // ok = 传输成功且 error.code == 0。
    void Send(SeriesWork* cur, const std::string& addr,
              const PushToCometRequest& req, std::function<void(bool ok)> cb);

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace zvcast
