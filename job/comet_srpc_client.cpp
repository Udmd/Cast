#include "comet_srpc_client.h"

#include "logging.h"
#include "wf_runtime.h"
#include "zvcast.pb.h"
#include "zvcast.srpc.h"

#include <mutex>
#include <sstream>
#include <unordered_map>
#include <utility>

namespace zvcast {
namespace {

constexpr int kPushRpcTimeoutMs = 3000;

bool SplitHostPort(const std::string& addr, std::string* host,
                   unsigned short* port) {
    if (!host || !port || addr.empty()) return false;
    auto pos = addr.rfind(':');
    if (pos == std::string::npos || pos + 1 >= addr.size()) return false;
    *host = addr.substr(0, pos);
    if (host->size() >= 2 && (*host)[0] == '[' && host->back() == ']') {
        *host = host->substr(1, host->size() - 2);
    }
    try {
        const int p = std::stoi(addr.substr(pos + 1));
        if (p <= 0 || p > 65535) return false;
        *port = static_cast<unsigned short>(p);
    } catch (...) {
        return false;
    }
    return !host->empty();
}

std::string Trimmed(std::string s) {
    const auto b = s.find_first_not_of(" \t");
    const auto e = s.find_last_not_of(" \t");
    return b == std::string::npos ? std::string() : s.substr(b, e - b + 1);
}

}  // namespace

std::map<std::string, std::string> ParseCometTargets(const std::string& spec) {
    std::map<std::string, std::string> out;
    std::stringstream ss(spec);
    std::string item;
    while (std::getline(ss, item, ',')) {
        const auto eq = item.find('=');
        if (eq == std::string::npos) continue;
        std::string id = Trimmed(item.substr(0, eq));
        std::string addr = Trimmed(item.substr(eq + 1));
        if (!id.empty() && !addr.empty()) out[std::move(id)] = std::move(addr);
    }
    return out;
}

class CometSrpcClient::Impl {
   public:
    CometService::SRPCClient* GetClient(const std::string& addr) {
        std::lock_guard<std::mutex> lock(mu_);
        auto& client = clients_[addr];
        if (client) return client.get();
        std::string host;
        unsigned short port = 0;
        if (!SplitHostPort(addr, &host, &port)) return nullptr;
        srpc::RPCClientParams params = srpc::RPC_CLIENT_PARAMS_DEFAULT;
        params.host = host;
        params.port = port;
        params.task_params.retry_max = 0;
        params.task_params.receive_timeout = kPushRpcTimeoutMs;
        params.task_params.send_timeout = kPushRpcTimeoutMs;
        params.task_params.keep_alive_timeout = 60 * 1000;
        client = std::make_unique<CometService::SRPCClient>(&params);
        return client.get();
    }

   private:
    std::mutex mu_;  // 保护 clients_
    std::unordered_map<std::string, std::unique_ptr<CometService::SRPCClient>>
        clients_;  // addr → 钉死该 host:port 的 Client
};

CometSrpcClient::CometSrpcClient() : impl_(std::make_unique<Impl>()) {}

CometSrpcClient::~CometSrpcClient() = default;

void CometSrpcClient::Send(SeriesWork* cur, const std::string& addr,
                           const PushToCometRequest& req,
                           std::function<void(bool ok)> cb) {
    InitWorkflowRuntime();
    auto* client = impl_->GetClient(addr);
    if (!client) {
        if (cb) cb(false);
        return;
    }
    auto* task = client->create_PushToComet_task(
        [cb](PushToCometReply* reply, srpc::RPCContext* ctx) {
            const bool ok =
                ctx && ctx->success() && reply && reply->error().code() == 0;
            if (cb) cb(ok);
        });
    task->serialize_input(&req);
    if (!series_push(cur, task) && cb) cb(false);
}

}  // namespace zvcast
