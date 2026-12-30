#include <csignal>
#include <cstdio>
#include <functional>
#include <memory>
#include <string>

#include "config.h"
#include "discovery/registry.h"
#include "group_dao.h"
#include "http_server.h"
#include "kafka_producer.h"
#include "logging.h"
#include "message_dao.h"
#include "redis_store.h"
#include "room_dao.h"
#include "session_dao.h"
#include "signal_handler.h"
#include "srpc_service.h"
#include "user_dao.h"
#include "user_session_state_dao.h"
#include "wf_mysql.h"
#include "wf_runtime.h"
#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"

namespace {

enum class ArgParseResult { kOk, kHelp, kError };

void PrintUsage(const char* prog) {
    std::fprintf(stderr,
                 "用法: %s [--config <配置文件>] [config_path]\n"
                 "默认配置文件为 conf/logic.conf。\n",
                 prog);
}

ArgParseResult ParseConfigPath(int argc, char** argv,
                               std::string* config_path) {
    *config_path = "conf/logic.conf";
    bool positional_used = false;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "-c" || arg == "--config") {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "%s 需要一个配置文件路径\n", arg.c_str());
                return ArgParseResult::kError;
            }
            *config_path = argv[++i];
        } else if (arg == "-h" || arg == "--help") {
            return ArgParseResult::kHelp;
        } else if (!arg.empty() && arg[0] == '-') {
            std::fprintf(stderr, "未知参数: %s\n", arg.c_str());
            return ArgParseResult::kError;
        } else {
            if (positional_used) {
                std::fprintf(stderr, "重复的配置文件参数: %s\n", arg.c_str());
                return ArgParseResult::kError;
            }
            *config_path = arg;
            positional_used = true;
        }
    }
    return ArgParseResult::kOk;
}

}  // namespace

namespace zvcast {
namespace {

// WaitGroup 仅用于进程退出，不要出现在请求路径。
struct ShutdownWatch {
    WFFacilities::WaitGroup* wg{nullptr};
    std::function<bool()> extra_stop;  // 运行期租约丢失等额外退出条件
    void schedule() {
        WFTaskFactory::create_timer_task(100 * 1000, [this](WFTimerTask*) {
            if (ShutdownRequested() || (extra_stop && extra_stop())) {
                wg->done();
                return;
            }
            schedule();
        })->start();
    }
};

}  // namespace

int RunLogic(const Config& cfg) {
    std::signal(SIGPIPE, SIG_IGN);
    if (!cfg.redis_cluster_nodes.empty() && cfg.redis_db != 0) {
        LOG_ERROR("invalid config: redis_cluster_nodes requires redis_db=0 (got {})",
                  cfg.redis_db);
        std::fprintf(stderr,
                     "invalid config: redis_cluster_nodes requires redis_db=0 (got %d)\n",
                     cfg.redis_db);
        return 1;
    }
    InitWorkflowRuntime(cfg.poller_threads, cfg.handler_threads,
                        cfg.compute_threads);

    KafkaProducer producer;
    if (!producer.Init(cfg.kafka_brokers, cfg.kafka_push_topic,
                       cfg.kafka_compression)) {
        LOG_ERROR("Failed to initialize Kafka producer");
        return 1;
    }

    KafkaProducer broadcast_producer;
    if (!broadcast_producer.Init(cfg.kafka_brokers, cfg.kafka_broadcast_topic,
                                 cfg.kafka_compression)) {
        LOG_ERROR("Failed to initialize Kafka broadcast producer");
        return 1;
    }

    RedisStore redis;
    RedisStore::Options ro;
    ro.host = cfg.redis_host;
    ro.port = cfg.redis_port;
    ro.password = cfg.redis_password;
    ro.db = cfg.redis_db;
    ro.timeout_ms = cfg.redis_rw_timeout_ms;
    ro.hot_max_messages = cfg.hot_window_max_messages;
    ro.cluster_nodes = cfg.redis_cluster_nodes;
    if (!redis.Init(ro)) {
        LOG_ERROR("Failed to init Redis");
        return 1;
    }

    const std::string mysql_url =
        BuildMysqlUrl(cfg.mysql_host, cfg.mysql_port, cfg.mysql_user,
                      cfg.mysql_password, cfg.mysql_db);
    UserDao user_dao(mysql_url);
    SessionDao session_dao(mysql_url);
    MessageDao message_dao(mysql_url);
    UserSessionStateDao state_dao(mysql_url);
    GroupDao group_dao(mysql_url);
    GroupCache group_cache;
    RoomDao room_dao(mysql_url);

    // RPC 与 HTTP 共用同一套 Redis / Kafka / DAO；Logic 进程本身无状态。
    LogicSrpcService rpc(&redis, &producer, &message_dao, &group_dao,
                         &group_cache, &session_dao, &room_dao, cfg);
    if (!rpc.Start(cfg.listen_addr, cfg.listen_port)) {
        LOG_ERROR("Failed to start Logic srpc server");
        return 1;
    }

    HttpApiServer http(
        static_cast<uint16_t>(cfg.http_port),
        {&redis, &user_dao, &session_dao, &message_dao, &state_dao, &producer,
         &group_dao, &group_cache, &room_dao, &broadcast_producer},
        cfg);
    InstallSignalHandler();
    if (!http.start()) {
        LOG_ERROR("Logic HTTP server failed to start on port {}", cfg.http_port);
        rpc.Stop();
        return 1;
    }
    LOG_INFO("Logic HTTP server listening on port {}", cfg.http_port);

    // etcd_endpoints 非空：独占 CAS 注册 /{naming_prefix}/logic/{logic_id}。
    // 注册失败且 registry_strict=true 时拒绝启动；运行期租约丢失主动优雅退出。
    std::unique_ptr<discovery::Registry> naming;
    bool naming_registered = false;
    if (!cfg.etcd_endpoints.empty()) {
        naming = discovery::CreateRegistryFromConfig(cfg);
        const std::string host =
            cfg.advertise_host.empty() ? "127.0.0.1" : cfg.advertise_host;
        const std::string addr = host + ":" + std::to_string(cfg.listen_port);
        const std::string logic_id =
            cfg.logic_id.empty() ? "logic-1" : cfg.logic_id;
        naming_registered =
            naming && naming->Register("logic", logic_id, addr);
        if (!naming_registered) {
            LOG_ERROR(
                "Logic registry register failed key={} addr={} strict={}",
                discovery::NamingKey(cfg.naming_prefix, "logic", logic_id),
                addr, cfg.registry_strict ? "true" : "false");
            if (cfg.registry_strict) {
                LOG_ERROR("Logic startup refused: registry_strict=true");
                http.stop();
                rpc.Stop();
                return 1;
            }
            naming.reset();
        } else {
            LOG_INFO("Logic registered key={} addr={}", naming->Key(), addr);
        }
    }

    WFFacilities::WaitGroup wait_group(1);
    ShutdownWatch watch;
    watch.wg = &wait_group;
    watch.extra_stop = [&]() {
        return naming && naming_registered && !naming->Healthy();
    };
    watch.schedule();
    wait_group.wait();

    if (naming && naming_registered && !naming->Healthy()) {
        LOG_ERROR("Logic registry lease lost, shutting down gracefully...");
    } else {
        LOG_INFO("Logic shutting down gracefully...");
    }
    if (naming) naming->Stop();
    http.stop();
    rpc.Stop();
    LOG_INFO("Logic shutdown complete");
    return 0;
}

}  // namespace zvcast

int main(int argc, char** argv) {
    std::string config_path;
    const ArgParseResult result = ParseConfigPath(argc, argv, &config_path);
    if (result != ArgParseResult::kOk) {
        PrintUsage(argv[0]);
        return result == ArgParseResult::kHelp ? 0 : 1;
    }
    zvcast::Config cfg = zvcast::LoadConfig(config_path);
    zvcast::Logging logging("logic", {.level = cfg.log_level});
    return zvcast::RunLogic(cfg);
}
