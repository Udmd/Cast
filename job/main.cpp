// Job 进程入口：装载 conf/job.conf，起 Push / Persist 两个 Kafka 消费组。
// 没有监听端口，用信号 + WaitGroup 退出。

#include <csignal>
#include <cstdio>
#include <string>

#include "config.h"
#include "logging.h"
#include "service.h"
#include "signal_handler.h"
#include "wf_runtime.h"
#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"

namespace {

enum class ArgParseResult { kOk, kHelp, kError };

void PrintUsage(const char* prog) {
    std::fprintf(stderr,
                 "用法: %s [--config <配置文件>] [config_path]\n"
                 "默认配置文件为 conf/job.conf。\n",
                 prog);
}

ArgParseResult ParseConfigPath(int argc, char** argv,
                               std::string* config_path) {
    const std::string default_path = "conf/job.conf";
    *config_path = default_path;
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

// Job 没有必须监听的业务端口；定时器轮询退出信号。不要把 WaitGroup
// 放到请求路径。
struct ShutdownWatch {
    WFFacilities::WaitGroup* wg{nullptr};
    void schedule() {
        WFTaskFactory::create_timer_task(100 * 1000, [this](WFTimerTask*) {
            if (ShutdownRequested()) {
                wg->done();
                return;
            }
            schedule();
        })->start();
    }
};

}  // namespace

int RunJob(const Config& cfg) {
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
    JobRunner runner(cfg);
    if (!runner.Init()) {
        LOG_ERROR("JobRunner init failed");
        return 1;
    }
    runner.Start();
    LOG_INFO("Job runner started. Waiting for Kafka messages...");

    InstallSignalHandler();

    WFFacilities::WaitGroup wait_group(1);
    ShutdownWatch watch;
    watch.wg = &wait_group;
    watch.schedule();
    wait_group.wait();

    LOG_INFO("Job shutting down gracefully...");
    runner.Stop();
    LOG_INFO("Job shutdown complete");
    return 0;
}

}  // namespace zvcast

int main(int argc, char** argv) {
    std::string config_path;
    ArgParseResult result = ParseConfigPath(argc, argv, &config_path);
    if (result == ArgParseResult::kHelp) {
        PrintUsage(argv[0]);
        return 0;
    }
    if (result == ArgParseResult::kError) {
        PrintUsage(argv[0]);
        return 1;
    }
    zvcast::Config cfg = zvcast::LoadConfig(config_path);
    zvcast::Logging logging("job", {.level = cfg.log_level});
    return zvcast::RunJob(cfg);
}
