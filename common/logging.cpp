#include "logging.h"

#include <spdlog/async.h>
#include <spdlog/sinks/basic_file_sink.h>
#include <spdlog/sinks/rotating_file_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace zvcast {

namespace {

std::mutex g_mu;
Logging* g_owner = nullptr;  // 当前拥有默认 logger 的实例；后构造者会抢走所有权

spdlog::level::level_enum ToSpdLevel(int lvl) {
    if (lvl < 0 || lvl > static_cast<int>(spdlog::level::off)) {
        return spdlog::level::info;
    }
    return static_cast<spdlog::level::level_enum>(lvl);
}

bool EnsureDirectory(const std::string& dir) {
    struct stat st;
    if (::stat(dir.c_str(), &st) != 0) {
        if (::mkdir(dir.c_str(), 0755) != 0) {
            std::fprintf(stderr, "Logging mkdir %s failed: %s\n", dir.c_str(),
                         std::strerror(errno));
            return false;
        }
        return true;
    }
    if (!S_ISDIR(st.st_mode)) {
        std::fprintf(stderr, "Logging: %s exists but is not directory\n",
                     dir.c_str());
        return false;
    }
    return true;
}

bool InstallLocked(const std::string& name, const Logging::Options& opt) {
    if (name.empty()) {
        std::fprintf(stderr, "Logging: empty logger name\n");
        return false;
    }
    if (!EnsureDirectory(opt.directory)) return false;

    const std::string filename = fmt::format("{}/{}.log", opt.directory, name);
    try {
        spdlog::set_error_handler([](const std::string& msg) {
            std::fprintf(stderr, "spdlog: %s\n", msg.c_str());
        });

        std::vector<spdlog::sink_ptr> sinks;
        if (opt.max_file_bytes > 0) {
            sinks.push_back(
                std::make_shared<spdlog::sinks::rotating_file_sink_st>(
                    filename, opt.max_file_bytes, /*max_files=*/1));
        } else {
            sinks.push_back(
                std::make_shared<spdlog::sinks::basic_file_sink_st>(filename));
        }
        if (opt.also_stdout) {
            sinks.push_back(
                std::make_shared<spdlog::sinks::stdout_color_sink_st>());
        }

        const size_t queue = opt.async_queue_size > 0 ? opt.async_queue_size
                                                      : size_t{8192};
        spdlog::init_thread_pool(queue, /*thread_count=*/1);
        auto logger = std::make_shared<spdlog::async_logger>(
            name, sinks.begin(), sinks.end(), spdlog::thread_pool(),
            // 队列满丢最旧：热路径日志绝不能反过来阻塞业务线程。
            spdlog::async_overflow_policy::overrun_oldest);
        logger->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%t] [%^%l%$] [%s:%#] %v");
        logger->set_level(opt.level >= 0 ? ToSpdLevel(opt.level)
                                         : spdlog::level::info);
        logger->flush_on(spdlog::level::warn);
        spdlog::flush_every(std::chrono::seconds(2));
        spdlog::set_default_logger(std::move(logger));
    } catch (const std::exception& e) {
        std::fprintf(stderr, "Logging spdlog init failed: %s\n", e.what());
        spdlog::shutdown();
        return false;
    }
    return true;
}

void UninstallLocked() {
    if (spdlog::logger* lg = spdlog::default_logger_raw()) {
        lg->flush();
    }
    spdlog::shutdown();
}

}  // namespace

Logging::Logging(std::string name) : Logging(std::move(name), Options()) {}

Logging::Logging(std::string name, Options options) {
    std::lock_guard<std::mutex> lock(g_mu);
    ok_ = InstallLocked(name, options);
    if (!ok_) return;
    // 进程内只允许一个 Logging 拥有默认 logger。后构造的实例抢走所有权，
    // 先构造的析构时不再 shutdown，避免把后来者的 logger 拆掉。
    if (g_owner && g_owner != this) g_owner->owns_ = false;
    g_owner = this;
    owns_ = true;
}

Logging::~Logging() {
    std::lock_guard<std::mutex> lock(g_mu);
    if (!owns_ || g_owner != this) return;
    UninstallLocked();
    g_owner = nullptr;
    owns_ = false;
}

}  // namespace zvcast
