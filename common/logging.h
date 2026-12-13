#pragma once

#include "fmt.h"
#include <spdlog/spdlog.h>

#include <cstddef>
#include <string>

namespace zvcast {

// 默认单个日志文件轮转阈值：64MB。超过后滚动为 <file>.1 并重开新文件。
constexpr size_t kDefaultLogRotateBytes = 64u * 1024 * 1024;

// 进程级日志器：构造时安装 spdlog 默认 logger（异步），析构时 flush + shutdown。
// 放在 main 中，覆盖整个业务生命周期。
class Logging {
   public:
    struct Options {
        bool also_stdout = false;                        // true 时额外打到彩色 stdout
        size_t max_file_bytes = kDefaultLogRotateBytes;  // 0 = 不轮转
        int level = -1;  // <0 保持默认 INFO；0..5 与 spdlog::level 对齐，6=off
        std::string directory = "logs";
        size_t async_queue_size = 8192;  // 异步队列满则丢最旧（overrun_oldest）
    };

    explicit Logging(std::string name);
    Logging(std::string name, Options options);
    ~Logging();

    Logging(const Logging&) = delete;
    Logging& operator=(const Logging&) = delete;
    Logging(Logging&&) = delete;
    Logging& operator=(Logging&&) = delete;

    bool ok() const noexcept { return ok_; }
    explicit operator bool() const noexcept { return ok_; }

   private:
    bool ok_ = false;    // InstallLocked 是否成功
    bool owns_ = false;  // 是否拥有默认 logger（后构造者会抢走所有权）
};

// 脱敏辅助：记录 token/密钥等敏感字段时只保留前 keep 位。
inline std::string RedactToken(const std::string& token, size_t keep = 6) {
    if (token.empty()) return std::string();
    if (token.size() <= keep) return "***";
    return fmt::format("{}...", token.substr(0, keep));
}

// 编译期最低级别：低于此级别的 LOG_* 整段被 if constexpr 丢弃（不求值、不生成代码）。
// 运行时仍可通过 Logging::Options::level 再把阈值收到 WARN/ERROR。
inline constexpr spdlog::level::level_enum kActiveLogLevel = spdlog::level::info;

}  // namespace zvcast

#define ZVCAST_LOG(level, ...)                                                \
    do {                                                                      \
        if constexpr ((level) >= ::zvcast::kActiveLogLevel) {                 \
            auto* zvcast_lg = ::spdlog::default_logger_raw();                 \
            if (zvcast_lg && zvcast_lg->should_log(level)) {                  \
                SPDLOG_LOGGER_CALL(zvcast_lg, level, __VA_ARGS__);            \
            }                                                                 \
        }                                                                     \
    } while (0)

#define LOG_TRACE(...) ZVCAST_LOG(spdlog::level::trace, __VA_ARGS__)
#define LOG_DEBUG(...) ZVCAST_LOG(spdlog::level::debug, __VA_ARGS__)
#define LOG_INFO(...) ZVCAST_LOG(spdlog::level::info, __VA_ARGS__)
#define LOG_WARN(...) ZVCAST_LOG(spdlog::level::warn, __VA_ARGS__)
#define LOG_ERROR(...) ZVCAST_LOG(spdlog::level::err, __VA_ARGS__)
#define LOG_CRITICAL(...) ZVCAST_LOG(spdlog::level::critical, __VA_ARGS__)
