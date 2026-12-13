#pragma once

#include <csignal>

namespace zvcast {

// 信号处理器只能写 sig_atomic_t；关闭、加锁和 join 必须回到正常线程执行。
inline volatile std::sig_atomic_t& ShutdownSignalFlag() {
    static volatile std::sig_atomic_t flag = 0;
    return flag;
}

inline bool ShutdownRequested() { return ShutdownSignalFlag() != 0; }

// 注册 SIGTERM / SIGINT；信号处理函数只设置标志。
inline void InstallSignalHandler() {
    // 在正常线程完成函数内静态对象初始化，避免首次初始化发生在 signal 上下文。
    ShutdownSignalFlag() = 0;
    auto handler = [](int sig) {
        (void)sig;
        ShutdownSignalFlag() = 1;
    };

    std::signal(SIGTERM, handler);
    std::signal(SIGINT, handler);
}

}  // namespace zvcast
