#include <csignal>

#include "signal_handler.h"
#include <gtest/gtest.h>

using namespace zvcast;

TEST(SignalHandler, SignalOnlySetsShutdownFlag) {
    InstallSignalHandler();
    ASSERT_FALSE(ShutdownRequested());

    ASSERT_EQ(std::raise(SIGTERM), 0);
    EXPECT_TRUE(ShutdownRequested());

    std::signal(SIGTERM, SIG_DFL);
    std::signal(SIGINT, SIG_DFL);
}
