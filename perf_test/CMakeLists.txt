cmake_minimum_required(VERSION 3.14)

project(zvcast_perf_test LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

# 基于 epoll 的异步 WebSocket 压测工具：性能线的主口径（完成 ACK QPS）。
add_executable(async_ws_bench
    async_ws_bench.cpp
)
target_include_directories(async_ws_bench
    PRIVATE
      ${CMAKE_SOURCE_DIR}/common
)
target_link_libraries(async_ws_bench
    PRIVATE Threads::Threads Workflow::workflow spdlog::spdlog_header_only
)
