cmake_minimum_required(VERSION 3.14)
project(zvcast LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_compile_options(-Wall -Wextra -Wno-unused-parameter)

option(ENABLE_ASAN "用 AddressSanitizer + LeakSanitizer 编（独立目录，勿与 build/ 混用）" OFF)
if(ENABLE_ASAN)
  add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address)
  message(STATUS "ZVCast: ENABLE_ASAN=ON（第三方 .so 未插桩，泄漏报告以 hop_cycle_repro 为准）")
endif()

list(APPEND CMAKE_PREFIX_PATH "/usr/local")
list(APPEND CMAKE_PROGRAM_PATH "/usr/local/bin")
list(APPEND CMAKE_BUILD_RPATH "/usr/local/lib")
list(APPEND CMAKE_INSTALL_RPATH "/usr/local/lib")

list(APPEND CMAKE_MODULE_PATH ${CMAKE_CURRENT_SOURCE_DIR}/cmake)
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug)
endif()

find_package(Workflow REQUIRED)
find_package(SRPC REQUIRED)
find_package(uWebSockets REQUIRED)
message(STATUS "ZVCast: workflow ${WORKFLOW_LIBRARY}")
message(STATUS "ZVCast: srpc ${SRPC_LIBRARY}")
message(STATUS "ZVCast: uWebSockets ${USOCKETS_LIBRARY}")

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(Protobuf REQUIRED)

# 依赖从系统路径查找；项目构建不下载或编译第三方软件。
find_package(spdlog 1.17.0 CONFIG REQUIRED)

add_subdirectory(proto)
add_subdirectory(common)
add_subdirectory(logic)
add_subdirectory(comet)
add_subdirectory(job)

option(BUILD_WEB_DEMO "构建 Web 演示（仅静态文件）" ON)
if(BUILD_WEB_DEMO)
  add_subdirectory(web_demo)
endif()

add_subdirectory(perf_test)

option(BUILD_TESTS "构建单元测试" ON)
if(BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
