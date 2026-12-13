cmake_minimum_required(VERSION 3.14)

# 单元测试可执行文件 unit_tests
# 使用系统已安装的 GoogleTest（find_package(GTest)），不随仓库携带测试框架。
# 被测的纯函数源文件直接编进测试，避免依赖 comet_server / job_server 目标。

find_package(GTest REQUIRED)

add_executable(unit_tests
  test_websocket.cpp
  test_config.cpp
  test_logging.cpp
  test_conn_registry.cpp
  test_conn_table.cpp
  test_kafka_producer.cpp
  test_signal_handler.cpp
  test_json_util.cpp
  test_sql_catalog.cpp
  test_wf_mysql.cpp
  test_series_push.cpp
  test_co_task.cpp
  test_strong_id.cpp
  test_comet_srpc_client.cpp
  test_token_open.cpp
  ${CMAKE_SOURCE_DIR}/comet/websocket_utils.cpp
  ${CMAKE_SOURCE_DIR}/comet/conn_registry.cpp
  ${CMAKE_SOURCE_DIR}/comet/token_open.cpp
  ${CMAKE_SOURCE_DIR}/job/comet_srpc_client.cpp
)

target_include_directories(unit_tests
  PRIVATE
    ${CMAKE_SOURCE_DIR}/common
    ${CMAKE_SOURCE_DIR}/comet
    ${CMAKE_SOURCE_DIR}/job
    ${CMAKE_SOURCE_DIR}/logic
    ${CMAKE_SOURCE_DIR}/proto
)

target_link_libraries(unit_tests
  PRIVATE
    zvcast_core
    zvcast_mysql
    zvcast_kafka
    zvcast_proto
    GTest::gtest_main
)

target_compile_options(unit_tests PRIVATE -Wno-unused-parameter "-I${SRPC_INCLUDE_DIR}")

include(GoogleTest)
gtest_discover_tests(unit_tests)
