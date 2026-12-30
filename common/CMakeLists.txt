cmake_minimum_required(VERSION 3.14)

find_package(Threads REQUIRED)

function(zvcast_common_includes target)
  target_include_directories(${target}
    PUBLIC
      ${CMAKE_CURRENT_SOURCE_DIR}
  )
endfunction()

add_library(zvcast_core
  config.cpp
  logging.cpp
  wf_runtime.cpp
  password_hash.cpp
  rate_limit.cpp
  ip_utils.cpp
)
zvcast_common_includes(zvcast_core)
target_link_libraries(zvcast_core
  PUBLIC
    spdlog::spdlog_header_only
    Workflow::workflow
    OpenSSL::Crypto
  PRIVATE
    Threads::Threads
)

# 公共短票库：Logic 签发、Comet 本地验签共用同一份 HMAC 实现。
add_library(zvcast_ticket
  ws_ticket.cpp
)
zvcast_common_includes(zvcast_ticket)
target_link_libraries(zvcast_ticket
  PUBLIC
    OpenSSL::Crypto
)

add_library(zvcast_mysql
  wf_mysql.cpp
  mysql_txn.cpp
)
zvcast_common_includes(zvcast_mysql)
target_link_libraries(zvcast_mysql
  PUBLIC
    zvcast_core
    Workflow::workflow
)

add_library(zvcast_kafka
  kafka_producer.cpp
  kafka_consumer.cpp
  snappy_rtti_stub.cpp
)
zvcast_common_includes(zvcast_kafka)
target_link_libraries(zvcast_kafka
  PUBLIC
    zvcast_core
    Workflow::workflow
    Workflow::wfkafka
)

add_library(zvcast_http
  net/http_server_lite.cpp
)
zvcast_common_includes(zvcast_http)
target_link_libraries(zvcast_http
  PUBLIC
    zvcast_core
    Workflow::workflow
  PRIVATE
    Threads::Threads
)

# 服务发现模块：etcd v3 HTTP/JSON 注册、租约续期与列表发现。
add_library(zvcast_discovery
  discovery/registry.cpp
  discovery/etcd_registry.cpp
)
zvcast_common_includes(zvcast_discovery)
target_link_libraries(zvcast_discovery
  PUBLIC
    zvcast_core
  PRIVATE
    Threads::Threads
)
