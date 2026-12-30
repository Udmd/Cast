cmake_minimum_required(VERSION 3.14)

add_executable(job_server
  main.cpp
  service.cpp
  persist_handler.cpp
  push_handler.cpp
  comet_srpc_client.cpp
)

target_link_libraries(job_server
  PRIVATE
    zvcast_core
    zvcast_mysql
    zvcast_kafka
    zvcast_proto
    zvcast_redis
    zvcast_discovery
    pthread
)

target_compile_options(job_server PRIVATE "-I${SRPC_INCLUDE_DIR}")
