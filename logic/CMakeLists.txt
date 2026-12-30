cmake_minimum_required(VERSION 3.14)

# RedisStore 单独成库：Job Push 组也要读 route:<uid>。
add_library(zvcast_redis
  redis_store.cpp
)
target_include_directories(zvcast_redis
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}
)
target_link_libraries(zvcast_redis
  PUBLIC
    zvcast_core
    Workflow::workflow
)

add_executable(logic_server
  main.cpp
  logic_handler.cpp
  message_pipeline.cpp
  conversation_store.cpp
  seq_allocator.cpp
  srpc_service.cpp
  http_server.cpp
  http_handlers_auth.cpp
  http_handlers_message.cpp
  http_handlers_sync.cpp
  http_handlers_group.cpp
  http_handlers_chatroom.cpp
  http_handlers_admin.cpp
  group_dao.cpp
  room_dao.cpp
  user_dao.cpp
  session_dao.cpp
  message_dao.cpp
  user_session_state_dao.cpp
  ${CMAKE_SOURCE_DIR}/job/comet_srpc_client.cpp
)

target_link_libraries(logic_server
  PRIVATE
    zvcast_core
    zvcast_mysql
    zvcast_kafka
    zvcast_http
    zvcast_proto
    zvcast_redis
    zvcast_ticket
    zvcast_discovery
    SRPC::srpc
    pthread
)
