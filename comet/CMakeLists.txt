cmake_minimum_required(VERSION 3.14)

add_executable(comet_server
  main.cpp
  app.cpp
  websocket_utils.cpp
  conn_registry.cpp
  token_open.cpp
  ws_upgrade.cpp
  ws_server.cpp
  logic_srpc_client.cpp
  comet_push_service.cpp
)

target_link_libraries(comet_server
  PRIVATE
    zvcast_core
    zvcast_ticket
    zvcast_proto
    zvcast_discovery
    SRPC::srpc
    uWebSockets::uWS
    pthread
)

target_compile_options(comet_server PRIVATE "-I${SRPC_INCLUDE_DIR}")
