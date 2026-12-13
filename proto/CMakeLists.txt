cmake_minimum_required(VERSION 3.14)

find_package(Protobuf REQUIRED)

set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

set(cc_file ${GENERATED_DIR}/zvcast.pb.cc)
set(h_file ${GENERATED_DIR}/zvcast.pb.h)
set(srpc_file ${GENERATED_DIR}/zvcast.srpc.h)

add_custom_command(
  OUTPUT ${cc_file} ${h_file} ${srpc_file}
  COMMAND ${Protobuf_PROTOC_EXECUTABLE}
  ARGS --cpp_out=${GENERATED_DIR}
       -I ${CMAKE_CURRENT_SOURCE_DIR}
       ${CMAKE_CURRENT_SOURCE_DIR}/zvcast.proto
  COMMAND ${SRPC_GENERATOR}
  ARGS protobuf
       ${CMAKE_CURRENT_SOURCE_DIR}/zvcast.proto
       ${GENERATED_DIR}
  DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/zvcast.proto
)

add_library(zvcast_proto ${cc_file})
target_include_directories(zvcast_proto
  PUBLIC ${GENERATED_DIR} ${CMAKE_CURRENT_SOURCE_DIR} ${SRPC_INCLUDE_DIR})
target_link_libraries(zvcast_proto PUBLIC protobuf::libprotobuf SRPC::srpc)
