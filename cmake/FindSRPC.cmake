# FindSRPC.cmake — 从系统路径查找 Sogou SRPC（依赖 Workflow）。
include(FindPackageHandleStandardArgs)
find_package(OpenSSL QUIET)
find_package(Protobuf QUIET)

find_path(SRPC_INCLUDE_DIR
  NAMES srpc/rpc_types.h
  PATHS /usr/local/include)

find_library(SRPC_LIBRARY
  NAMES libsrpc.a srpc
  PATHS /usr/local/lib)

find_program(SRPC_GENERATOR
  NAMES srpc_generator
  PATHS /usr/local/bin)

find_library(SRPC_LZ4_LIBRARY NAMES liblz4.a lz4)
find_library(SRPC_SNAPPY_LIBRARY NAMES libsnappy.a snappy)

find_package_handle_standard_args(SRPC
  REQUIRED_VARS SRPC_INCLUDE_DIR SRPC_LIBRARY SRPC_GENERATOR)

if(SRPC_FOUND AND NOT TARGET SRPC::srpc)
  set(_srpc_link_libs "")
  if(TARGET Workflow::workflow)
    list(APPEND _srpc_link_libs Workflow::workflow)
  endif()
  if(TARGET protobuf::libprotobuf)
    list(APPEND _srpc_link_libs protobuf::libprotobuf)
  endif()
  if(TARGET OpenSSL::SSL)
    list(APPEND _srpc_link_libs OpenSSL::SSL OpenSSL::Crypto)
  endif()
  if(SRPC_SNAPPY_LIBRARY)
    list(APPEND _srpc_link_libs ${SRPC_SNAPPY_LIBRARY})
  endif()
  if(SRPC_LZ4_LIBRARY)
    list(APPEND _srpc_link_libs ${SRPC_LZ4_LIBRARY})
  endif()
  list(APPEND _srpc_link_libs z pthread dl)

  add_library(SRPC::srpc UNKNOWN IMPORTED)
  set_target_properties(SRPC::srpc PROPERTIES
    IMPORTED_LOCATION "${SRPC_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${SRPC_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "${_srpc_link_libs}")
endif()
