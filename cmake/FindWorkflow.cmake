# FindWorkflow.cmake — 从系统路径查找 Sogou Workflow。
include(FindPackageHandleStandardArgs)
find_package(Threads QUIET)
find_package(OpenSSL QUIET)

find_path(WORKFLOW_INCLUDE_DIR
  NAMES workflow/WFHttpServer.h
  PATHS /usr/local/include)

find_library(WORKFLOW_LIBRARY
  NAMES workflow
  PATHS /usr/local/lib)

find_library(WFKAFKA_LIBRARY
  NAMES wfkafka
  PATHS /usr/local/lib)

find_package_handle_standard_args(Workflow
  REQUIRED_VARS WORKFLOW_INCLUDE_DIR WORKFLOW_LIBRARY)

if(Workflow_FOUND AND NOT TARGET Workflow::workflow)
  set(_wf_link_libs "")
  if(TARGET OpenSSL::SSL)
    list(APPEND _wf_link_libs OpenSSL::SSL OpenSSL::Crypto)
  endif()
  list(APPEND _wf_link_libs pthread dl)
  if(TARGET Threads::Threads)
    list(APPEND _wf_link_libs Threads::Threads)
  endif()

  add_library(Workflow::workflow UNKNOWN IMPORTED)
  set_target_properties(Workflow::workflow PROPERTIES
    IMPORTED_LOCATION "${WORKFLOW_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${WORKFLOW_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "${_wf_link_libs}")
endif()

if(WFKAFKA_LIBRARY AND NOT TARGET Workflow::wfkafka)
  find_package(ZLIB QUIET)
  find_library(SNAPPY_LIB NAMES snappy)
  find_library(LZ4_LIB NAMES lz4)
  find_library(ZSTD_LIB NAMES zstd)
  set(_kfk_libs Workflow::workflow)
  if(TARGET ZLIB::ZLIB)
    list(APPEND _kfk_libs ZLIB::ZLIB)
  endif()
  if(SNAPPY_LIB)
    list(APPEND _kfk_libs ${SNAPPY_LIB})
  endif()
  if(LZ4_LIB)
    list(APPEND _kfk_libs ${LZ4_LIB})
  endif()
  if(ZSTD_LIB)
    list(APPEND _kfk_libs ${ZSTD_LIB})
  endif()
  add_library(Workflow::wfkafka UNKNOWN IMPORTED)
  set_target_properties(Workflow::wfkafka PROPERTIES
    IMPORTED_LOCATION "${WFKAFKA_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${WORKFLOW_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "${_kfk_libs}")
endif()
