# FinduWebSockets.cmake — 从系统路径查找 uWebSockets 头文件 + uSockets 库。
include(FindPackageHandleStandardArgs)

find_path(UWEBSOCKETS_INCLUDE_DIR
  NAMES App.h
  PATH_SUFFIXES uWebSockets)

find_path(USOCKETS_INCLUDE_DIR
  NAMES libusockets.h
  PATH_SUFFIXES uSockets)

find_library(USOCKETS_LIBRARY
  NAMES uSockets usockets)

find_package_handle_standard_args(uWebSockets
  REQUIRED_VARS UWEBSOCKETS_INCLUDE_DIR USOCKETS_INCLUDE_DIR USOCKETS_LIBRARY)

if(uWebSockets_FOUND AND NOT TARGET uWebSockets::uWS)
  add_library(uWebSockets::uWS INTERFACE IMPORTED)
  set_target_properties(uWebSockets::uWS PROPERTIES
    INTERFACE_INCLUDE_DIRECTORIES
      "${UWEBSOCKETS_INCLUDE_DIR};${USOCKETS_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "${USOCKETS_LIBRARY};z"
    INTERFACE_COMPILE_DEFINITIONS "LIBUS_NO_SSL;UWS_NO_ZLIB")
endif()
