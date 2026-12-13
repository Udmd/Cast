cmake_minimum_required(VERSION 3.14)

# 前端在 web/（Vite + React），由 pnpm build 产出 web/dist；
# 这里只编译托管它的静态文件服务器，启动脚本以 --doc-root web/dist 运行。
add_executable(web_demo_server
  web_server.cpp
)

target_link_libraries(web_demo_server
  PRIVATE
    zvcast_core
    zvcast_http
    pthread
)
