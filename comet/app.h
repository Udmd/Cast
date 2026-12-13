#pragma once

#include "config.h"

namespace zvcast {

// 运行 comet 进程：启动 WebSocket 服务器和 CometService
void RunComet(const Config& cfg);

}  // namespace zvcast
