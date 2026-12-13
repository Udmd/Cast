#pragma once

// 项目里的 fmt::format / fmt::join 统一走 spdlog 自带的 fmt。
// 业务代码包含本头文件，不要直接写 <spdlog/fmt/fmt.h>。
#include <spdlog/fmt/fmt.h>
#include <spdlog/fmt/ranges.h>
