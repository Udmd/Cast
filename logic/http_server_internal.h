#pragma once

// 内部共享辅助（仅供 HttpApiServer 各翻译单元使用）。

#include <string>
#include <utility>
#include <vector>

#include "json_util.h"
#include "net/http_server_lite.h"

namespace zvcast {
namespace detail {

using RequestContextPtr = ::zvcast::net::RequestContextPtr;

extern std::string g_cors_allow_origin;  // 来自 conf cors_allow_origin

std::vector<std::pair<std::string, std::string>> CorsHeaders();

// body 非空且是 JSON 对象才返回 true。
bool ParseJsonObject(const std::string& body, JsonDoc* out);

std::string GenerateSecureToken();

// 统一信封 {"code":..,"message":..,"data":{..}}。
void finish_json(const RequestContextPtr& ctx, int code,
                 const std::string& message, const std::string& data_json = "{}",
                 int http_code = 200);
void finish_error(const RequestContextPtr& ctx, int code,
                  const std::string& message);

}  // namespace detail
}  // namespace zvcast
