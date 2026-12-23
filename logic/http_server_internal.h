#pragma once

// 内部共享辅助（仅供 HttpApiServer 各翻译单元使用）。

#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "co_task.h"
#include "json_util.h"
#include "message_dao.h"
#include "model.h"
#include "net/http_server_lite.h"
#include "redis_store.h"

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

// 限流统一响应：HTTP 429 + 信封 code=1007 + Retry-After 头（秒）。
void finish_rate_limited(const RequestContextPtr& ctx, int64_t retry_after_ms,
                         const std::string& message);

// 加载某用户的「仅自己删除」集合（Redis 缓存未加载时从 MySQL 回填一次）。
co::Task<bool> LoadHiddenMap(RedisStore* redis, MessageDao* messages,
                             SeriesWork* series, int64_t user_id,
                             RedisStore::HiddenMap* out);


// 直接以 JsonVal 作为 data（不经过字符串 → 再 parse 一遍），大响应热路径用。
void finish_json_val(const RequestContextPtr& ctx, int code,
                     const std::string& message, JsonVal data,
                     int http_code = 200);
// data_raw 已是序列化好的 JSON 值；直接拼信封，完全不 parse。
void finish_json_raw(const RequestContextPtr& ctx, int code,
                     const std::string& message, const std::string& data_raw,
                     int http_code = 200);

}  // namespace detail
}  // namespace zvcast
