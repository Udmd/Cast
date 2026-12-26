#pragma once

#include <cstdint>
#include <string>

#include "co_task.h"
#include "series_push.h"

namespace zvcast {

class RedisStore;
class SessionDao;

// 会话序号分配（MySQL durable 号段预留 + Redis 内 INCR）：
//   1. Redis 有可用号段 (seq, ceil] 时直接 INCR；
//   2. 没有号段 / seq 或 ceil 丢失时，先在 MySQL `session_seq` 原子预租
//      (previous_high, new_high]（reserved_high 持久加 batch）；
//   3. 把号段应用到 Redis：若 seq 丢失则从 previous_high 之后续号，
//      绝不从 0/1 重发；正常路径 seq 连续 +1。
// 返回 <=0 表示分配失败（Redis / MySQL 故障）。
co::Task<int64_t> AllocateSessionSeq(SeriesWork* series, RedisStore* redis,
                                     SessionDao* sessions,
                                     const std::string& session_id,
                                     int64_t lease_batch);

}  // namespace zvcast
