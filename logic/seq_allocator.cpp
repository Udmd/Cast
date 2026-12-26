#include "seq_allocator.h"

#include <string>
#include <utility>

#include "logging.h"
#include "redis_store.h"
#include "session_dao.h"

namespace zvcast {
namespace {

constexpr int kMaxLeaseAttempts = 16;

}  // namespace

co::Task<int64_t> AllocateSessionSeq(SeriesWork* series, RedisStore* redis,
                                     SessionDao* sessions,
                                     const std::string& session_id,
                                     int64_t lease_batch) {
    if (!redis || session_id.empty()) co_return 0;
    if (lease_batch <= 0) lease_batch = 100;

    for (int attempt = 0; attempt < kMaxLeaseAttempts; ++attempt) {
        const RedisStore::SeqStepResult step =
            co_await redis->TryNextSessionSeq(series, session_id);
        if (step.status == RedisStore::SeqStepResult::Status::kIssued) {
            co_return step.seq;
        }
        if (step.status == RedisStore::SeqStepResult::Status::kError) {
            LOG_ERROR("TryNextSessionSeq failed session={}", session_id);
            co_return 0;
        }
        if (!sessions) {
            LOG_ERROR("session_seq lease requires mysql dao session={}",
                      session_id);
            co_return 0;
        }

        // step.seq 是 Redis 当前已有 seq（缺失为 0），仅用于首次建表/升级时
        // 保证 MySQL 初始水位不低于已发号。
        const int64_t floor_hint = step.seq > 0 ? step.seq : 0;
        auto [ok, lease, err] =
            co_await co::Await<bool, SessionSeqLease, std::string>(
                [&](auto done) {
                    sessions->LeaseSessionSeq(series, session_id, lease_batch,
                                              floor_hint, std::move(done));
                });
        if (!ok) {
            LOG_ERROR("LeaseSessionSeq failed session={} err={}", session_id,
                      err);
            co_return 0;
        }

        const RedisStore::SeqApplyResult applied =
            co_await redis->ApplySessionLeaseAndNext(
                series, session_id, lease.previous_high, lease.reserved_high);
        if (applied.status == RedisStore::SeqApplyResult::Status::kIssued) {
            co_return applied.seq;
        }
        if (applied.status == RedisStore::SeqApplyResult::Status::kError) {
            LOG_ERROR("ApplySessionLeaseAndNext failed session={}",
                      session_id);
            co_return 0;
        }
        // kRetry：并发竞争/MySQL 水位暂时落后于 Redis seq，重新读取再试。
    }
    LOG_ERROR("AllocateSessionSeq exhausted attempts session={}", session_id);
    co_return 0;
}

}  // namespace zvcast
