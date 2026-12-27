#include "conversation_store.h"

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "logging.h"
#include "message_dao.h"
#include "proto_enums.h"
#include "recent_window.h"
#include "redis_store.h"
#include "series_push.h"
#include "session_dao.h"
#include "user_session_state_dao.h"
#include "workflow/WFTaskFactory.h"

namespace zvcast {
namespace {

constexpr int kRecentWriteRetries = 3;
constexpr int kRecentRetryBackoffMs = 20;

co::Task<void> DelayMs(SeriesWork* series, int ms) {
    if (ms <= 0) co_return;
    co_await co::Await<>([&](auto done) {
        auto* task = WFTaskFactory::create_timer_task(
            static_cast<long long>(ms) * 1000,
            [done](WFTimerTask*) mutable { done(); });
        if (!series_push(series, task)) done();
    });
}

Message ChatMessageToMessage(const ChatMessage& cm,
                             const std::string& fallback_session_id) {
    Message m;
    m.session_id = cm.session_id().empty() ? fallback_session_id
                                           : cm.session_id();
    m.msg_seq = cm.msg_seq();
    m.msg_id = cm.msg_id().empty()
                   ? fmt::format("{}-{}", m.session_id, m.msg_seq)
                   : cm.msg_id();
    m.sender_id = cm.sender_id();
    m.timestamp_ms = cm.timestamp_ms();
    m.msg_type = MsgTypeToString(cm.msg_type());
    if (m.msg_type.empty()) m.msg_type = "text";
    m.content_json = cm.content_json();
    m.client_msg_id = cm.client_msg_id();
    m.recalled = false;
    return m;
}

// 在 ParallelWork 的 Redis branch 上执行：分支 series 上挂 Redis 任务，
// 完成后写回调用方协程帧里的结果槽（调用方在 join 前保持挂起，帧有效）。
co::Task<void> FetchRecentHistory(RedisStore* redis, SeriesWork* branch,
                                  std::string session_id, int64_t anchor_seq,
                                  int limit, bool* ok,
                                  std::vector<Message>* out,
                                  std::string* err) {
    auto raw = co_await redis->ListRecentMessages(branch, session_id,
                                                 anchor_seq, limit);
    if (!raw) {
        *ok = false;
        *err = "redis recent query failed";
        co_return;
    }
    *ok = true;
    out->reserve(raw->size());
    for (const auto& packed : *raw) {
        ChatMessage cm;
        if (!cm.ParseFromString(packed)) {
            LOG_WARN("recent window corrupt ChatMessage session={}", session_id);
            continue;
        }
        if (cm.msg_seq() <= 0) continue;
        out->push_back(ChatMessageToMessage(cm, session_id));
    }
}

}  // namespace

co::Task<bool> ConversationStore::CacheRecentMessage(SeriesWork* series,
                                                     const ChatMessage& message) {
    // session_recent_keep <= 0 关闭热窗口；只有单聊/聊天室、非广播消息入窗。
    if (recent_keep_ <= 0) co_return true;
    if (!IsRecentWindowSession(message.session_id()) ||
        message.msg_seq() <= 0) {
        co_return true;
    }
    if (!redis_) co_return false;

    std::string packed;
    if (!message.SerializeToString(&packed)) {
        RecordRecentWindowFail();
        LOG_ERROR(
            "zvcast_recent_window_fail serialize failed session={} seq={}",
            message.session_id(), message.msg_seq());
        co_return false;
    }

    for (int attempt = 0; attempt <= kRecentWriteRetries; ++attempt) {
        if (attempt > 0) {
            co_await DelayMs(series, kRecentRetryBackoffMs * attempt);
        }
        const bool ok = co_await redis_->AddRecentMessage(
            series, message.session_id(), message.msg_seq(), packed);
        if (ok) co_return true;
        LOG_WARN("recent window write failed session={} seq={} try={}/{}",
                 message.session_id(), message.msg_seq(), attempt + 1,
                 kRecentWriteRetries + 1);
    }
    RecordRecentWindowFail();
    LOG_ERROR(
        "zvcast_recent_window_fail session={} seq={} retries={}",
        message.session_id(), message.msg_seq(), kRecentWriteRetries);
    co_return false;
}

co::Task<ConversationStore::HistoryResult> ConversationStore::GetHistory(
    SeriesWork* series, const std::string& session_id, int64_t anchor_seq,
    int limit) {
    HistoryResult result;
    limit = NormalizeHistoryLimit(limit);
    if (anchor_seq < 0) anchor_seq = 0;
    if (!messages_) {
        result.err = "message store unavailable";
        co_return result;
    }

    std::vector<Message> mysql_msgs;
    std::vector<Message> recent_msgs;
    std::string mysql_err;
    std::string redis_err;
    bool mysql_ok = false;
    bool redis_ok = false;

    const bool started = co_await co::Await<bool>([&](auto done) {
        const bool fanout_ok = series_fanout(
            series, 2,
            [done]() { done(true); },
            [&](SeriesWork* branch, size_t i) {
                if (i == 0) {
                    messages_->ListMessages(
                        branch, session_id, anchor_seq, limit,
                        [&](bool ok, std::vector<Message> msgs,
                            std::string err) {
                            mysql_ok = ok;
                            mysql_msgs = std::move(msgs);
                            mysql_err = std::move(err);
                        });
                    return;
                }
                if (recent_keep_ <= 0 || !IsRecentWindowSession(session_id) ||
                    !redis_) {
                    series_continue(branch, [&]() { redis_ok = true; });
                    return;
                }
                co::Spawn(FetchRecentHistory(redis_, branch, session_id,
                                             anchor_seq, limit, &redis_ok,
                                             &recent_msgs, &redis_err));
            });
        if (!fanout_ok) {
            mysql_err = "history parallel query failed to start";
            done(false);
        }
    });

    if (!started || !mysql_ok) {
        result.err = mysql_err.empty() ? "query history failed" : mysql_err;
        co_return result;
    }
    result.ok = true;
    if (!redis_ok) {
        LOG_ERROR(
            "recent window query failed, fallback to mysql session={} err={}",
            session_id, redis_err);
        result.messages =
            MergeHistoryMessages(mysql_msgs, {}, anchor_seq, limit);
        co_return result;
    }
    result.messages =
        MergeHistoryMessages(mysql_msgs, recent_msgs, anchor_seq, limit);
    co_return result;
}

co::Task<ConversationStore::MarkReadResult> ConversationStore::MarkRead(
    SeriesWork* series, int64_t user_id, const std::string& session_id,
    int64_t requested_read_seq) {
    MarkReadResult result;
    if (user_id <= 0 || session_id.empty()) {
        result.err = "invalid arguments";
        co_return result;
    }
    if (!states_) {
        result.err = "read state store unavailable";
        co_return result;
    }
    if (requested_read_seq < 0) requested_read_seq = 0;

    // 上界：当前已发出最大序号（含尚未落盘的消息）；Redis 无计数器时回退
    // MySQL 已落盘水位 session.last_msg_seq。
    int64_t issued = 0;
    bool have_upper = false;
    if (redis_) {
        auto seq = co_await redis_->PeekSessionIssuedSeq(series, session_id);
        if (seq && *seq > 0) {
            issued = *seq;
            have_upper = true;
        }
    }
    if (!have_upper && sessions_) {
        auto [sok, session, serr] =
            co_await co::Await<bool, Session, std::string>([&](auto done) {
                sessions_->GetSessionById(series, session_id, std::move(done));
            });
        if (sok) {
            issued = session.last_msg_seq;
        } else if (!serr.empty() && serr != "session not found") {
            LOG_WARN("MarkRead fallback persisted seq failed session={} err={}",
                     session_id, serr);
        }
    }
    int64_t target = std::min(requested_read_seq, issued);
    if (target < 0) target = 0;

    // 当前已读游标：优先读 Redis read_seq 缓存，命中时不再重复查 MySQL。
    // 缓存未命中才回源 MySQL；MySQL 侧写入仍走 GREATEST、Redis 走单调 Lua，
    // 即使缓存落后也不会让任一存储回退。
    int64_t current = 0;
    bool have_current = false;
    if (redis_) {
        auto cached = co_await redis_->GetReadSeqCache(series, session_id,
                                                       user_id);
        if (cached) {
            current = *cached;
            have_current = true;
        }
    }
    if (!have_current) {
        auto [ok, db_current, err] =
            co_await co::Await<bool, int64_t, std::string>([&](auto done) {
                states_->GetReadSeq(series, user_id, session_id,
                                    std::move(done));
            });
        if (!ok) {
            result.err = err.empty() ? "get read_seq failed" : err;
            co_return result;
        }
        current = db_current;
        if (target <= current) {
            if (redis_ && current > 0) {
                // 缓存缺失/落后时顺带回填到 MySQL 权威值（Lua 单调只升）。
                auto stored = co_await redis_->SetReadSeqMonotonic(
                    series, session_id, user_id, current);
                if (!stored) {
                    LOG_WARN("SetReadSeqMonotonic heal failed session={} uid={}",
                             session_id, user_id);
                }
            }
            result.ok = true;
            result.changed = false;
            result.read_seq = current;
            co_return result;
        }
    } else if (target <= current) {
        result.ok = true;
        result.changed = false;
        result.read_seq = current;
        co_return result;
    }

    auto [uok, uerr] = co_await co::Await<bool, std::string>([&](auto done) {
        states_->UpsertReadSeq(series, user_id, session_id, target,
                               std::move(done));
    });
    if (!uok) {
        result.err = uerr.empty() ? "mark read failed" : uerr;
        co_return result;
    }
    if (redis_) {
        auto stored = co_await redis_->SetReadSeqMonotonic(
            series, session_id, user_id, target);
        if (!stored) {
            LOG_WARN("SetReadSeqMonotonic failed session={} uid={} seq={}",
                     session_id, user_id, target);
        }
    }
    result.ok = true;
    result.changed = true;
    result.read_seq = target;
    co_return result;
}

co::Task<ConversationStore::UnreadResult> ConversationStore::GetUnread(
    SeriesWork* series, int64_t user_id, const std::string& session_id,
    int64_t join_seq) {
    UnreadResult result;
    if (user_id <= 0 || session_id.empty()) {
        result.err = "invalid arguments";
        co_return result;
    }

    int64_t read_seq = 0;
    bool cache_hit = false;
    if (redis_) {
        auto cached =
            co_await redis_->GetReadSeqCache(series, session_id, user_id);
        if (cached) {
            read_seq = *cached;
            cache_hit = true;
        }
    }
    if (!cache_hit) {
        if (!states_) {
            result.err = "read state store unavailable";
            co_return result;
        }
        auto [rok, db_read, rerr] =
            co_await co::Await<bool, int64_t, std::string>([&](auto done) {
                states_->GetReadSeq(series, user_id, session_id,
                                    std::move(done));
            });
        if (!rok) {
            result.err = rerr.empty() ? "get read_seq failed" : rerr;
            co_return result;
        }
        read_seq = db_read;
        if (redis_) {
            auto stored = co_await redis_->SetReadSeqMonotonic(
                series, session_id, user_id, read_seq);
            if (!stored) {
                LOG_WARN("backfill read_seq cache failed session={} uid={}",
                         session_id, user_id);
            }
        }
    }

    int64_t persisted = 0;
    if (sessions_) {
        auto [sok, session, serr] =
            co_await co::Await<bool, Session, std::string>([&](auto done) {
                sessions_->GetSessionById(series, session_id, std::move(done));
            });
        if (sok) {
            persisted = session.last_msg_seq;
        } else if (!serr.empty() && serr != "session not found") {
            LOG_WARN("GetUnread query session failed session={} err={}",
                     session_id, serr);
        }
    }

    const int64_t effective_read = std::max(read_seq, join_seq > 0 ? join_seq : 0);
    int64_t unread = persisted > effective_read ? persisted - effective_read : 0;
    if (redis_) {
        // 撤回控制消息与被撤回的原消息不计入未读。
        const int64_t special = co_await redis_->CountSpecialSeqsAfter(
            series, session_id, effective_read);
        if (special > 0) unread = std::max<int64_t>(0, unread - special);
    }
    result.ok = true;
    result.unread = unread;
    result.read_seq = read_seq;
    co_return result;
}

}  // namespace zvcast
