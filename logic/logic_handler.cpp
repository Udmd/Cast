#include "logic_handler.h"

#include <algorithm>
#include <chrono>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "hot_message.h"
#include "json_util.h"
#include "logging.h"
#include "model.h"
#include "msg_idemp.h"
#include "seq_allocator.h"

namespace zvcast {
namespace {

void SetError(ErrorInfo* e, int code, const std::string& msg) {
    e->set_code(code);
    e->set_message(msg);
}

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::set<int64_t> ParseAdminIds(const std::string& spec) {
    std::set<int64_t> ids;
    std::stringstream ss(spec);
    std::string item;
    while (std::getline(ss, item, ',')) {
        const auto b = item.find_first_not_of(" \t\r\n");
        const auto e = item.find_last_not_of(" \t\r\n");
        if (b == std::string::npos) continue;
        try {
            const int64_t id = std::stoll(item.substr(b, e - b + 1));
            if (id > 0) ids.insert(id);
        } catch (...) {
        }
    }
    return ids;
}

// content_json 是浏览器上行的整帧；补上 msg_id / msg_seq / create_time /
// from_user_id 就是对端收到的推送帧。
ChatMessage BuildChatMessage(const UpstreamMessageRequest& req,
                             const std::string& session_id, int64_t msg_seq) {
    const int64_t now_ms = NowMs();
    const std::string msg_id = fmt::format("{}-{}", session_id, msg_seq);
    ChatMessage cm;
    cm.set_msg_id(msg_id);
    cm.set_session_id(session_id);
    cm.set_msg_seq(msg_seq);
    cm.set_sender_id(req.from_user_id());
    cm.set_timestamp_ms(now_ms);
    cm.set_msg_type(MSG_TYPE_TEXT);
    cm.set_content_json(EnrichPushJson(req.content_json(), msg_id, msg_seq, now_ms,
                                       req.from_user_id(), req.client_msg_id()));
    cm.set_client_msg_id(req.client_msg_id());
    return cm;
}

PushToCometRequest BuildRecord(const UpstreamMessageRequest& req,
                               const ChatMessage& cm,
                               const std::string& session_id,
                               int64_t from_uid, int64_t to_uid) {
    PushToCometRequest record;
    record.set_kind(PUSH_KIND_MESSAGE);
    *record.mutable_message() = cm;
    // 对端 + 发送方自己的其它连接（from_self=true，Comet 会排除 src_conn_id）。
    record.add_targets()->set_user_id(to_uid);
    if (from_uid != to_uid) {
        auto* self_target = record.add_targets();
        self_target->set_user_id(from_uid);
        self_target->set_from_self(true);
    } else {
        record.mutable_targets(0)->set_from_self(true);
    }
    record.set_scene(SCENE_SINGLE);
    record.set_to_user_id(to_uid);
    record.set_src_comet_id(req.comet_id());
    record.set_src_conn_id(req.conn_id());
    return record;
}

}  // namespace

LogicHandler::LogicHandler(RedisStore* redis, KafkaProducer* producer,
                           MessageDao* messages, GroupDao* groups,
                           GroupCache* group_cache, SessionDao* sessions,
                           const Config& cfg)
    : redis_(redis),
      producer_(producer),
      messages_(messages),
      groups_(groups),
      group_cache_(group_cache),
      sessions_(sessions),
      recent_store_(redis, messages, cfg.session_recent_keep),
      recall_window_sec_(cfg.recall_window_sec >= 0 ? cfg.recall_window_sec
                                                     : 120),
      group_cache_ttl_ms_(cfg.group_member_cache_ms > 0
                              ? std::min(cfg.group_member_cache_ms, 1000)
                              : 1000),
      idemp_pending_ttl_sec_(cfg.idemp_pending_ttl_sec > 0
                                 ? cfg.idemp_pending_ttl_sec
                                 : 30),
      idemp_done_ttl_sec_(cfg.idemp_done_ttl_sec > 0 ? cfg.idemp_done_ttl_sec
                                                     : 86400),
      seq_lease_batch_(cfg.seq_lease_batch > 0 ? cfg.seq_lease_batch : 100),
      admin_user_ids_(ParseAdminIds(cfg.admin_user_ids)),
      comet_addrs_(ParseCometTargets(cfg.comet_targets)) {
    // 单机默认部署兼容：logic.conf 没写 comet_targets 时也能把 typing 推到本机 comet-1。
    if (comet_addrs_.empty()) {
        comet_addrs_.emplace("comet-1", "127.0.0.1:9205");
    }
    if (cfg.rate_limit_enabled) {
        send_user_spec_ = ParseRateSpec(cfg.send_rate_per_user);
        send_room_spec_ = ParseRateSpec(cfg.send_rate_per_room);
    }
}

bool LogicHandler::AllowSend(int64_t uid, const std::string& session_id) {
    if (!send_user_spec_.enabled && !send_room_spec_.enabled) return true;
    const int64_t now_ms = SteadyNowMs();
    if (send_user_spec_.enabled) {
        std::string key = "u:";
        key += std::to_string(uid);
        const RateDecision d =
            send_limiter_.Allow(key, send_user_spec_, now_ms);
        if (!d.allowed) return false;
    }
    if (send_room_spec_.enabled) {
        std::string key = "r:";
        key += session_id;
        const RateDecision d =
            send_limiter_.Allow(key, send_room_spec_, now_ms);
        if (!d.allowed) return false;
    }
    return true;
}

bool LogicHandler::IsAdminUid(int64_t uid) const {
    return uid > 0 && admin_user_ids_.count(uid) > 0;
}

co::Task<bool> LogicHandler::CompleteIdempotencyWithRetry(
    SeriesWork* series, int64_t uid, std::string client_msg_id,
    std::string owner, std::string packed) {
    for (int attempt = 0; attempt < 3; ++attempt) {
        const bool ok = co_await redis_->CompleteIdempotency(
            series, uid, client_msg_id, owner, packed, idemp_done_ttl_sec_);
        if (ok) co_return true;
    }
    LOG_ERROR(
        "idempotency complete failed after retries uid={} cid={}",
        uid, client_msg_id);
    co_return false;
}

co::Task<void> LogicHandler::VerifyToken(SeriesWork* series,
                                         const VerifyTokenRequest* req,
                                         VerifyTokenReply* resp) {
    const int64_t uid = co_await redis_->GetUserIdByToken(series, req->token());
    if (uid <= 0) {
        SetError(resp->mutable_error(), 401, "invalid or expired token");
        co_return;
    }
    const bool routed =
        co_await redis_->AddRoute(series, uid, req->conn_id(), req->comet_id());
    if (!routed) {
        SetError(resp->mutable_error(), 503, "write route failed");
        co_return;
    }
    resp->set_user_id(uid);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::SendUpstream(SeriesWork* series,
                                          const UpstreamMessageRequest* req,
                                          UpstreamMessageReply* resp) {
    if (req->kind() == UPSTREAM_RECALL) {
        co_await HandleRecall(series, req, resp);
        co_return;
    }
    if (req->kind() == UPSTREAM_DELETE) {
        co_await HandleDeleteSelf(series, req, resp);
        co_return;
    }
    if (req->kind() == UPSTREAM_TYPING) {
        co_await HandleTyping(series, req, resp);
        co_return;
    }
    if (req->scene() == SCENE_GROUP || req->group_id() > 0 ||
        ParseGroupSessionId(req->session_id()).has_value()) {
        co_await SendGroupChat(series, req, resp);
        co_return;
    }
    co_await SendChat(series, req, resp);
}

co::Task<void> LogicHandler::SendChat(SeriesWork* series,
                                      const UpstreamMessageRequest* req,
                                      UpstreamMessageReply* resp) {
    // proto 是 int64_t，这里是进入强类型的边界：校验一次，之后只传 UserId。
    const UserId from{req->from_user_id()};
    const UserId to{req->to_user_id()};
    if (req->scene() != SCENE_SINGLE) {
        SetError(resp->mutable_error(), 400, "unsupported scene");
        co_return;
    }
    if (!from.valid() || !to.valid()) {
        SetError(resp->mutable_error(), 400, "from/to user_id must be positive");
        co_return;
    }
    const std::string session_id = MakeSingleSessionId(from, to);

    // 0. 幂等：client_msg_id 为空跳过；否则先 Claim（在限流与 INCR 之前，
    //    DONE 回放不占号也不消耗发号配额）。
    const bool idemp_on = !req->client_msg_id().empty();
    std::string idemp_owner;
    bool claimed = false;
    if (idemp_on) {
        idemp_owner = MakeIdempOwner();
        const std::string fingerprint = ComputeMsgFingerprint(
            from.value(), static_cast<int>(req->scene()), to.value(), 0,
            req->content_json());
        const RedisStore::IdempClaimResult claim =
            co_await redis_->ClaimIdempotency(
                series, from.value(), req->client_msg_id(), fingerprint,
                idemp_owner, idemp_pending_ttl_sec_);
        if (claim.status == RedisStore::IdempClaimStatus::kError) {
            SetError(resp->mutable_error(), 500, "idempotency claim failed");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kConflict) {
            SetError(resp->mutable_error(), 409,
                     "client_msg_id payload conflict");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kInFlight) {
            SetError(resp->mutable_error(), 409, "message is in flight");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kDone ||
            claim.status == RedisStore::IdempClaimStatus::kPrepared) {
            ChatMessage cm;
            if (!UnpackFullIdempotency(claim.packed, &cm)) {
                LOG_ERROR("corrupt idempotency packed uid={} cid={}",
                          from.value(), req->client_msg_id());
                SetError(resp->mutable_error(), 500,
                         "corrupt idempotency state");
                co_return;
            }
            if (claim.status == RedisStore::IdempClaimStatus::kDone) {
                // 回放原 ACK，并补写一次热窗口（可能已被裁剪或丢失）。
                const bool hot_ok = co_await redis_->AddHotMessage(
                    series, cm.session_id(), cm.msg_seq(),
                    HotMessageToJson(cm), from.value(), to.value(),
                    cm.timestamp_ms());
                if (!hot_ok) {
                    LOG_WARN("AddHotMessage replay failed session={} seq={}",
                             cm.session_id(), cm.msg_seq());
                }
                *resp->mutable_message() = std::move(cm);
                SetError(resp->mutable_error(), 0, "ok");
                co_return;
            }
            // PREPARED：禁止再次 INCR，复用原 ChatMessage 重投 Kafka。
            const std::string sealed_owner =
                claim.owner.empty() ? idemp_owner : claim.owner;
            PushToCometRequest record =
                BuildRecord(*req, cm, cm.session_id(), from.value(),
                            to.value());
            std::string payload;
            if (!record.SerializeToString(&payload)) {
                SetError(resp->mutable_error(), 500,
                         "serialize kafka record failed");
                co_return;
            }
            const bool resent = co_await co::Await<bool>([&](auto done) {
                producer_->Produce(series, cm.session_id(), payload,
                                   std::move(done));
            });
            if (!resent) {
                LOG_ERROR("Kafka replay failed session={} seq={}",
                          cm.session_id(), cm.msg_seq());
                SetError(resp->mutable_error(), 500,
                         "send message to kafka failed");
                co_return;
            }
            const bool hot_ok = co_await redis_->AddHotMessage(
                series, cm.session_id(), cm.msg_seq(), HotMessageToJson(cm),
                from.value(), to.value(), cm.timestamp_ms());
            if (!hot_ok) {
                LOG_WARN("AddHotMessage replay failed session={} seq={}",
                         cm.session_id(), cm.msg_seq());
            }
            // Kafka 已确认：ACK 前写入近期消息窗口（失败仅告警，不回滚）。
            co_await recent_store_.CacheRecentMessage(series, cm);
            co_await CompleteIdempotencyWithRetry(
                series, from.value(), req->client_msg_id(), sealed_owner,
                claim.packed);
            *resp->mutable_message() = std::move(cm);
            SetError(resp->mutable_error(), 0, "ok");
            co_return;
        }
        claimed = true;  // kClaimed
    }

    // 限流判定必须在 INCR 发号之前：超限不占用 session 序号。
    if (!AllowSend(from.value(), session_id)) {
        if (claimed) {
            co_await redis_->AbortIdempotency(
                series, from.value(), req->client_msg_id(), idemp_owner);
        }
        SetError(resp->mutable_error(), 1007, "rate limit exceeded: send too fast");
        co_return;
    }

    // 1. 发号：会话内单调递增，Redis INCR 是唯一权威源。
    const int64_t msg_seq = co_await AllocateSessionSeq(
        series, redis_, sessions_, session_id, seq_lease_batch_);
    if (msg_seq <= 0) {
        // 序号没发出去：只清理自己的 CLAIMED 状态，绝不 DECR。
        if (claimed) {
            co_await redis_->AbortIdempotency(
                series, from.value(), req->client_msg_id(), idemp_owner);
        }
        SetError(resp->mutable_error(), 500, "allocate msg_seq failed");
        co_return;
    }

    // 2. 组好完整 ChatMessage 并封存 packed，然后才允许发 Kafka。
    ChatMessage cm = BuildChatMessage(*req, session_id, msg_seq);
    std::string packed;
    if (claimed) {
        packed = PackFullIdempotency(cm);
        if (packed.empty()) {
            SetError(resp->mutable_error(), 500,
                     "pack idempotency state failed");
            co_return;
        }
        const bool prepared = co_await redis_->PrepareIdempotency(
            series, from.value(), req->client_msg_id(), idemp_owner, packed,
            idemp_pending_ttl_sec_);
        if (!prepared) {
            LOG_ERROR("idempotency prepare failed uid={} cid={} session={} seq={}",
                      from.value(), req->client_msg_id(), session_id, msg_seq);
            SetError(resp->mutable_error(), 500, "idempotency prepare failed");
            co_return;
        }
    }

    // 3. 一条 Kafka 记录，Push 组和 Persist 组都读它。key=session_id：同会话同分区，保序。
    PushToCometRequest record =
        BuildRecord(*req, cm, session_id, from.value(), to.value());
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        SetError(resp->mutable_error(), 500, "serialize kafka record failed");
        co_return;
    }

    // 4. acks=all 确认之后才算「系统已接收」。失败时号已经占掉了，不回退；
    //    幂等状态停在 PREPARED，下次重发复用原 msg_seq 重投。
    const bool sent = co_await co::Await<bool>([&](auto done) {
        producer_->Produce(series, session_id, payload, std::move(done));
    });
    if (!sent) {
        LOG_ERROR("Kafka produce failed session={} seq={}", session_id, msg_seq);
        SetError(resp->mutable_error(), 500, "send message to kafka failed");
        co_return;
    }

    // 5. 写 Redis 热窗口：ACK 后立刻 /api/sync 或 history 就能读到，不等 Job 落盘。
    const std::string hot_json = HotMessageToJson(cm);
    const bool hot_ok = co_await redis_->AddHotMessage(
        series, session_id, msg_seq, hot_json, from.value(), to.value(),
        cm.timestamp_ms());
    if (!hot_ok) {
        LOG_WARN("AddHotMessage failed session={} seq={}", session_id, msg_seq);
    }
    // 5b. 近期消息窗口：Kafka acks=all 成功后、回 ACK 前写入，读历史可立即看到。
    co_await recent_store_.CacheRecentMessage(series, cm);

    // 6. 已确认送达：幂等状态推进到 DONE，后续同 ID 重发直接回放 ACK。
    if (claimed) {
        co_await CompleteIdempotencyWithRetry(
            series, from.value(), req->client_msg_id(), idemp_owner, packed);
    }

    *resp->mutable_message() = std::move(cm);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<std::optional<std::vector<int64_t>>> LogicHandler::LoadGroupMembers(
    SeriesWork* series, int64_t gid) {
    if (gid <= 0) co_return std::nullopt;
    if (group_cache_) {
        if (auto cached = group_cache_->GetFresh(gid)) co_return cached;
    }
    if (!groups_) co_return std::nullopt;
    auto [ok, ids, err] =
        co_await co::Await<bool, std::vector<int64_t>, std::string>(
            [&](auto done) {
                groups_->ListMemberIds(series, gid, std::move(done));
            });
    if (!ok) {
        LOG_WARN("ListMemberIds failed gid={} err={}", gid, err);
        co_return std::nullopt;
    }
    if (group_cache_) group_cache_->Put(gid, ids, group_cache_ttl_ms_);
    co_return ids;
}

co::Task<void> LogicHandler::SendGroupChat(SeriesWork* series,
                                           const UpstreamMessageRequest* req,
                                           UpstreamMessageReply* resp) {
    const UserId from{req->from_user_id()};
    int64_t gid = req->group_id();
    if (gid <= 0) {
        if (auto parsed = ParseGroupSessionId(req->session_id())) gid = *parsed;
    }
    if (!from.valid() || gid <= 0) {
        SetError(resp->mutable_error(), 5001, "group not found or invalid");
        co_return;
    }
    auto members = co_await LoadGroupMembers(series, gid);
    if (!members) {
        SetError(resp->mutable_error(), 5001, "group not found");
        co_return;
    }
    if (std::find(members->begin(), members->end(), from.value()) ==
        members->end()) {
        SetError(resp->mutable_error(), 5001, "not a member of group");
        co_return;
    }
    const std::string session_id = MakeGroupSessionId(gid);

    const bool idemp_on = !req->client_msg_id().empty();
    std::string idemp_owner;
    bool claimed = false;
    if (idemp_on) {
        idemp_owner = MakeIdempOwner();
        const std::string fingerprint = ComputeMsgFingerprint(
            from.value(), static_cast<int>(req->scene()), 0, 0,
            req->content_json());
        const RedisStore::IdempClaimResult claim =
            co_await redis_->ClaimIdempotency(
                series, from.value(), req->client_msg_id(), fingerprint,
                idemp_owner, idemp_pending_ttl_sec_);
        if (claim.status == RedisStore::IdempClaimStatus::kError) {
            SetError(resp->mutable_error(), 500, "idempotency claim failed");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kConflict) {
            SetError(resp->mutable_error(), 409,
                     "client_msg_id payload conflict");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kInFlight) {
            SetError(resp->mutable_error(), 409, "message is in flight");
            co_return;
        }
        if (claim.status == RedisStore::IdempClaimStatus::kDone ||
            claim.status == RedisStore::IdempClaimStatus::kPrepared) {
            ChatMessage cm;
            if (!UnpackFullIdempotency(claim.packed, &cm)) {
                LOG_ERROR("corrupt idempotency packed uid={} cid={}",
                          from.value(), req->client_msg_id());
                SetError(resp->mutable_error(), 500,
                         "corrupt idempotency state");
                co_return;
            }
            if (claim.status == RedisStore::IdempClaimStatus::kDone) {
                if (!co_await redis_->AddHotMessage(
                        series, cm.session_id(), cm.msg_seq(),
                        HotMessageToJson(cm), from.value(), 0,
                        cm.timestamp_ms())) {
                    LOG_WARN("AddHotMessage replay group failed session={} seq={}",
                             cm.session_id(), cm.msg_seq());
                }
                *resp->mutable_message() = std::move(cm);
                SetError(resp->mutable_error(), 0, "ok");
                co_return;
            }
            // PREPARED：禁止再次 INCR，复用原 ChatMessage 重投 Kafka。
            const std::string sealed_owner =
                claim.owner.empty() ? idemp_owner : claim.owner;
            PushToCometRequest record;
            record.set_kind(PUSH_KIND_MESSAGE);
            *record.mutable_message() = cm;
            record.set_scene(SCENE_GROUP);
            record.set_to_user_id(0);
            record.set_src_comet_id(req->comet_id());
            record.set_src_conn_id(req->conn_id());
            for (int64_t uid : *members) {
                if (uid <= 0) continue;
                auto* target = record.add_targets();
                target->set_user_id(uid);
                if (uid == from.value()) target->set_from_self(true);
            }
            std::string payload;
            if (!record.SerializeToString(&payload)) {
                SetError(resp->mutable_error(), 500,
                         "serialize kafka record failed");
                co_return;
            }
            const bool resent = co_await co::Await<bool>([&](auto done) {
                producer_->Produce(series, cm.session_id(), payload,
                                   std::move(done));
            });
            if (!resent) {
                LOG_ERROR("Kafka replay group failed session={} seq={}",
                          cm.session_id(), cm.msg_seq());
                SetError(resp->mutable_error(), 500,
                         "send message to kafka failed");
                co_return;
            }
            if (!co_await redis_->AddHotMessage(
                    series, cm.session_id(), cm.msg_seq(),
                    HotMessageToJson(cm), from.value(), 0,
                    cm.timestamp_ms())) {
                LOG_WARN("AddHotMessage replay group failed session={} seq={}",
                         cm.session_id(), cm.msg_seq());
            }
            co_await CompleteIdempotencyWithRetry(
                series, from.value(), req->client_msg_id(), sealed_owner,
                claim.packed);
            *resp->mutable_message() = std::move(cm);
            SetError(resp->mutable_error(), 0, "ok");
            co_return;
        }
        claimed = true;
    }

    if (!AllowSend(from.value(), session_id)) {
        if (claimed) {
            co_await redis_->AbortIdempotency(
                series, from.value(), req->client_msg_id(), idemp_owner);
        }
        SetError(resp->mutable_error(), 1007, "rate limit exceeded: send too fast");
        co_return;
    }
    const int64_t msg_seq = co_await AllocateSessionSeq(
        series, redis_, sessions_, session_id, seq_lease_batch_);
    if (msg_seq <= 0) {
        if (claimed) {
            co_await redis_->AbortIdempotency(
                series, from.value(), req->client_msg_id(), idemp_owner);
        }
        SetError(resp->mutable_error(), 500, "allocate msg_seq failed");
        co_return;
    }
    ChatMessage cm = BuildChatMessage(*req, session_id, msg_seq);
    std::string packed;
    if (claimed) {
        packed = PackFullIdempotency(cm);
        if (packed.empty()) {
            SetError(resp->mutable_error(), 500,
                     "pack idempotency state failed");
            co_return;
        }
        const bool prepared = co_await redis_->PrepareIdempotency(
            series, from.value(), req->client_msg_id(), idemp_owner, packed,
            idemp_pending_ttl_sec_);
        if (!prepared) {
            LOG_ERROR("idempotency prepare failed uid={} cid={} session={} seq={}",
                      from.value(), req->client_msg_id(), session_id, msg_seq);
            SetError(resp->mutable_error(), 500, "idempotency prepare failed");
            co_return;
        }
    }
    PushToCometRequest record;
    record.set_kind(PUSH_KIND_MESSAGE);
    *record.mutable_message() = cm;
    record.set_scene(SCENE_GROUP);
    record.set_to_user_id(0);
    record.set_src_comet_id(req->comet_id());
    record.set_src_conn_id(req->conn_id());
    for (int64_t uid : *members) {
        if (uid <= 0) continue;
        auto* target = record.add_targets();
        target->set_user_id(uid);
        if (uid == from.value()) target->set_from_self(true);
    }
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        SetError(resp->mutable_error(), 500, "serialize kafka record failed");
        co_return;
    }
    const bool sent = co_await co::Await<bool>([&](auto done) {
        producer_->Produce(series, session_id, payload, std::move(done));
    });
    if (!sent) {
        LOG_ERROR("Kafka produce group failed session={} seq={}", session_id,
                  msg_seq);
        SetError(resp->mutable_error(), 500, "send message to kafka failed");
        co_return;
    }
    // 群消息热窗口只写 hotmsg:<sid>，群会话发现靠 group_member 持久表；
    // 不逐个成员写 hot:user，避免 500 人群扇出时产生 500 次额外索引写。
    if (!co_await redis_->AddHotMessage(series, session_id, msg_seq,
                                        HotMessageToJson(cm), from.value(), 0,
                                        cm.timestamp_ms())) {
        LOG_WARN("AddHotMessage group failed session={} seq={}", session_id,
                 msg_seq);
    }
    if (claimed) {
        co_await CompleteIdempotencyWithRetry(
            series, from.value(), req->client_msg_id(), idemp_owner, packed);
    }

    *resp->mutable_message() = std::move(cm);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::HandleRecall(SeriesWork* series,
                                          const UpstreamMessageRequest* req,
                                          UpstreamMessageReply* resp) {
    const UserId from{req->from_user_id()};
    std::string session_id = req->session_id();
    const int64_t target_seq = req->msg_seq();
    if (!from.valid() || target_seq <= 0) {
        SetError(resp->mutable_error(), 3001, "message not found");
        co_return;
    }

    // 识别群聊 / 单聊：群聊按 group_member 校验成员，扇出到全体当前成员；
    // 单聊保持原逻辑（会话对端 + 发送方自己的其它连接）。
    bool is_group = false;
    int64_t gid = req->group_id();
    if (gid > 0) {
        is_group = true;
        if (session_id.empty()) session_id = MakeGroupSessionId(gid);
    } else if (req->scene() == SCENE_GROUP) {
        if (auto parsed = ParseGroupSessionId(session_id)) {
            gid = *parsed;
            is_group = true;
        } else {
            SetError(resp->mutable_error(), 5001, "group not found or invalid");
            co_return;
        }
    } else if (auto parsed = ParseGroupSessionId(session_id)) {
        gid = *parsed;
        is_group = true;
    }
    if (session_id.empty()) {
        SetError(resp->mutable_error(), 3001, "message not found");
        co_return;
    }

    std::vector<int64_t> group_members;
    UserId peer{0};
    if (is_group) {
        auto members = co_await LoadGroupMembers(series, gid);
        if (!members) {
            SetError(resp->mutable_error(), 5001, "group not found");
            co_return;
        }
        if (std::find(members->begin(), members->end(), from.value()) ==
            members->end()) {
            SetError(resp->mutable_error(), 5001, "not a member of group");
            co_return;
        }
        group_members = std::move(*members);
    } else {
        const auto peers = ParseSingleSessionPeers(session_id);
        if (!peers || (from != peers->low && from != peers->high)) {
            SetError(resp->mutable_error(), 3002,
                     "not allowed: not a session member");
            co_return;
        }
        peer = UserId{from == peers->low ? peers->high.value()
                                         : peers->low.value()};
    }
    const int64_t now_ms = NowMs();

    // 1. 查目标消息：先热窗口（未落盘也可见），再回源 MySQL。
    Message target;
    bool found = false;
    auto hot_json =
        co_await redis_->GetHotMessageJson(series, session_id, target_seq);
    if (hot_json) found = HttpMessageJsonToMessage(*hot_json, &target);
    if (!found && messages_) {
        auto [f, msg, err] =
            co_await co::Await<bool, Message, std::string>([&](auto done) {
                messages_->GetMessageByPk(series, session_id, target_seq,
                                          std::move(done));
            });
        if (f) {
            target = std::move(msg);
            found = true;
        } else if (!err.empty() && err != "message not found") {
            SetError(resp->mutable_error(), 500,
                     fmt::format("query message failed: {}", err));
            co_return;
        }
    }
    if (!found) {
        SetError(resp->mutable_error(), 3001, "message not found");
        co_return;
    }
    if (target.session_id.empty()) target.session_id = session_id;
    if (target.msg_id.empty()) {
        target.msg_id = fmt::format("{}-{}", session_id, target.msg_seq);
    }
    if (target.msg_type == "recall") {
        SetError(resp->mutable_error(), 3004,
                 "cannot recall a recall control message");
        co_return;
    }
    if (target.recalled) {
        SetError(resp->mutable_error(), 3004, "message already recalled");
        co_return;
    }

    // 2. 权限校验：发送者 + 时间窗；管理员不限制时限（也不限制发送者）。
    bool is_admin = IsAdminUid(from.value());
    if (!is_admin) is_admin = co_await redis_->GetAdminFlag(series, from.value());
    if (!is_admin) {
        if (target.sender_id != from.value()) {
            SetError(resp->mutable_error(), 3002,
                     "not allowed: can only recall your own message");
            co_return;
        }
        // recall_window_sec=0 表示立刻超时（便于测试），负数才视为关闭限制。
        if (recall_window_sec_ >= 0 &&
            now_ms - target.timestamp_ms >
                static_cast<int64_t>(recall_window_sec_) * 1000) {
            SetError(resp->mutable_error(), 3003,
                     "recall timeout: message exceeds recall window");
            co_return;
        }
    }

    // 3. 校验通过后才占号：撤回本身是一条控制消息，拿一个新的 msg_seq。
    if (!AllowSend(from.value(), session_id)) {
        SetError(resp->mutable_error(), 1007, "rate limit exceeded: send too fast");
        co_return;
    }
    const int64_t msg_seq = co_await AllocateSessionSeq(
        series, redis_, sessions_, session_id, seq_lease_batch_);
    if (msg_seq <= 0) {
        SetError(resp->mutable_error(), 500, "allocate msg_seq failed");
        co_return;
    }
    const std::string recall_msg_id = fmt::format("{}-{}", session_id, msg_seq);
    ChatMessage cm;
    cm.set_msg_id(recall_msg_id);
    cm.set_session_id(session_id);
    cm.set_msg_seq(msg_seq);
    cm.set_sender_id(from.value());
    cm.set_timestamp_ms(now_ms);
    cm.set_msg_type(MSG_TYPE_RECALL);
    cm.set_client_msg_id(req->client_msg_id());
    cm.set_content_json(BuildRecallContentJson(
        session_id, recall_msg_id, msg_seq, target_seq, from.value(),
        is_group ? 0 : peer.value(), now_ms));
    cm.set_recall_msg_seq(target_seq);
    cm.set_recall_target_sender_id(target.sender_id);
    cm.set_recall_target_msg_type(target.msg_type);
    cm.set_recall_target_timestamp_ms(target.timestamp_ms);
    cm.set_recall_target_client_msg_id(target.client_msg_id);

    PushToCometRequest record;
    if (is_group) {
        record.set_kind(PUSH_KIND_MESSAGE);
        *record.mutable_message() = cm;
        record.set_scene(SCENE_GROUP);
        record.set_to_user_id(0);
        record.set_src_comet_id(req->comet_id());
        record.set_src_conn_id(req->conn_id());
        for (int64_t uid : group_members) {
            if (uid <= 0) continue;
            auto* t = record.add_targets();
            t->set_user_id(uid);
            if (uid == from.value()) t->set_from_self(true);
        }
    } else {
        record = BuildRecord(*req, cm, session_id, from.value(), peer.value());
    }
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        SetError(resp->mutable_error(), 500, "serialize kafka record failed");
        co_return;
    }

    // 4. 热窗口同步替换：原消息清空并置 recalled=1，追加撤回控制消息。
    // 先更新热窗口再 produce，保证对端一旦收到实时撤回帧或立刻拉历史/同步，
    // 读路径（热 ∪ MySQL）里原文已经不可见。
    Message recalled = target;
    recalled.recalled = true;
    recalled.content_json.clear();
    const std::string recalled_json = MessageToHttpJson(recalled);
    if (!co_await redis_->MarkHotMessageRecalled(series, session_id, target_seq,
                                                 recalled_json)) {
        LOG_WARN("MarkHotMessageRecalled failed session={} seq={}", session_id,
                 target_seq);
    }
    if (!co_await redis_->AddHotMessage(
            series, session_id, msg_seq, HotMessageToJson(cm), from.value(),
            is_group ? 0 : peer.value(), now_ms)) {
        LOG_WARN("AddHotMessage recall failed session={} seq={}", session_id,
                 msg_seq);
    }
    // 登记原消息序号 + 控制消息序号：它们都不计入未读（撤回后对端未读 -1）。
    // 群聊需要为当前全体成员标记该会话有撤回，sync 才会做未读扣减。
    std::vector<int64_t> recall_users;
    if (is_group) {
        recall_users = group_members;
    } else {
        recall_users = {from.value(), peer.value()};
    }
    co_await redis_->RecordRecallSeqs(series, session_id,
                                      std::move(recall_users), target_seq,
                                      msg_seq);

    // 5. 走正常 Kafka 发号链路（Push 组推实时帧，Persist 组落盘并更新原消息）。
    const bool sent = co_await co::Await<bool>([&](auto done) {
        producer_->Produce(series, session_id, payload, std::move(done));
    });
    if (!sent) {
        LOG_ERROR("Kafka produce recall failed session={} seq={}", session_id,
                  msg_seq);
        SetError(resp->mutable_error(), 500, "send recall to kafka failed");
        co_return;
    }
    // 撤回目标从近期窗口移除（否则旧原文会在历史合并时覆盖 MySQL 的
    // recalled 行），再把撤回控制消息按正常链路写入近期窗口。
    if (!co_await redis_->RemoveRecentMessage(series, session_id, target_seq)) {
        LOG_WARN("RemoveRecentMessage failed session={} seq={}", session_id,
                 target_seq);
    }
    co_await recent_store_.CacheRecentMessage(series, cm);

    *resp->mutable_message() = std::move(cm);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::HandleDeleteSelf(SeriesWork* series,
                                              const UpstreamMessageRequest* req,
                                              UpstreamMessageReply* resp) {
    const UserId from{req->from_user_id()};
    const std::string session_id = req->session_id();
    const int64_t msg_seq = req->msg_seq();
    if (!from.valid() || msg_seq <= 0 || session_id.empty()) {
        SetError(resp->mutable_error(), 3001, "message not found");
        co_return;
    }
    if (const auto gid = ParseGroupSessionId(session_id)) {
        auto members = co_await LoadGroupMembers(series, *gid);
        if (!members ||
            std::find(members->begin(), members->end(), from.value()) ==
                members->end()) {
            SetError(resp->mutable_error(), 5001, "not a member of group");
            co_return;
        }
    } else {
        const auto peers = ParseSingleSessionPeers(session_id);
        if (!peers || (from != peers->low && from != peers->high)) {
            SetError(resp->mutable_error(), 3002,
                     "not allowed: not a session member");
            co_return;
        }
    }
    if (!messages_) {
        SetError(resp->mutable_error(), 500, "message store unavailable");
        co_return;
    }
    // 仅自己删除不占号、不写 Kafka，只写 user_message_hidden 与 Redis 缓存。
    auto [ok, err] = co_await co::Await<bool, std::string>([&](auto done) {
        messages_->HideForUser(series, from.value(), session_id, msg_seq,
                               std::move(done));
    });
    if (!ok) {
        SetError(resp->mutable_error(), 500,
                 fmt::format("delete message failed: {}", err));
        co_return;
    }
    co_await redis_->AddHiddenCache(series, from.value(), session_id, msg_seq);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::HandleTyping(SeriesWork* series,
                                          const UpstreamMessageRequest* req,
                                          UpstreamMessageReply* resp) {
    const UserId from{req->from_user_id()};
    if (!from.valid()) {
        SetError(resp->mutable_error(), 400, "from_user_id must be positive");
        co_return;
    }
    std::string session_id = req->session_id();
    if (session_id.empty() && req->to_user_id() > 0) {
        const UserId to{req->to_user_id()};
        if (!to.valid()) {
            SetError(resp->mutable_error(), 400, "to_user_id must be positive");
            co_return;
        }
        session_id = MakeSingleSessionId(from, to);
    }
    const auto peers = ParseSingleSessionPeers(session_id);
    if (!peers || (from != peers->low && from != peers->high)) {
        SetError(resp->mutable_error(), 3002,
                 "not allowed: not a session member");
        co_return;
    }
    const UserId peer{from == peers->low ? peers->high.value()
                                         : peers->low.value()};
    // 服务端节流：同一会话每用户 3 秒最多转发一次（SET NX EX 原子）。
    const std::string throttle_key =
        fmt::format("typing:{{{}}}:{}", session_id, from.value());
    const bool acquired =
        co_await redis_->TryAcquireThrottle(series, throttle_key, 3);
    if (!acquired) {
        SetError(resp->mutable_error(), 0, "ok");
        co_return;
    }

    // 只查 route:<peer> 做路由，不发号、不写 Kafka、不落盘、不读写 MySQL。
    auto comets = co_await redis_->GetUserRoutes(series, peer.value());
    if (!comets || comets->empty()) {
        SetError(resp->mutable_error(), 0, "ok");
        co_return;
    }
    PushToCometRequest out;
    out.set_kind(PUSH_KIND_TYPING);
    out.set_scene(SCENE_SINGLE);
    out.set_to_user_id(peer.value());
    out.add_targets()->set_user_id(peer.value());
    auto* tp = out.mutable_typing();
    tp->set_from_user_id(from.value());
    tp->set_to_user_id(peer.value());
    tp->set_session_id(session_id);
    tp->set_timestamp_ms(NowMs());
    for (const auto& comet_id : *comets) {
        const auto it = comet_addrs_.find(comet_id);
        if (it == comet_addrs_.end()) {
            LOG_WARN("typing unknown comet_id={} (not in comet_targets)",
                     comet_id);
            continue;
        }
        out.set_comet_id(comet_id);
        const bool ok = co_await co::Await<bool>([&](auto cb) {
            comet_client_.Send(series, it->second, out, std::move(cb));
        });
        if (!ok) {
            // typing 是易失事件：RPC 失败只丢这一次，不重试、不补发。
            LOG_WARN("typing push failed comet={} sid={} from={}", comet_id,
                     session_id, from.value());
        }
    }
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::UserOffline(SeriesWork* series,
                                         const UserOfflineRequest* req,
                                         SimpleReply* resp) {
    const bool removed =
        co_await redis_->RemoveRoute(series, req->user_id(), req->conn_id());
    if (!removed) {
        LOG_WARN("RemoveRoute failed uid={} conn={}", req->user_id(),
                 req->conn_id());
    }
    SetError(resp->mutable_error(), 0, "ok");
}

}  // namespace zvcast
