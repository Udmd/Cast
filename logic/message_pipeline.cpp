#include "message_pipeline.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config.h"
#include "conversation_store.h"
#include "hot_message.h"
#include "json_util.h"
#include "kafka_producer.h"
#include "logging.h"
#include "msg_idemp.h"
#include "redis_store.h"
#include "seq_allocator.h"
#include "session_dao.h"

namespace zvcast {
namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// 序列化一条 PushToCometRequest，以 session_key 为 Kafka key 追加到记录表。
bool SerializeRecord(PushToCometRequest rec, const std::string& session_key,
                     std::vector<KafkaRecord>* out) {
    if (!out) return false;
    std::string payload;
    if (!rec.SerializeToString(&payload)) return false;
    out->emplace_back(session_key, std::move(payload));
    return true;
}

}  // namespace

// ==================== 记录拆分辅助（强类型边界） ====================

bool AppendPersistOnlyRecord(std::vector<KafkaRecord>* out,
                             const PushToCometRequest& base,
                             const std::string& session_key) {
    if (!out) return false;
    PushToCometRequest rec = base;
    rec.clear_targets();
    rec.set_comet_id("");
    rec.set_persist_only(true);
    rec.set_push_only(false);
    return SerializeRecord(std::move(rec), session_key, out);
}

bool AppendCometPushRecord(std::vector<KafkaRecord>* out,
                           const PushToCometRequest& base,
                           const std::string& session_key,
                           const std::string& comet_id) {
    if (!out) return false;
    PushToCometRequest rec = base;
    rec.set_comet_id(comet_id);
    rec.set_persist_only(false);
    rec.set_push_only(true);
    return SerializeRecord(std::move(rec), session_key, out);
}

bool AppendRoomFanoutRecord(std::vector<KafkaRecord>* out,
                            const PushToCometRequest& base, RoomId room) {
    return AppendCometPushRecord(out, base, MakeRoomSessionId(room), "");
}

// ==================== 入口边界解析 ====================

Result<UpstreamTarget> ParseUpstreamTarget(const UpstreamMessageRequest& req) {
    const UserId from{req.from_user_id()};
    if (!from.valid()) return Error{400, "from_user_id must be positive"};

    UpstreamTarget t;
    t.from = from;
    t.scene = req.scene();
    t.client_msg_id = req.client_msg_id();
    t.content_json = req.content_json();
    t.comet_id = req.comet_id();
    t.conn_id = req.conn_id();

    // 聊天室：scene=CHATROOM / room_id>0 / session_id 形如 room:*。
    if (req.scene() == SCENE_CHATROOM || req.room_id() > 0 ||
        req.session_id().starts_with(kRoomSessionPrefix)) {
        int64_t rid = req.room_id();
        if (rid <= 0) {
            if (auto parsed = ParseRoomSessionId(req.session_id())) {
                rid = parsed->value();
            }
        }
        if (rid <= 0) return Error{400, "room_id must be positive"};
        const RoomId room{rid};
        t.scene = SCENE_CHATROOM;
        t.room = room;
        t.session_id = MakeRoomSessionId(room);
        return t;
    }

    // 与 SendUpstream 的原路由口径一致：scene=GROUP / group_id>0 /
    // session_id 形如 group:* 都按群聊处理。
    const bool is_group =
        req.scene() == SCENE_GROUP || req.group_id() > 0 ||
        ParseGroupSessionId(req.session_id()).has_value();
    if (is_group) {
        int64_t gid = req.group_id();
        if (gid <= 0) gid = ParseGroupSessionId(req.session_id()).value_or(0);
        if (gid <= 0) return Error{5001, "group not found or invalid"};
        t.scene = SCENE_GROUP;
        t.group_id = gid;
        t.session_id = MakeGroupSessionId(gid);
        return t;
    }

    const UserId to{req.to_user_id()};
    if (!to.valid()) return Error{400, "to_user_id must be positive"};
    t.scene = SCENE_SINGLE;
    t.to = to;
    t.session_id = MakeSingleSessionId(from, to);
    return t;
}

// ==================== SendRateGate ====================

SendRateGate::SendRateGate(const Config& cfg) {
    if (cfg.rate_limit_enabled) {
        user_spec_ = ParseRateSpec(cfg.send_rate_per_user);
        room_spec_ = ParseRateSpec(cfg.send_rate_per_room);
    }
}

bool SendRateGate::Allow(int64_t uid, const std::string& session_id) {
    if (!user_spec_.enabled && !room_spec_.enabled) return true;
    const int64_t now_ms = SteadyNowMs();
    if (user_spec_.enabled) {
        std::string key = "u:";
        key += std::to_string(uid);
        const RateDecision d = limiter_.Allow(key, user_spec_, now_ms);
        if (!d.allowed) return false;
    }
    if (room_spec_.enabled) {
        std::string key = "r:";
        key += session_id;
        const RateDecision d = limiter_.Allow(key, room_spec_, now_ms);
        if (!d.allowed) return false;
    }
    return true;
}

// ==================== UpstreamSendFlow ====================

UpstreamSendFlow::UpstreamSendFlow(Deps deps, SeriesWork* request_series,
                                   Request request)
    : deps_(deps),
      request_series_(request_series),
      seq_series_(request_series),
      req_(std::move(request)),
      session_id_(req_.session_id) {}

UpstreamSendFlow::Self UpstreamSendFlow::Create(Deps deps,
                                                SeriesWork* request_series,
                                                Request request) {
    return Self(new UpstreamSendFlow(deps, request_series, std::move(request)));
}

bool UpstreamSendFlow::Start() {
    // 空 series 上 push 的任务会被 dismiss，co::Await 的回调永远不来，
    // 协程会永久挂起并泄漏 shared_from_this 引用；入口先判空。
    if (!request_series_) {
        LOG_ERROR("UpstreamSendFlow Start without request series session={}",
                  req_.session_id);
        SetResultError(500, "request series unavailable");
        FinishWithState();
        return false;
    }
    seq_series_ = request_series_;
    const bool routes_ready =
        diffusion_mode_ || routes_preloaded_ || req_.scene == SCENE_CHATROOM;
    if (routes_preloaded_) {
        routes_ok_.store(true, std::memory_order_release);
    }
    // shared_from_this() 按值进入根协程帧：帧活着 flow 就活着，
    // 帧在协程结束时销毁，flow 随之自然析构；回调里不再逐个捕获 self。
    co::Spawn(Run(shared_from_this(), std::move(route_fetch_), routes_ready));
    return true;
}

void UpstreamSendFlow::SetResultError(int code, std::string message) {
    result_code_ = code;
    result_message_ = std::move(message);
}

void UpstreamSendFlow::FinishWithState() {
    if (finished_) return;
    finished_ = true;
    auto cb = std::move(on_done_);
    on_done_ = nullptr;
    if (cb) cb(result_code_, result_message_, message_);
}

co::Task<void> UpstreamSendFlow::Run(Self self, RouteFetch fetch_routes,
                                     bool routes_ready) {
    route_fetch_ = std::move(fetch_routes);
    if (!deps_.redis || !deps_.producer || req_.session_id.empty() ||
        !req_.from.valid()) {
        SetResultError(500, "invalid send flow state");
        FinishWithState();
        co_return;
    }

    if (routes_ready) {
        // 路由缓存命中或房间扩散模式：不需要查路由，直接串行准备消息。
        co_await PrepareMessage(self);
        if (next_ == Next::kProduce) {
            co_await ProduceAndAck(self);
        }
    } else {
        // 分支 0 拉 Redis 路由；分支 1 并行 Claim → INCR → Prepare。
        std::atomic<Next> next{Next::kStop};
        const bool fanout_ok = co_await co::Await<bool>([&](auto done) {
            const bool ok = series_fanout(
                request_series_, 2,
                [done]() mutable { done(true); },
                [this, &next, self](SeriesWork* branch, size_t i) {
                    if (i == 0) {
                        co::Spawn(FetchRoutesOnBranch(branch));
                    } else {
                        // 发号分支的任务都挂在 branch series 上。
                        seq_series_ = branch;
                        co::Spawn(PrepareOnBranch(self, &next));
                    }
                });
            if (!ok) done(false);
        });
        // Kafka produce / 收尾 / 回包都回到父请求 series。
        seq_series_ = request_series_;
        if (!fanout_ok) {
            SetResultError(500, "prepare message failed");
        } else {
            next_ = next.load(std::memory_order_acquire);
            if (next_ == Next::kProduce) {
                co_await ProduceAndAck(self);
            }
        }
    }
    FinishWithState();
}

co::Task<void> UpstreamSendFlow::PrepareOnBranch(Self self,
                                                 std::atomic<Next>* next) {
    co_await PrepareMessage(self);
    if (next) next->store(this->next_, std::memory_order_release);
}

co::Task<void> UpstreamSendFlow::PrepareMessage(Self self) {
    // 1. 幂等 Claim（含 DONE 回放 / PREPARED 重投判定）。
    if (!co_await ClaimClientMessage(self)) {
        next_ = Next::kStop;
        co_return;
    }
    if (claim_outcome_ == ClaimOutcome::kDone) {
        // DONE 回放：已经填好 message_ / result，不再发号也不发 Kafka。
        next_ = Next::kStop;
        co_return;
    }
    if (claim_outcome_ == ClaimOutcome::kPrepared) {
        // PREPARED：复用原 ChatMessage，直接进入 Kafka 重投。
        next_ = Next::kProduce;
        co_return;
    }

    // 2. 限流必须在发号之前：超限不占用会话序号。
    if (deps_.rate_gate &&
        !deps_.rate_gate->Allow(req_.from.value(), session_id_)) {
        co_await AbortClaim(self);
        SetResultError(1007, "rate limit exceeded: send too fast");
        next_ = Next::kStop;
        co_return;
    }

    // 3. 发号：失败只清理自己的 CLAIMED，绝不 DECR 序号。
    const int64_t seq = co_await AllocateSessionSeq(
        seq_series_, deps_.redis, deps_.sessions, session_id_,
        deps_.seq_lease_batch);
    if (seq <= 0) {
        co_await AbortClaim(self);
        SetResultError(500, "allocate msg_seq failed");
        next_ = Next::kStop;
        co_return;
    }
    msg_seq_ = seq;

    // 4. 组好完整 ChatMessage，再封存幂等状态（PREPARED）后才允许发 Kafka。
    message_ = FillNewMessage(req_, session_id_, msg_seq_);
    if (!co_await PrepareClientMessage(self)) {
        next_ = Next::kStop;
        co_return;
    }
    next_ = Next::kProduce;
}

co::Task<bool> UpstreamSendFlow::ClaimClientMessage(Self self) {
    claim_outcome_ = ClaimOutcome::kNew;
    idemp_on_ = !req_.client_msg_id.empty();
    if (!idemp_on_) co_return true;

    idemp_owner_ = MakeIdempOwner();
    const int64_t from_uid = req_.from.value();
    // 单聊指纹含对端 uid；群聊现有口径 to/room 为 0。
    const int64_t fingerprint_to =
        (req_.scene == SCENE_SINGLE) ? req_.to.value() : 0;
    const std::string fingerprint = ComputeMsgFingerprint(
        from_uid, static_cast<int>(req_.scene), fingerprint_to,
        req_.room.value(), req_.content_json);
    const RedisStore::IdempClaimResult claim =
        co_await deps_.redis->ClaimClientMessage(
            seq_series_, req_.from, req_.client_msg_id, fingerprint,
            idemp_owner_, deps_.idemp_pending_ttl_sec);

    // 纯分类阶段：std::visit 穷尽 6 态，漏写任一备选直接编译失败。
    // 需要 co_await 的收尾（DONE 补写热窗口）放到 visit 之后。
    std::visit(
        Overloaded{
            [&](const RedisStore::IdempError&) {
                SetResultError(500, "idempotency claim failed");
                claim_outcome_ = ClaimOutcome::kError;
            },
            [&](const RedisStore::IdempAcquired&) {
                claim_active_ = true;
                claim_outcome_ = ClaimOutcome::kNew;
            },
            [&](const RedisStore::IdempConflict&) {
                SetResultError(409, "client_msg_id payload conflict");
                claim_outcome_ = ClaimOutcome::kError;
            },
            [&](const RedisStore::IdempInFlight&) {
                SetResultError(409, "message is in flight");
                claim_outcome_ = ClaimOutcome::kError;
            },
            [&](const RedisStore::IdempPrepared& prepared) {
                if (!UnpackFullIdempotency(prepared.packed, &message_)) {
                    LOG_ERROR("corrupt idempotency packed uid={} cid={}",
                              from_uid, req_.client_msg_id);
                    SetResultError(500, "corrupt idempotency state");
                    claim_outcome_ = ClaimOutcome::kError;
                    return;
                }
                // PREPARED：禁止再次 INCR，复用原 ChatMessage 重投 Kafka。
                idemp_owner_ =
                    prepared.owner.empty() ? idemp_owner_ : prepared.owner;
                idemp_packed_ = prepared.packed;
                if (!message_.session_id().empty()) {
                    session_id_ = message_.session_id();
                }
                claim_outcome_ = ClaimOutcome::kPrepared;
            },
            [&](const RedisStore::IdempDone& done) {
                if (!UnpackFullIdempotency(done.packed, &message_)) {
                    LOG_ERROR("corrupt idempotency packed uid={} cid={}",
                              from_uid, req_.client_msg_id);
                    SetResultError(500, "corrupt idempotency state");
                    claim_outcome_ = ClaimOutcome::kError;
                    return;
                }
                claim_outcome_ = ClaimOutcome::kDone;
            },
        },
        claim);

    if (claim_outcome_ == ClaimOutcome::kDone) {
        // DONE 回放：补写一次热窗口（可能已被裁剪或丢失）。
        const bool hot_ok = co_await deps_.redis->AddHotMessage(
            seq_series_, message_.session_id(), message_.msg_seq(),
            HotMessageToJson(message_), from_uid, req_.peer.value(),
            message_.timestamp_ms());
        if (!hot_ok) {
            LOG_WARN("AddHotMessage replay failed session={} seq={}",
                     message_.session_id(), message_.msg_seq());
        }
        result_code_ = 0;
        result_message_ = "ok";
        co_return true;
    }

    co_return claim_outcome_ == ClaimOutcome::kNew ||
             claim_outcome_ == ClaimOutcome::kPrepared;
}

co::Task<void> UpstreamSendFlow::AbortClaim(Self self) {
    if (!claim_active_ || !idemp_on_) co_return;
    claim_active_ = false;
    const bool ok = co_await deps_.redis->AbortClientMessage(
        seq_series_, req_.from, req_.client_msg_id, idemp_owner_);
    if (!ok) {
        LOG_WARN("AbortIdempotency failed uid={} cid={}",
                 req_.from.value(), req_.client_msg_id);
    }
}

co::Task<bool> UpstreamSendFlow::PrepareClientMessage(Self self) {
    if (!idemp_on_ || claim_outcome_ != ClaimOutcome::kNew) co_return true;
    idemp_packed_ = PackFullIdempotency(message_);
    if (idemp_packed_.empty()) {
        SetResultError(500, "pack idempotency state failed");
        co_return false;
    }
    const bool prepared = co_await deps_.redis->PrepareClientMessage(
        seq_series_, req_.from, req_.client_msg_id, idemp_owner_,
        idemp_packed_, deps_.idemp_pending_ttl_sec);
    if (!prepared) {
        LOG_ERROR("idempotency prepare failed uid={} cid={} session={} seq={}",
                  req_.from.value(), req_.client_msg_id, session_id_,
                  msg_seq_);
        SetResultError(500, "idempotency prepare failed");
        co_return false;
    }
    claim_active_ = false;
    co_return true;
}

co::Task<void> UpstreamSendFlow::FetchRoutesOnBranch(SeriesWork* branch) {
    if (route_fetch_) {
        RouteResult result = co_await co::Await<RouteResult>(
            [this, branch](auto done) {
                route_fetch_(branch, [done](RouteResult r) mutable {
                    done(std::move(r));
                });
            });
        routes_ = std::move(result.routes);
        route_failed_ = !result.ok;
        routes_ok_.store(result.ok, std::memory_order_release);
        co_return;
    }

    std::vector<int64_t> uids;
    uids.reserve(req_.targets.size());
    for (const auto& t : req_.targets) {
        if (t.user.valid()) uids.push_back(t.user.value());
    }
    auto loaded =
        co_await deps_.redis->GetUserRoutesBatch(branch, std::move(uids));
    if (!loaded) {
        LOG_WARN("send route fetch failed session={}", req_.session_id);
        route_failed_ = true;
        routes_.clear();
        routes_ok_.store(false, std::memory_order_release);
        co_return;
    }
    routes_ = std::move(*loaded);
    route_failed_ = false;
    routes_ok_.store(true, std::memory_order_release);
}

ChatMessage UpstreamSendFlow::FillNewMessage(const Request& req,
                                             const std::string& session_id,
                                             int64_t msg_seq) {
    const int64_t now_ms = NowMs();
    const int64_t from_uid = req.from.value();
    const std::string msg_id = fmt::format("{}-{}", session_id, msg_seq);
    ChatMessage cm;
    cm.set_msg_id(msg_id);
    cm.set_session_id(session_id);
    cm.set_msg_seq(msg_seq);
    cm.set_sender_id(from_uid);
    cm.set_timestamp_ms(now_ms);
    cm.set_msg_type(MSG_TYPE_TEXT);
    cm.set_content_json(EnrichPushJson(req.content_json, msg_id, msg_seq,
                                       now_ms, from_uid, req.client_msg_id));
    cm.set_client_msg_id(req.client_msg_id);
    return cm;
}

PushToCometRequest UpstreamSendFlow::BuildMessageRecord() const {
    PushToCometRequest record;
    record.set_kind(PUSH_KIND_MESSAGE);
    *record.mutable_message() = message_;
    record.set_scene(req_.scene);
    record.set_to_user_id(req_.scene == SCENE_SINGLE ? req_.to.value() : 0);
    record.set_room_id(req_.room.value());
    record.set_src_comet_id(req_.comet_id);
    record.set_src_conn_id(req_.conn_id);
    for (const auto& t : req_.targets) {
        if (!t.user.valid()) continue;
        auto* target = record.add_targets();
        target->set_user_id(t.user.value());
        if (t.from_self) target->set_from_self(true);
    }
    return record;
}

bool UpstreamSendFlow::BuildKafkaRecords(std::vector<KafkaRecord>* out,
                                         std::string* err) const {
    if (!out) return false;
    out->clear();
    const PushToCometRequest base = BuildMessageRecord();
    auto fail = [&](const char* msg) {
        if (err) *err = msg;
        return false;
    };

    // 1 条 persist_only：只让 Persist 组落盘，Push 组跳过。
    if (!AppendPersistOnlyRecord(out, base, session_id_)) {
        return fail("serialize kafka record failed");
    }

    // 聊天室发送：
    //   扩散模式（默认）：1 条扩散记录 comet_id=""、key=room:{id} 全局保序；
    //   定向兼容模式：按缓存的 room:{id}:nodes 排除 origin_comet 后逐台产记录，
    //                 key=room:{id}|<comet_id>。
    if (req_.scene == SCENE_CHATROOM) {
        if (diffusion_mode_) {
            return AppendCometPushRecord(out, base, session_id_, "");
        }
        for (const auto& comet : req_.room_nodes) {
            if (comet.empty() || comet == req_.comet_id) continue;
            if (!AppendCometPushRecord(out, base, session_id_ + "|" + comet,
                                       comet)) {
                return fail("serialize kafka record failed");
            }
        }
        return true;
    }

    // 房间扩散：无需路由，Job Push 自行打到全部 Comet。
    if (diffusion_mode_) {
        return AppendCometPushRecord(out, base, session_id_, "");
    }

    // 路由已就绪：按 Comet 聚合 targets，每台目标 Comet 一条定向记录。
    if (routes_preloaded_ || routes_ok_.load(std::memory_order_acquire)) {
        std::unordered_map<std::string, std::vector<Target>> by_comet;
        auto add_target = [&](const std::string& comet, const Target& t) {
            if (comet.empty() || !t.user.valid()) return;
            auto& list = by_comet[comet];
            const bool exists = std::any_of(
                list.begin(), list.end(), [&](const Target& existing) {
                    return existing.user == t.user &&
                           existing.from_self == t.from_self;
                });
            if (!exists) list.push_back(t);
        };
        for (const auto& t : req_.targets) {
            if (!t.user.valid()) continue;
            const auto it = routes_.find(t.user.value());
            if (it == routes_.end()) continue;
            for (const auto& comet : it->second) add_target(comet, t);
        }
        for (const auto& [comet, targets] : by_comet) {
            PushToCometRequest push = base;
            push.clear_targets();
            for (const auto& t : targets) {
                auto* target = push.add_targets();
                target->set_user_id(t.user.value());
                if (t.from_self) target->set_from_self(true);
            }
            if (!AppendCometPushRecord(out, push, session_id_, comet)) {
                return fail("serialize kafka record failed");
            }
        }
        // 路由查询成功但没有任何在线目标：只有 persist_only，不产推送记录。
        return true;
    }

    // 路由预取失败：降级产 1 条扩散记录（comet_id 为空），由 Job Push 再按
    // targets 查路由；不因路由预取失败丢失落盘与 ACK。
    return AppendCometPushRecord(out, base, session_id_, "");
}

co::Task<void> UpstreamSendFlow::ProduceAndAck(Self self) {
    std::vector<KafkaRecord> records;
    std::string err;
    if (!BuildKafkaRecords(&records, &err)) {
        SetResultError(500, err.empty() ? "serialize kafka record failed" : err);
        next_ = Next::kStop;
        co_return;
    }

    // Kafka produce 挂在父请求 series 上，等 acks=all。
    const bool sent = co_await co::Await<bool>([&](auto done) {
        deps_.producer->ProduceBatch(request_series_, records,
                                     std::move(done));
    });
    if (!sent) {
        LOG_ERROR("Kafka produce failed session={} seq={}", session_id_,
                  message_.msg_seq());
        SetResultError(500, "send message to kafka failed");
        next_ = Next::kStop;
        co_return;
    }

    // Kafka 确认后并行分叉：热窗口 + recent 缓存 与 幂等状态推进 DONE。
    // 分支 lambda 只捕获 this（flow 由 Run 帧保活），按值参数在
    // CompleteIdempRetry 协程帧里各自拷贝一份。
    co_await ParallelThen(
        request_series_,
        [this](SeriesWork* branch) { return CacheRecentOn(branch); },
        [this](SeriesWork* branch) -> co::Task<void> {
            if (!idemp_on_ || idemp_owner_.empty() || idemp_packed_.empty()) {
                return co::Task<void>{};
            }
            return CompleteIdempRetry(branch, req_.from,
                                      req_.client_msg_id, idemp_owner_,
                                      idemp_packed_);
        });

    if (on_kafka_ok_) {
        auto cb = std::move(on_kafka_ok_);
        on_kafka_ok_ = nullptr;
        cb(message_);
    }
    result_code_ = 0;
    result_message_ = "ok";
    next_ = Next::kStop;
}

co::Task<void> UpstreamSendFlow::CacheRecentOn(SeriesWork* branch) {
    // 热窗口：ACK 后立刻 /api/sync 或 history 就能读到，不等 Job 落盘。
    if (deps_.redis) {
        const bool hot_ok = co_await deps_.redis->AddHotMessage(
            branch, session_id_, message_.msg_seq(), HotMessageToJson(message_),
            req_.from.value(), req_.peer.value(), message_.timestamp_ms());
        if (!hot_ok) {
            LOG_WARN("AddHotMessage failed session={} seq={}", session_id_,
                     message_.msg_seq());
        }
    }
    // 近期消息窗口：Kafka acks=all 成功后、回 ACK 前写入。
    if (deps_.recent) {
        co_await deps_.recent->CacheRecentMessage(branch, message_);
    }
}

co::Task<void> UpstreamSendFlow::CompleteIdempRetry(SeriesWork* series,
                                                    UserId uid,
                                                    std::string client_msg_id,
                                                    std::string owner,
                                                    std::string packed) {
    // 参数按值拷贝进协程帧；最多重试 3 次，仍失败只记 ERROR 日志。
    for (int attempt = 0; attempt < 3; ++attempt) {
        const bool ok = co_await deps_.redis->CompleteClientMessage(
            series, uid, client_msg_id, owner, packed,
            deps_.idemp_done_ttl_sec);
        if (ok) co_return;
    }
    LOG_ERROR("idempotency complete failed after retries uid={} cid={}", uid,
              client_msg_id);
}

// ==================== 房间定向广播 ====================

co::Task<void> ProduceRoomBroadcast(SeriesWork* request_series,
                                    KafkaProducer* producer,
                                    const PushToCometRequest& base_record,
                                    RoomId room,
                                    std::vector<std::string> target_comets) {
    if (!request_series || !producer || !room.valid() ||
        base_record.message().session_id().empty()) {
        co_return;
    }
    const std::string session_key = MakeRoomSessionId(room);
    std::vector<KafkaRecord> records;

    if (!AppendPersistOnlyRecord(&records, base_record, session_key)) {
        LOG_ERROR("RoomBroadcast serialize persist failed session={}",
                  session_key);
        co_return;
    }

    std::sort(target_comets.begin(), target_comets.end());
    target_comets.erase(
        std::unique(target_comets.begin(), target_comets.end()),
        target_comets.end());
    if (target_comets.empty()) {
        if (!AppendRoomFanoutRecord(&records, base_record, room)) {
            LOG_ERROR("RoomBroadcast serialize fanout failed session={}",
                      session_key);
            co_return;
        }
    } else {
        for (const auto& comet : target_comets) {
            if (comet.empty()) continue;
            if (!AppendCometPushRecord(&records, base_record, session_key,
                                       comet)) {
                LOG_ERROR("RoomBroadcast serialize push failed session={}",
                          session_key);
                co_return;
            }
        }
    }

    const bool ok = co_await co::Await<bool>([&](auto done) {
        producer->ProduceBatch(request_series, records, std::move(done));
    });
    if (!ok) {
        LOG_ERROR("RoomBroadcast Kafka produce failed session={}", session_key);
    }
}

}  // namespace zvcast
