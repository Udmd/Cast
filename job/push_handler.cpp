#include "push_handler.h"

#include <algorithm>
#include <chrono>
#include <utility>

#include "json_util.h"
#include "logging.h"
#include "zvcast.pb.h"

namespace zvcast {
namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

bool PushHandler::Init() {
    if (cfg_.etcd_endpoints.empty()) {
        // 静态回退：单机无 etcd 时读 conf 的 comet_targets。
        comet_addrs_ = ParseCometTargets(cfg_.comet_targets);
        if (comet_addrs_.empty()) {
            LOG_ERROR("[Push] comet_targets is empty, nothing to push to");
            return false;
        }
    } else {
        // etcd 发现：Comet 把 Push 地址注册到 {naming_prefix}/comets/<comet_id>。
        naming_prefix_ = discovery::NormalizeNamingPrefix(cfg_.naming_prefix);
        comet_refresh_ms_ =
            cfg_.logic_refresh_ms > 0 ? cfg_.logic_refresh_ms : 5000;
        etcd_ = std::make_unique<discovery::EtcdClient>(
            cfg_.etcd_endpoints, cfg_.etcd_request_timeout_ms);
        if (!etcd_->Valid()) {
            LOG_ERROR("[Push] invalid etcd_endpoints '{}'",
                      cfg_.etcd_endpoints);
            return false;
        }
        if (!RefreshCometsFromEtcd()) {
            LOG_ERROR("[Push] initial comet discovery failed etcd={}",
                      etcd_->Endpoints());
            if (cfg_.registry_strict) return false;
        }
    }

    RedisStore::Options ro;
    ro.host = cfg_.redis_host;
    ro.port = cfg_.redis_port;
    ro.password = cfg_.redis_password;
    ro.db = cfg_.redis_db;
    ro.timeout_ms = cfg_.redis_rw_timeout_ms;
    ro.cluster_nodes = cfg_.redis_cluster_nodes;
    if (!redis_.Init(ro)) return false;

    KafkaConsumer::Options opts;
    opts.max_batch = static_cast<size_t>(std::max(1, cfg_.job_max_batch));
    const std::string group = fmt::format("{}_push", cfg_.kafka_consumer_group);
    if (!consumer_.Init(
            cfg_.kafka_brokers, group, cfg_.kafka_push_topic,
            [this](const std::string& /*key*/, const std::vector<std::string>& vs,
                   SeriesWork* cur, KafkaConsumer::Done done) {
                // values 是消费者的局部变量，按值交给协程。
                co::Spawn(HandleBatch(cur, vs, std::move(done)));
            },
            opts)) {
        LOG_ERROR("[Push] Kafka consumer init failed");
        return false;
    }
    if (cfg_.kafka_broadcast_topic.empty()) {
        LOG_ERROR("[Push] kafka_broadcast_topic is empty");
        return false;
    }
    KafkaConsumer::Options bopts;
    bopts.max_batch = static_cast<size_t>(std::max(1, cfg_.job_max_batch));
    const std::string bgroup =
        fmt::format("{}_broadcast", cfg_.kafka_consumer_group);
    if (!broadcast_consumer_.Init(
            cfg_.kafka_brokers, bgroup, cfg_.kafka_broadcast_topic,
            [this](const std::string& /*key*/,
                   const std::vector<std::string>& vs, SeriesWork* cur,
                   KafkaConsumer::Done done) {
                co::Spawn(HandleBroadcastBatch(cur, vs, std::move(done)));
            },
            bopts)) {
        LOG_ERROR("[Push] broadcast Kafka consumer init failed");
        return false;
    }
    if (etcd_) {
        {
            std::lock_guard<std::mutex> lock(refresh_stop_mu_);
            refresh_stop_ = false;
        }
        comet_refresh_thread_ = std::thread([this]() { CometRefreshLoop(); });
    }
    LOG_INFO("[Push] consumer ready group={} comets={} broadcast_topic={}",
             group, SnapshotComets().size(), cfg_.kafka_broadcast_topic);
    return true;
}

std::map<std::string, std::string> PushHandler::SnapshotComets() const {
    std::lock_guard<std::mutex> lock(comets_mu_);
    return comet_addrs_;
}

bool PushHandler::ResolveCometAddr(const std::string& comet_id,
                                   std::string* addr) const {
    if (!addr) return false;
    std::lock_guard<std::mutex> lock(comets_mu_);
    const auto it = comet_addrs_.find(comet_id);
    if (it == comet_addrs_.end()) return false;
    *addr = it->second;
    return true;
}

bool PushHandler::RefreshCometsFromEtcd() {
    if (!etcd_) return false;
    const std::string prefix =
        discovery::NamingServicePrefix(naming_prefix_, "comets");
    std::vector<discovery::EtcdKv> kvs;
    if (!etcd_->RangePrefix(prefix, &kvs)) return false;
    std::map<std::string, std::string> next;
    for (const auto& kv : kvs) {
        if (kv.key.rfind(prefix, 0) != 0) continue;
        const std::string id = kv.key.substr(prefix.size());
        if (id.empty()) continue;
        std::string owner;
        std::string addr;
        if (!discovery::DecodeInstanceValue(kv.value, &owner, &addr) ||
            addr.empty() || addr.find(':') == std::string::npos) {
            LOG_WARN("[Push] ignore invalid comet entry key={}", kv.key);
            continue;
        }
        next[id] = addr;
    }
    int added = 0;
    int removed = 0;
    {
        std::lock_guard<std::mutex> lock(comets_mu_);
        if (next == comet_addrs_) return true;  // 目标未变：noop
        for (const auto& [id, addr] : next) {
            if (!comet_addrs_.count(id)) ++added;
        }
        for (const auto& [id, addr] : comet_addrs_) {
            if (!next.count(id)) ++removed;
        }
        comet_addrs_.swap(next);
    }
    LOG_INFO("[Push] comet targets refreshed count={} added={} removed={}",
             kvs.size(), added, removed);
    return true;
}

void PushHandler::CometRefreshLoop() {
    std::unique_lock<std::mutex> lock(refresh_stop_mu_);
    while (!refresh_stop_) {
        refresh_stop_cv_.wait_for(lock,
                                  std::chrono::milliseconds(comet_refresh_ms_),
                                  [this] { return refresh_stop_; });
        if (refresh_stop_) break;
        lock.unlock();
        if (!RefreshCometsFromEtcd()) {
            LOG_WARN("[Push] comet discovery refresh failed");
        }
        lock.lock();
    }
}

void PushHandler::StopCometDiscovery() {
    {
        std::lock_guard<std::mutex> lock(refresh_stop_mu_);
        refresh_stop_ = true;
    }
    refresh_stop_cv_.notify_all();
    if (comet_refresh_thread_.joinable()) comet_refresh_thread_.join();
    etcd_.reset();
}

// 同一 Kafka key（session_id）的一批：逐条按顺序推，保证同会话不乱序。
co::Task<void> PushHandler::HandleBatch(SeriesWork* series,
                                        std::vector<std::string> values,
                                        KafkaConsumer::Done done) {
    for (const auto& value : values) {
        PushToCometRequest record;
        if (!record.ParseFromString(value)) {
            LOG_ERROR("[Push] bad PushToCometRequest, skipped");
            continue;
        }
        co_await PushOne(series, &record);
    }
    done(true);
}

co::Task<void> PushHandler::PushOne(SeriesWork* series,
                                    const PushToCometRequest* record) {
    // Logic 发送管线拆分出的 persist_only 记录只给 Persist 组落盘。
    if (record->persist_only()) co_return;

    // 聊天室消息：扩散记录或定向记录统一走 ExpandRoomFanout。
    if (record->scene() == SCENE_CHATROOM || record->room_id() > 0) {
        co_await ExpandRoomFanout(series, record);
        co_return;
    }

    // mark_read 产生的 read_sync：推给本人全部连接（每台 Comet 一条 RPC）。
    if (record->kind() == PUSH_KIND_READ_SYNC) {
        std::vector<int64_t> uids;
        if (record->read_sync().user_id() > 0) {
            uids.push_back(record->read_sync().user_id());
        }
        for (const auto& t : record->targets()) {
            if (t.user_id() > 0 &&
                std::find(uids.begin(), uids.end(), t.user_id()) == uids.end()) {
                uids.push_back(t.user_id());
            }
        }
        for (int64_t uid : uids) {
            auto comets = co_await redis_.GetUserRoutes(series, uid);
            if (!comets) {
                LOG_ERROR("[Push] read route failed uid={} read_sync sid={}", uid,
                          record->read_sync().session_id());
                continue;
            }
            for (const auto& comet_id : *comets) {
                PushToCometRequest req;
                req.set_comet_id(comet_id);
                req.set_kind(PUSH_KIND_READ_SYNC);
                *req.mutable_read_sync() = record->read_sync();
                req.add_targets()->set_user_id(uid);
                const bool ok = co_await SendWithRetry(series, comet_id, &req);
                if (!ok) {
                    LOG_ERROR("[Push] drop read_sync comet={} uid={} sid={}",
                              comet_id, uid, record->read_sync().session_id());
                }
            }
        }
        co_return;
    }

    // read_receipt：只推给对端用户全部连接（不影响 seq / 未读）。
    if (record->kind() == PUSH_KIND_READ_RECEIPT) {
        std::vector<int64_t> uids;
        for (const auto& t : record->targets()) {
            if (t.user_id() > 0 &&
                std::find(uids.begin(), uids.end(), t.user_id()) == uids.end()) {
                uids.push_back(t.user_id());
            }
        }
        for (int64_t uid : uids) {
            auto comets = co_await redis_.GetUserRoutes(series, uid);
            if (!comets) {
                LOG_ERROR("[Push] read route failed uid={} read_receipt sid={}",
                          uid, record->read_receipt().session_id());
                continue;
            }
            for (const auto& comet_id : *comets) {
                PushToCometRequest req;
                req.set_comet_id(comet_id);
                req.set_kind(PUSH_KIND_READ_RECEIPT);
                *req.mutable_read_receipt() = record->read_receipt();
                req.add_targets()->set_user_id(uid);
                const bool ok = co_await SendWithRetry(series, comet_id, &req);
                if (!ok) {
                    LOG_ERROR(
                        "[Push] drop read_receipt comet={} uid={} sid={}",
                        comet_id, uid, record->read_receipt().session_id());
                }
            }
        }
        co_return;
    }

    // Logic 发送管线已按 Comet 预先路由好的 push_only 记录：comet_id 直接给出
    // 目标 Comet，targets 也已按该 Comet 过滤，无需再次查 route。
    if (record->push_only() && !record->comet_id().empty()) {
        const bool ok =
            co_await SendWithRetry(series, record->comet_id(), record);
        if (!ok) {
            LOG_ERROR("[Push] drop push comet={} msg={} targets={}",
                      record->comet_id(), record->message().msg_id(),
                      record->targets_size());
        }
        co_return;
    }

    // 普通消息：先一次批量取所有 target 的路由（MGET routecomet:<uid>），
    // 再按 Comet 聚合 targets。500 人群只花 1 次 Redis 往返 + 1 条 RPC/Comet。
    struct TargetSpec {
        int64_t uid;
        bool from_self;
    };
    std::vector<int64_t> target_uids;
    target_uids.reserve(record->targets_size());
    for (const auto& target : record->targets()) {
        const int64_t uid = target.user_id();
        if (uid > 0 &&
            std::find(target_uids.begin(), target_uids.end(), uid) ==
                target_uids.end()) {
            target_uids.push_back(uid);
        }
    }
    auto routes_opt = co_await redis_.GetUserRoutesBatch(series, target_uids);
    if (!routes_opt) {
        LOG_ERROR("[Push] batch read route failed msg={} targets={}",
                  record->message().msg_id(), target_uids.size());
        co_return;
    }
    std::map<std::string, std::vector<TargetSpec>> by_comet;
    for (const auto& target : record->targets()) {
        const int64_t uid = target.user_id();
        if (uid <= 0) continue;
        const auto rit = routes_opt->find(uid);
        if (rit == routes_opt->end()) continue;
        for (const auto& comet_id : rit->second) {
            auto& specs = by_comet[comet_id];
            const bool exists = std::any_of(
                specs.begin(), specs.end(), [&](const TargetSpec& s) {
                    return s.uid == uid && s.from_self == target.from_self();
                });
            if (!exists) specs.push_back({uid, target.from_self()});
        }
    }

    for (const auto& [comet_id, specs] : by_comet) {
        PushToCometRequest req;
        *req.mutable_message() = record->message();
        req.set_scene(record->scene());
        req.set_to_user_id(record->to_user_id());
        req.set_kind(record->kind());
        req.set_src_comet_id(record->src_comet_id());
        req.set_src_conn_id(record->src_conn_id());
        req.set_comet_id(comet_id);
        for (const auto& spec : specs) {
            auto* t = req.add_targets();
            t->set_user_id(spec.uid);
            t->set_from_self(spec.from_self);
        }
        const bool ok = co_await SendWithRetry(series, comet_id, &req);
        if (!ok) {
            // 典型场景：Comet 被 kill -9，route 残留指向它（缺口 G5）。
            LOG_ERROR("[Push] drop push comet={} msg={} targets={}", comet_id,
                      record->message().msg_id(), specs.size());
        }
    }
}

co::Task<void> PushHandler::SendRoomRecordToComet(
    SeriesWork* series, std::string comet_id,
    const PushToCometRequest* record) {
    if (!record || comet_id.empty()) co_return;
    const bool ok = co_await SendWithRetry(series, comet_id, record);
    if (!ok) {
        LOG_ERROR("[Push] drop room push comet={} msg={} room={}", comet_id,
                  record->message().msg_id(), record->room_id());
    }
}

co::Task<void> PushHandler::ExpandRoomFanout(
    SeriesWork* series, const PushToCometRequest* record) {
    if (!record || !series) co_return;
    std::vector<std::string> targets;
    if (!record->comet_id().empty()) {
        // 定向兼容模式：record 已指定目标 Comet（Logic 已排除 origin_comet）。
        targets.push_back(record->comet_id());
    } else {
        // 扩散模式：Registry::List 列出全部 Comet（当前为静态 comet_targets），
        // 跳过来源 Comet —— 源 Comet 已在 Logic ACK 后本机 PushToRoom。
        const std::string& src = record->src_comet_id();
        const auto comets = SnapshotComets();
        for (const auto& [comet_id, addr] : comets) {
            (void)addr;
            if (!src.empty() && comet_id == src) continue;
            targets.push_back(comet_id);
        }
    }
    if (targets.empty()) co_return;
    const bool fanout_ok = co_await co::Await<bool>([&](auto done) {
        const bool started = series_fanout(
            series, targets.size(),
            [done]() mutable { done(true); },
            [&](SeriesWork* branch, size_t i) {
                co::Spawn(SendRoomRecordToComet(branch, targets[i], record));
            });
        if (!started) done(false);
    });
    if (!fanout_ok) {
        LOG_ERROR("[Push] ExpandRoomFanout failed room={} msg={}",
                  record->room_id(), record->message().msg_id());
    }
}

co::Task<void> PushHandler::HandleBroadcastBatch(
    SeriesWork* series, std::vector<std::string> values,
    KafkaConsumer::Done done) {
    for (const auto& value : values) {
        BroadcastTaskRequest task;
        if (!task.ParseFromString(value)) {
            LOG_ERROR("[Push] bad BroadcastTaskRequest, skipped");
            continue;
        }
        const bool is_room = task.room_id() > 0 || task.scope() == "room" ||
                             task.scope() == "chatroom";
        ChatMessage msg;
        msg.set_msg_id(task.task_id().empty()
                           ? fmt::format("bcast-{}", NowMs())
                           : task.task_id());
        msg.set_session_id("broadcast");
        msg.set_msg_seq(0);
        msg.set_sender_id(0);
        msg.set_timestamp_ms(NowMs());
        msg.set_msg_type(MSG_TYPE_BROADCAST);
        std::string content = task.content_json();
        if (content.empty()) {
            JsonObj frame;
            frame.Str("type", "system_broadcast")
                .Str("scope", is_room ? "room" : "all");
            if (is_room) frame.I64("room_id", task.room_id());
            JsonPutTextObj(&frame.Raw(), task.text());
            content = frame.Dump();
        }
        msg.set_content_json(content);
        const auto comets = SnapshotComets();
        for (const auto& [comet_id, addr] : comets) {
            (void)addr;
            co_await PushBroadcastToComet(series, comet_id, &task, &msg);
        }
    }
    done(true);
}

co::Task<void> PushHandler::PushBroadcastToComet(
    SeriesWork* series, std::string comet_id, const BroadcastTaskRequest* task,
    const ChatMessage* msg) {
    if (!task || !msg) co_return;
    const bool is_room = task->room_id() > 0 || task->scope() == "room" ||
                         task->scope() == "chatroom";
    PushToCometRequest req;
    req.set_comet_id(comet_id);
    *req.mutable_message() = *msg;
    if (is_room) {
        req.set_scene(SCENE_CHATROOM);
        req.set_room_id(task->room_id());
    }
    const bool ok = co_await SendWithRetry(series, comet_id, &req);
    if (!ok) {
        LOG_ERROR("[Push] drop broadcast comet={} task={} room={}", comet_id,
                  task->task_id(), is_room ? task->room_id() : 0);
    }
}

co::Task<bool> PushHandler::SendWithRetry(SeriesWork* series, std::string comet_id,
                                          const PushToCometRequest* req) {
    std::string addr;
    if (!ResolveCometAddr(comet_id, &addr)) {
        LOG_ERROR("[Push] unknown comet_id={} (not in comet targets)", comet_id);
        co_return false;
    }
    for (int attempt = 1; attempt <= kSendAttempts; ++attempt) {
        const bool ok = co_await co::Await<bool>([&](auto cb) {
            client_.Send(series, addr, *req, std::move(cb));
        });
        if (ok) co_return true;
        LOG_WARN("[Push] PushToComet failed comet={} attempt={}/{}", comet_id,
                 attempt, kSendAttempts);
    }
    co_return false;
}

}  // namespace zvcast
