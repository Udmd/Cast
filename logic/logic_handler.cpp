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
                           RoomDao* rooms, const Config& cfg)
    : redis_(redis),
      producer_(producer),
      messages_(messages),
      groups_(groups),
      group_cache_(group_cache),
      sessions_(sessions),
      rooms_(rooms),
      recent_store_(redis, messages, cfg.session_recent_keep),
      send_rate_(cfg),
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
      room_fanout_broadcast_(cfg.room_fanout_broadcast),
      room_cache_ttl_ms_(cfg.room_cache_ttl_ms > 0 ? cfg.room_cache_ttl_ms : 0),
      presence_lease_ms_(static_cast<int64_t>(
                             cfg.presence_lease_sec > 0
                                 ? cfg.presence_lease_sec
                                 : 30) *
                         1000),
      admin_user_ids_(ParseAdminIds(cfg.admin_user_ids)),
      comet_addrs_(ParseCometTargets(cfg.comet_targets)) {
    // 单机默认部署兼容：logic.conf 没写 comet_targets 时也能把 typing 推到本机 comet-1。
    if (comet_addrs_.empty()) {
        comet_addrs_.emplace("comet-1", "127.0.0.1:9205");
    }
}

bool LogicHandler::AllowSend(int64_t uid, const std::string& session_id) {
    return send_rate_.Allow(uid, session_id);
}

bool LogicHandler::IsAdminUid(int64_t uid) const {
    return uid > 0 && admin_user_ids_.count(uid) > 0;
}

UpstreamSendFlow::Deps LogicHandler::MakeSendDeps() {
    UpstreamSendFlow::Deps deps;
    deps.redis = redis_;
    deps.producer = producer_;
    deps.sessions = sessions_;
    deps.recent = &recent_store_;
    deps.rate_gate = &send_rate_;
    deps.idemp_pending_ttl_sec = idemp_pending_ttl_sec_;
    deps.idemp_done_ttl_sec = idemp_done_ttl_sec_;
    deps.seq_lease_batch = seq_lease_batch_;
    return deps;
}

co::Task<int> LogicHandler::CheckCometFence(SeriesWork* series,
                                            const std::string& comet_id,
                                            const std::string& fencing_token) {
    if (comet_id.empty() || fencing_token.empty()) co_return 409;
    if (fencing_token.size() > 19) co_return 409;
    int64_t token = 0;
    constexpr int64_t kInt64Max = 9223372036854775807LL;
    for (char c : fencing_token) {
        if (c < '0' || c > '9') co_return 409;
        const int64_t digit = c - '0';
        if (token > (kInt64Max - digit) / 10) co_return 409;
        token = token * 10 + digit;
    }
    if (token <= 0) co_return 409;
    auto cur = co_await redis_->GetCometFence(series, comet_id);
    if (!cur) co_return 503;
    if (*cur <= 0 || *cur != token) co_return 409;
    co_return 0;
}

co::Task<void> LogicHandler::VerifyToken(SeriesWork* series,
                                         const VerifyTokenRequest* req,
                                         VerifyTokenReply* resp) {
    const int fence_code =
        co_await CheckCometFence(series, req->comet_id(),
                                 req->fencing_token());
    if (fence_code != 0) {
        SetError(resp->mutable_error(), fence_code,
                 fence_code == 409 ? "stale comet fencing token"
                                   : "fence check failed");
        co_return;
    }
    int64_t uid = 0;
    if (!req->fencing_token().empty() && req->user_id() > 0) {
        // Comet 已本地验签短票；复用本 RPC 上报在线登记路由。
        uid = req->user_id();
    } else {
        uid = co_await redis_->GetUserIdByToken(series, req->token());
        if (uid <= 0) {
            SetError(resp->mutable_error(), 401, "invalid or expired token");
            co_return;
        }
    }
    const bool routed = co_await redis_->AddRoute(
        series, uid, req->conn_id(), req->comet_id(), req->fencing_token(),
        NowMs() + presence_lease_ms_);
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

    // 入口边界一次性完成正整数校验 + 裸 int64_t → 强类型转换。
    const auto target = ParseUpstreamTarget(*req);
    if (!target) {
        SetError(resp->mutable_error(), target.error().code,
                 target.error().message);
        co_return;
    }
    if (target->scene == SCENE_CHATROOM) {
        co_await SendChatroom(series, target.value(), resp);
    } else if (target->scene == SCENE_GROUP || target->group_id > 0) {
        co_await SendGroupChat(series, target.value(), resp);
    } else {
        co_await SendChat(series, target.value(), resp);
    }
}

co::Task<void> LogicHandler::SendChat(SeriesWork* series,
                                      const UpstreamTarget& target,
                                      UpstreamMessageReply* resp) {
    const UserId from = target.from;
    const UserId to = target.to;

    UpstreamSendFlow::Request request;
    request.from = from;
    request.scene = SCENE_SINGLE;
    request.to = to;
    request.peer = to;
    request.session_id = target.session_id;
    request.client_msg_id = target.client_msg_id;
    request.content_json = target.content_json;
    request.comet_id = target.comet_id;
    request.conn_id = target.conn_id;
    request.targets.push_back({to, false});
    if (from != to) {
        request.targets.push_back({from, true});
    } else {
        request.targets[0].from_self = true;
    }

    auto flow = UpstreamSendFlow::Create(MakeSendDeps(), series,
                                         std::move(request));
    flow->set_on_done([resp](int code, const std::string& message,
                             const ChatMessage& chat) {
        if (code == 0) {
            *resp->mutable_message() = chat;
            SetError(resp->mutable_error(), 0, "ok");
        } else {
            SetError(resp->mutable_error(), code, message);
        }
    });
    flow->Start();
    co_return;
}

co::Task<std::optional<std::vector<std::string>>>
LogicHandler::GetRoomNodesCached(SeriesWork* series, int64_t room_id) {
    const int64_t now_ms = SteadyNowMs();
    if (room_cache_ttl_ms_ > 0) {
        bool hit = false;
        std::vector<std::string> cached;
        {
            std::lock_guard<std::mutex> lock(room_nodes_mu_);
            const auto it = room_nodes_cache_.find(room_id);
            if (it != room_nodes_cache_.end() &&
                it->second.expire_ms > now_ms) {
                hit = true;
                cached = it->second.nodes;
            }
        }
        if (hit) co_return cached;
    }
    auto nodes = co_await redis_->GetRoomNodes(series, room_id);
    if (!nodes) {
        LOG_WARN("get room nodes failed room={}", room_id);
        co_return std::nullopt;
    }
    if (room_cache_ttl_ms_ > 0) {
        std::lock_guard<std::mutex> lock(room_nodes_mu_);
        room_nodes_cache_[room_id] =
            RoomNodesCacheEntry{now_ms + room_cache_ttl_ms_, *nodes};
    }
    co_return *nodes;
}

co::Task<void> LogicHandler::SendChatroom(SeriesWork* series,
                                          const UpstreamTarget& target,
                                          UpstreamMessageReply* resp) {
    if (!target.room.valid()) {
        SetError(resp->mutable_error(), 400, "room_id must be positive");
        co_return;
    }
    UpstreamSendFlow::Request request;
    request.from = target.from;
    request.scene = SCENE_CHATROOM;
    request.room = target.room;
    request.session_id = target.session_id;
    request.client_msg_id = target.client_msg_id;
    request.content_json = target.content_json;
    request.comet_id = target.comet_id;
    request.conn_id = target.conn_id;
    if (!room_fanout_broadcast_) {
        // 定向兼容模式：读 room:{rid}:nodes（带进程内 TTL 缓存）。
        // 若 Redis 失败仍允许发送落盘与 ACK，只是不产定向推送记录。
        if (auto nodes = co_await GetRoomNodesCached(series, target.room.value())) {
            request.room_nodes = std::move(*nodes);
        }
    }
    auto flow = UpstreamSendFlow::Create(MakeSendDeps(), series,
                                         std::move(request));
    if (room_fanout_broadcast_) {
        flow->set_diffusion_mode(true);
    }
    flow->set_on_done([resp](int code, const std::string& message,
                             const ChatMessage& chat) {
        if (code == 0) {
            *resp->mutable_message() = chat;
            SetError(resp->mutable_error(), 0, "ok");
        } else {
            SetError(resp->mutable_error(), code, message);
        }
    });
    flow->Start();
    co_return;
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
                                           const UpstreamTarget& target,
                                           UpstreamMessageReply* resp) {
    const UserId from = target.from;
    const int64_t gid = target.group_id;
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

    UpstreamSendFlow::Request request;
    request.from = from;
    request.scene = SCENE_GROUP;
    request.group_id = gid;
    request.session_id = session_id;
    request.client_msg_id = target.client_msg_id;
    request.content_json = target.content_json;
    request.comet_id = target.comet_id;
    request.conn_id = target.conn_id;
    request.targets.reserve(members->size());
    for (int64_t uid : *members) {
        if (uid <= 0) continue;
        request.targets.push_back({UserId{uid}, uid == from.value()});
    }

    auto flow = UpstreamSendFlow::Create(MakeSendDeps(), series,
                                         std::move(request));
    flow->set_on_done([resp](int code, const std::string& message,
                             const ChatMessage& chat) {
        if (code == 0) {
            *resp->mutable_message() = chat;
            SetError(resp->mutable_error(), 0, "ok");
        } else {
            SetError(resp->mutable_error(), code, message);
        }
    });
    flow->Start();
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

co::Task<void> LogicHandler::ReportRoomJoin(SeriesWork* series,
                                              const ReportRoomJoinRequest* req,
                                              ReportRoomJoinReply* resp) {
    const UserId uid{req->user_id()};
    const int64_t room_id = req->room_id();
    if (!uid.valid() || room_id <= 0) {
        SetError(resp->mutable_error(), 400, "invalid user_id or room_id");
        co_return;
    }
    // 1. fencing 校验：一律先校验代次令牌。
    const int fence_code =
        co_await CheckCometFence(series, req->comet_id(),
                                 req->fencing_token());
    if (fence_code != 0) {
        SetError(resp->mutable_error(), fence_code,
                 fence_code == 409 ? "stale comet fencing token"
                                   : "fence check failed");
        co_return;
    }
    // 2. conn_id 必须仍指向该来源 Comet 的在线路由。
    if (!req->conn_id().empty()) {
        const auto mapped = co_await redis_->GetConnComet(
            series, uid.value(), req->conn_id());
        if (!mapped) {
            SetError(resp->mutable_error(), 503, "fencing check failed");
            co_return;
        }
        if (mapped->empty() || *mapped != req->comet_id()) {
            SetError(resp->mutable_error(), 409,
                     "stale comet fencing token");
            co_return;
        }
    }
    // 3. 查 room_member 资格（HTTP /api/chatroom/join 写，unsubscribe 删）。
    if (!rooms_) {
        SetError(resp->mutable_error(), 503, "room store unavailable");
        co_return;
    }
    auto [ok, member, err] =
        co_await co::Await<bool, bool, std::string>([&](auto done) {
            rooms_->IsMember(series, room_id, uid.value(), std::move(done));
        });
    if (!ok) {
        SetError(resp->mutable_error(), 503,
                 fmt::format("query room member failed: {}", err));
        co_return;
    }
    if (!member) {
        SetError(resp->mutable_error(), 403, "not a room subscriber");
        co_return;
    }
    // 4. Redis 原子更新在线计数、房间节点与租约。
    const bool joined = co_await redis_->RoomJoinAtomic(
        series, room_id, uid.value(), req->comet_id(),
        req->fencing_token(), NowMs() + presence_lease_ms_);
    if (!joined) {
        SetError(resp->mutable_error(), 503, "room join failed");
        co_return;
    }
    auto count = co_await redis_->GetRoomOnlineCount(series, room_id);
    resp->set_online_count(count.value_or(0));
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::ReportRoomLeave(SeriesWork* series,
                                             const ReportRoomLeaveRequest* req,
                                             SimpleReply* resp) {
    const UserId uid{req->user_id()};
    const int64_t room_id = req->room_id();
    if (!uid.valid() || room_id <= 0) {
        SetError(resp->mutable_error(), 400, "invalid user_id or room_id");
        co_return;
    }
    const int fence_code =
        co_await CheckCometFence(series, req->comet_id(),
                                 req->fencing_token());
    if (fence_code != 0) {
        SetError(resp->mutable_error(), fence_code,
                 fence_code == 409 ? "stale comet fencing token"
                                   : "fence check failed");
        co_return;
    }
    const bool left = co_await redis_->RoomLeaveAtomic(
        series, room_id, uid.value(), req->comet_id(), req->fencing_token());
    if (!left) {
        SetError(resp->mutable_error(), 503, "room leave failed");
        co_return;
    }
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::AcquireCometFence(
    SeriesWork* series, const AcquireCometFenceRequest* req,
    AcquireCometFenceReply* resp) {
    if (req->comet_id().empty()) {
        SetError(resp->mutable_error(), 400, "comet_id is required");
        co_return;
    }
    const int64_t fence =
        co_await redis_->AcquireCometFence(series, req->comet_id());
    if (fence <= 0) {
        SetError(resp->mutable_error(), 503, "acquire comet fence failed");
        co_return;
    }
    resp->set_fencing_token(fence);
    SetError(resp->mutable_error(), 0, "ok");
}

co::Task<void> LogicHandler::RenewPresence(SeriesWork* series,
                                           const RenewPresenceRequest* req,
                                           RenewPresenceReply* resp) {
    const int fence_code =
        co_await CheckCometFence(series, req->comet_id(),
                                 req->fencing_token());
    if (fence_code != 0) {
        SetError(resp->mutable_error(), fence_code,
                 fence_code == 409 ? "stale comet fencing token"
                                   : "fence check failed");
        co_return;
    }
    std::vector<RedisStore::PresenceRenewConn> conns;
    conns.reserve(static_cast<size_t>(req->conns_size()));
    for (const auto& c : req->conns()) {
        if (c.user_id() > 0 && !c.conn_id().empty()) {
            conns.push_back({c.user_id(), c.conn_id()});
        }
    }
    std::vector<RedisStore::PresenceRenewRoom> rooms;
    rooms.reserve(static_cast<size_t>(req->rooms_size()));
    for (const auto& r : req->rooms()) {
        if (r.room_id() > 0) {
            rooms.push_back({r.room_id(), r.online_count()});
        }
    }
    const int64_t now_ms = NowMs();
    const int64_t expire_at_ms = now_ms + presence_lease_ms_;
    auto result = co_await redis_->RenewPresence(
        series, req->comet_id(), req->fencing_token(), std::move(conns),
        std::move(rooms), now_ms, expire_at_ms);
    if (!result) {
        SetError(resp->mutable_error(), 503, "renew presence failed");
        co_return;
    }
    resp->set_renewed_conns(result->renewed_conns);
    resp->set_renewed_rooms(result->renewed_rooms);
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
