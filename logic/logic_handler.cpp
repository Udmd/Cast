#include "logic_handler.h"

#include <chrono>
#include <string>

#include "hot_message.h"
#include "json_util.h"
#include "logging.h"
#include "model.h"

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

}  // namespace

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

    // 1. 发号：会话内单调递增，Redis INCR 是唯一权威源。
    const int64_t msg_seq = co_await redis_->IncrSessionSeq(series, session_id);
    if (msg_seq <= 0) {
        SetError(resp->mutable_error(), 500, "allocate msg_seq failed");
        co_return;
    }

    // 2. 一条 Kafka 记录，Push 组和 Persist 组都读它。key=session_id：同会话同分区，保序。
    ChatMessage cm = BuildChatMessage(*req, session_id, msg_seq);
    PushToCometRequest record;
    record.set_kind(PUSH_KIND_MESSAGE);
    *record.mutable_message() = cm;
    // 对端 + 发送方自己的其它连接（from_self=true，Comet 会排除 src_conn_id）。
    record.add_targets()->set_user_id(to.value());
    if (from.value() != to.value()) {
        auto* self_target = record.add_targets();
        self_target->set_user_id(from.value());
        self_target->set_from_self(true);
    } else {
        record.mutable_targets(0)->set_from_self(true);
    }
    record.set_scene(SCENE_SINGLE);
    record.set_to_user_id(to.value());
    record.set_src_comet_id(req->comet_id());
    record.set_src_conn_id(req->conn_id());
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        SetError(resp->mutable_error(), 500, "serialize kafka record failed");
        co_return;
    }

    // 3. acks=all 确认之后才算「系统已接收」。失败时号已经占掉了，不回退。
    const bool sent = co_await co::Await<bool>([&](auto done) {
        producer_->Produce(series, session_id, payload, std::move(done));
    });
    if (!sent) {
        LOG_ERROR("Kafka produce failed session={} seq={}", session_id, msg_seq);
        SetError(resp->mutable_error(), 500, "send message to kafka failed");
        co_return;
    }

    // 4. 写 Redis 热窗口：ACK 后立刻 /api/sync 或 history 就能读到，不等 Job 落盘。
    // 写失败不影响 ACK（MySQL 落盘是最终兜底）。
    const std::string hot_json = HotMessageToJson(cm);
    const bool hot_ok = co_await redis_->AddHotMessage(
        series, session_id, msg_seq, hot_json, from.value(), to.value(),
        cm.timestamp_ms());
    if (!hot_ok) {
        LOG_WARN("AddHotMessage failed session={} seq={}", session_id, msg_seq);
    }

    *resp->mutable_message() = std::move(cm);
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
