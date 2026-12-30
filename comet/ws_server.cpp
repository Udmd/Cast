#include "ws_server.h"

#include <App.h>
#include <libusockets.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>

#include "ip_utils.h"
#include "json_util.h"
#include "logging.h"
#include "logic_client.h"
#include "token_open.h"
#include "websocket_utils.h"
#include "zvcast.pb.h"

namespace zvcast {
namespace {

std::string PayloadFor(const ChatMessage& msg) {
    return msg.content_json().empty()
               ? fmt::format(R"({{"msg_id":"{}"}})", JsonEscape(msg.msg_id()))
               : msg.content_json();
}

// 发送方自己其它连接收到的下行帧：在推送帧上补 "from_self":true。
std::string SelfPayloadFor(const ChatMessage& msg) {
    const std::string base = PayloadFor(msg);
    if (!JsonRawHasKey(base, "from_self")) {
        std::string spliced =
            JsonTrySpliceObjectFields(base, "\"from_self\":true");
        if (!spliced.empty()) return spliced;
    }
    JsonDoc d;
    if (JsonParse(base, &d) && d.IsObject()) {
        JsonPutBool(&d, "from_self", true);
        return JsonDump(d);
    }
    return base;
}

int ResolveLoopCount(int configured) {
    if (configured > 0) return std::min(configured, 64);
    unsigned n = std::thread::hardware_concurrency();
    if (n == 0) n = 1;
    return static_cast<int>(std::min(n, 64u));
}

}  // namespace

struct ReadyGate {
    std::mutex mu;  // 与 cv 一起等所有 loop listen 返回
    std::condition_variable cv;
    int ready{0};  // 已 listen（或失败返回）的 loop 数
};

struct WsConnContext {
    ConnToken token;     // 本进程令牌；Unregister 后 Resolve 失败
    int64_t user_id{0};  // 0 表示未鉴权，收到消息直接踢
    int loop_index{0};   // upgrade 时钉死，一生不变
    std::string conn_id;        // comet_id:boot:seq，写进 Redis route:<uid>
    std::string pending_token;  // ?token=，open 后异步 VerifyToken，attach 后清空
    std::atomic<bool> closed{false};  // close 后置位；异步路径 Resolve 后仍要再看
    uWS::WebSocket<false, true, struct PerSocketData>* ws{nullptr};  // 只所属 loop 能碰
};

struct PerSocketData {
    std::shared_ptr<WsConnContext> ctx;  // uWS 用户数据；close 后仍可能被 Resolve 锁住
};

struct WsServer::LoopSlot {
    int index{0};        // 本 loop 下标，写入 ConnTable / ConnRef
    std::thread thread;  // 本 loop 的 pthread，里面 app.run()
    std::atomic<uWS::Loop*> loop{nullptr};  // 跨线程 defer 用
    std::atomic<uWS::App*> app{nullptr};    // Stop 时 defer close
    std::atomic<us_listen_socket_t*> listen_socket{nullptr};
    std::shared_ptr<ReadyGate> gate;  // Start 等待各 loop listen 完成
    SingleRateLimiter handshake_limiter;  // 仅本 loop 线程访问，无锁
    // 本 loop 上已鉴权连接；仅所属 loop 线程读写（快照通过 defer 在本 loop 收集）。
    struct LocalConn {
        ConnToken token;
        int64_t user_id{0};
        std::string conn_id;
    };
    std::vector<LocalConn> local_conns;
    std::unordered_map<ConnToken, size_t> local_pos;  // token → local_conns 下标
    // 跨线程投递的广播帧：PushToAll 仅 push 到各 loop 的队列并 defer 一次。
    std::mutex broadcast_mu;
    std::vector<std::shared_ptr<const std::string>> pending_broadcasts;
};

WsServer::WsServer() = default;

WsServer::~WsServer() { Stop(); }

bool WsServer::Start(const Config& cfg, LogicClient* logic, ConnRegistry* registry,
                     int64_t fencing_token) {
    if (cfg.ws_ticket_required && cfg.ws_ticket_secret.empty()) {
        LOG_ERROR(
            "Comet startup refused: ws_ticket_required=true requires non-empty "
            "ws_ticket_secret");
        return false;
    }
    if (started_.exchange(true)) return true;
    cfg_ = cfg;
    logic_ = logic;
    registry_ = registry;
    fencing_token_ = fencing_token;
    fencing_token_str_ = std::to_string(fencing_token);

    const int n = ResolveLoopCount(cfg_.comet_ws_loops);
    handshake_spec_ = RateSpec{};
    if (cfg_.rate_limit_enabled) {
        handshake_spec_ = ParseRateSpec(cfg_.ws_handshake_per_ip_rate);
        if (handshake_spec_.enabled && n > 0) {
            // 每个 loop 独立纯内存桶，按 loop 数分摊配置速率/突发，使进程级
            // 每 IP 新建连接速率接近配置值，同时不引入跨线程同步。
            const double loops = static_cast<double>(n);
            handshake_spec_.rate_per_sec /= loops;
            handshake_spec_.burst =
                std::max(1.0, handshake_spec_.burst / loops);
        }
    }
    auto gate = std::make_shared<ReadyGate>();
    loops_.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        auto slot = std::make_unique<LoopSlot>();
        slot->index = i;
        slot->gate = gate;
        LoopSlot* raw = slot.get();
        raw->thread = std::thread([this, raw] { ThreadMain(raw); });
        loops_.push_back(std::move(slot));
    }
    {
        std::unique_lock<std::mutex> lock(gate->mu);
        gate->cv.wait(lock, [&] { return gate->ready >= n; });
    }

    int ok = 0;
    for (const auto& slot : loops_) {
        if (slot->listen_socket.load(std::memory_order_acquire)) ++ok;
    }
    if (ok <= 0) {
        LOG_ERROR("Comet uWS listen failed on all loops");
        Stop();
        return false;
    }
    LOG_INFO("Comet uWS listening on port {} loops={}", cfg_.listen_port, ok);
    return true;
}

void WsServer::JoinLoops() {
    for (auto& slot : loops_) {
        if (slot && slot->thread.joinable()) slot->thread.join();
    }
}

void WsServer::Stop() {
    bool expected = false;
    if (!stopped_.compare_exchange_strong(expected, true)) {
        JoinLoops();
        return;
    }
    for (auto& slot : loops_) {
        auto* loop = slot->loop.load(std::memory_order_acquire);
        auto* app = slot->app.load(std::memory_order_acquire);
        if (loop && app) loop->defer([app]() { app->close(); });
    }
    JoinLoops();
}

void WsServer::LocalAddConn(LoopSlot* slot, ConnToken token, int64_t user_id,
                            const std::string& conn_id) {
    if (!slot || !token || user_id <= 0 || conn_id.empty()) return;
    auto it = slot->local_pos.find(token);
    if (it != slot->local_pos.end()) {
        auto& entry = slot->local_conns[it->second];
        entry.user_id = user_id;
        entry.conn_id = conn_id;
        return;
    }
    slot->local_pos.emplace(token, slot->local_conns.size());
    slot->local_conns.push_back({token, user_id, conn_id});
}

void WsServer::LocalRemoveConn(LoopSlot* slot, ConnToken token) {
    if (!slot || !token) return;
    auto it = slot->local_pos.find(token);
    if (it == slot->local_pos.end()) return;
    const size_t idx = it->second;
    const size_t last = slot->local_conns.size() - 1;
    if (idx != last) {
        slot->local_conns[idx] = std::move(slot->local_conns[last]);
        slot->local_pos[slot->local_conns[idx].token] = idx;
    }
    slot->local_conns.pop_back();
    slot->local_pos.erase(it);
}

std::vector<PresenceConnEntry> WsServer::SnapshotPresence() {
    std::vector<PresenceConnEntry> out;
    if (loops_.empty()) return out;
    struct State {
        std::mutex mu;
        std::condition_variable cv;
        size_t pending{0};
        std::vector<PresenceConnEntry> conns;
    };
    auto state = std::make_shared<State>();
    state->pending = loops_.size();
    auto finish_one = [state]() {
        std::lock_guard<std::mutex> lock(state->mu);
        if (state->pending > 0 && --state->pending == 0) state->cv.notify_all();
    };
    for (auto& slot_ptr : loops_) {
        LoopSlot* slot = slot_ptr.get();
        auto* loop = slot ? slot->loop.load(std::memory_order_acquire) : nullptr;
        if (!loop) {
            finish_one();
            continue;
        }
        loop->defer([slot, state, finish_one]() {
            {
                std::lock_guard<std::mutex> lock(state->mu);
                for (const auto& c : slot->local_conns) {
                    if (c.user_id > 0 && !c.conn_id.empty()) {
                        state->conns.push_back({c.user_id, c.conn_id});
                    }
                }
            }
            finish_one();
        });
    }
    {
        std::unique_lock<std::mutex> lock(state->mu);
        state->cv.wait(lock, [&] { return state->pending == 0; });
        out = std::move(state->conns);
    }
    return out;
}

// 在所属 loop 上执行：open 回调。登记 token 后异步验 token，验完再 defer 回来挂表。
void WsServer::HandleOpen(LoopSlot* slot, const std::shared_ptr<WsConnContext>& ctx) {
    const ConnToken conn_token = conn_table_.Register(ctx, ctx->loop_index);
    auto* loop = slot->loop.load(std::memory_order_acquire);
    if (!conn_token || !loop || !logic_) {
        ctx->ws->end(1011, "connection registration failed");
        return;
    }
    ctx->token = conn_token;

    // 短票路径：upgrade 阶段已本地验签拿到 uid，open 后立刻挂表，
    // 仅异步调 ReportOnline 登记路由（不在 loop 上同步等 RPC）。
    if (ctx->user_id > 0) {
        registry_->AddConn(ctx->user_id, conn_token, ctx->loop_index);
        LocalAddConn(slot, conn_token, ctx->user_id, ctx->conn_id);
        const int64_t uid = ctx->user_id;
        const std::string conn_id = ctx->conn_id;
        logic_->ReportOnline(
            uid, conn_id, fencing_token_str_, [this, loop, conn_token, uid, conn_id](
                                       bool ok) {
                if (!ok) {
                    LOG_WARN("ReportOnline failed uid={} conn={}", uid, conn_id);
                    if (loop) {
                        loop->defer([this, conn_token]() {
                            auto resolved = conn_table_.Resolve(conn_token);
                            if (!resolved) return;
                            auto c = std::static_pointer_cast<WsConnContext>(
                                resolved.owner);
                            if (!c->closed.load(std::memory_order_acquire) &&
                                c->ws) {
                                c->ws->end(4001, "unauthorized");
                            }
                        });
                    }
                    return;
                }
                auto resolved = conn_table_.Resolve(conn_token);
                bool alive = false;
                if (resolved) {
                    auto c =
                        std::static_pointer_cast<WsConnContext>(resolved.owner);
                    alive = !c->closed.load(std::memory_order_acquire);
                }
                if (!alive) {
                    logic_->ReportOffline(uid, conn_id, [](bool) {});
                }
            });
        return;
    }

    auto hop = std::make_shared<TokenOpenCtx>();
    hop->logic = logic_;
    hop->table = &conn_table_;
    hop->token = conn_token;
    hop->conn_id = ctx->conn_id;
    hop->defer = [loop](std::function<void()> fn) { loop->defer(std::move(fn)); };
    hop->is_closed = [](const TokenOpenCtx::Owner& owner) {
        return std::static_pointer_cast<WsConnContext>(owner)->closed.load(
            std::memory_order_acquire);
    };
    hop->on_reject = [](const TokenOpenCtx::Owner& owner) {
        auto c = std::static_pointer_cast<WsConnContext>(owner);
        if (c->ws && !c->closed.load(std::memory_order_acquire)) {
            c->ws->end(4001, "unauthorized");
        }
    };
    hop->on_attach = [this, slot](const TokenOpenCtx::Owner& owner,
                                  int64_t uid) {
        auto c = std::static_pointer_cast<WsConnContext>(owner);
        c->user_id = uid;
        c->pending_token.clear();
        registry_->AddConn(uid, c->token, c->loop_index);
        LocalAddConn(slot, c->token, uid, c->conn_id);
    };
    hop->start(ctx->pending_token);
}

// 在所属 loop 上执行：close 回调。
void WsServer::HandleClose(const std::shared_ptr<WsConnContext>& ctx) {
    const ConnToken conn_token = ctx->token;
    const int64_t user_id = ctx->user_id;
    // close 顺序是不变量，不要调：路上的 defer / RPC 回调再 Resolve
    // 只能看到失效 token。
    // 1. Unregister(token)，并从所属 loop 的已鉴权连接表摘除。
    conn_table_.Unregister(conn_token);
    if (ctx->loop_index >= 0 &&
        static_cast<size_t>(ctx->loop_index) < loops_.size()) {
        LocalRemoveConn(loops_[static_cast<size_t>(ctx->loop_index)].get(),
                        conn_token);
    }
    // 2. closed = true
    ctx->closed.store(true, std::memory_order_release);
    // 3. ws = nullptr，别的线程不得再碰
    ctx->ws = nullptr;
    // 4. RemoveConn（未鉴权 user_id==0 则跳过）；最后一条连接断开时
    //    自动退出该用户在本机加入的全部房间，并异步上报 RoomLeave。
    std::vector<int64_t> left_rooms;
    if (user_id > 0) {
        left_rooms = registry_->RemoveConnAndRooms(conn_token, user_id);
    }
    // 5. 异步上报房间离房与下线删路由；禁止在 loop 上同步等。
    if (user_id > 0 && logic_) {
        for (int64_t room_id : left_rooms) {
            logic_->ReportRoomLeave(user_id, room_id, cfg_.comet_id,
                                    ctx->conn_id, [](int) {});
        }
        logic_->ReportOffline(user_id, ctx->conn_id, [](bool) {});
    }
}

void WsServer::SendText(ConnToken token, std::string payload) {
    SendTextMany({{token, -1}}, std::make_shared<const std::string>(std::move(payload)));
}

// 任意线程：先按 loop_index 分组，每组 defer 一次，真正 send 在所属 loop。
// 基础版不合并：每次调用各自 defer（按 loop 合批 + cork 是 v0.9 的性能项）。
void WsServer::SendTextMany(const std::vector<ConnRef>& targets,
                            std::shared_ptr<const std::string> payload,
                            const std::string& exclude_conn_id,
                            bool exclude_enabled) {
    const size_t n = loops_.size();
    if (targets.empty() || !payload || n == 0) return;
    std::vector<std::vector<ConnToken>> groups(n);
    for (const ConnRef& ref : targets) {
        int loop_index = ref.loop_index;
        if (loop_index < 0 && !conn_table_.LoopIndex(ref.token, &loop_index)) {
            continue;
        }
        if (loop_index < 0 || static_cast<size_t>(loop_index) >= n) continue;
        groups[static_cast<size_t>(loop_index)].push_back(ref.token);
    }
    for (size_t i = 0; i < n; ++i) {
        if (groups[i].empty()) continue;
        LoopSlot* slot = loops_[i].get();
        auto* loop = slot->loop.load(std::memory_order_acquire);
        if (!loop) continue;
        loop->defer([this, slot, tokens = std::move(groups[i]), payload,
                     exclude_conn_id, exclude_enabled]() {
            for (ConnToken token : tokens) {
                // 已 Unregister / 错 loop / closed / ws==nullptr：跳过，绝不跨 loop 碰 ws*。
                auto resolved = conn_table_.Resolve(token);
                if (!resolved || resolved.loop_index != slot->index) continue;
                auto ctx = std::static_pointer_cast<WsConnContext>(resolved.owner);
                if (ctx->closed.load(std::memory_order_acquire) || !ctx->ws) continue;
                // 只排除上行来源连接本身；它的同用户其它连接仍要收到自回显。
                if (exclude_enabled && ctx->conn_id == exclude_conn_id) continue;
                ctx->ws->send(*payload, uWS::OpCode::TEXT);
            }
        });
    }
}

void WsServer::PushToUsers(const ChatMessage& msg,
                           const std::vector<PushTarget>& targets,
                           const std::string& src_comet_id,
                           const std::string& src_conn_id) {
    std::vector<int64_t> normal_users;
    std::vector<int64_t> self_users;
    for (const PushTarget& t : targets) {
        if (t.user_id <= 0) continue;
        auto& dst = t.from_self ? self_users : normal_users;
        if (std::find(dst.begin(), dst.end(), t.user_id) == dst.end()) {
            dst.push_back(t.user_id);
        }
    }
    if (!normal_users.empty()) {
        SendTextMany(registry_->ConnsForUsers(normal_users),
                     std::make_shared<const std::string>(PayloadFor(msg)));
    }
    if (!self_users.empty()) {
        // src_comet_id 跳过规则：只有来源 Comet 自己收到自回显时才需要按
        // src_conn_id 排除发送连接；跨 Comet 时来源连接不在本机，无需排除。
        const bool exclude_src =
            !src_conn_id.empty() &&
            (src_comet_id.empty() || src_comet_id == cfg_.comet_id);
        SendTextMany(registry_->ConnsForUsers(self_users),
                     std::make_shared<const std::string>(SelfPayloadFor(msg)),
                     src_conn_id, exclude_src);
    }
}

void WsServer::PushToUsers(const ChatMessage& msg,
                           const std::vector<int64_t>& user_ids) {
    std::vector<PushTarget> targets;
    targets.reserve(user_ids.size());
    for (int64_t uid : user_ids) targets.push_back({uid, false});
    PushToUsers(msg, targets, "", "");
}

void WsServer::PushToRoom(int64_t room_id, const ChatMessage& msg,
                          const std::string& /*src_comet_id*/,
                          const std::string& /*src_conn_id*/) {
    if (room_id <= 0 || !registry_) return;
    const auto refs = registry_->ConnsInRoom(room_id);
    if (refs.empty()) return;
    SendTextMany(refs,
                 std::make_shared<const std::string>(PayloadFor(msg)));
}

void WsServer::PushToAll(const ChatMessage& msg) {
    if (loops_.empty()) return;
    auto payload = std::make_shared<const std::string>(PayloadFor(msg));
    for (auto& slot_ptr : loops_) {
        LoopSlot* slot = slot_ptr.get();
        if (!slot) continue;
        {
            std::lock_guard<std::mutex> lock(slot->broadcast_mu);
            slot->pending_broadcasts.push_back(payload);
        }
        auto* loop = slot->loop.load(std::memory_order_acquire);
        if (!loop) continue;
        loop->defer([this, slot]() { DrainBroadcasts(slot); });
    }
}

// 所属 loop 上执行：取出 pending_broadcasts，遍历本 loop 已鉴权连接直接下发。
void WsServer::DrainBroadcasts(LoopSlot* slot) {
    if (!slot) return;
    std::vector<std::shared_ptr<const std::string>> pending;
    {
        std::lock_guard<std::mutex> lock(slot->broadcast_mu);
        pending.swap(slot->pending_broadcasts);
    }
    if (pending.empty() || slot->local_conns.empty()) return;
    for (const auto& local : slot->local_conns) {
        const ConnToken token = local.token;
        auto resolved = conn_table_.Resolve(token);
        if (!resolved || resolved.loop_index != slot->index) continue;
        auto ctx = std::static_pointer_cast<WsConnContext>(resolved.owner);
        if (ctx->user_id <= 0 || ctx->closed.load(std::memory_order_acquire) ||
            !ctx->ws) {
            continue;
        }
        for (const auto& payload : pending) {
            if (payload) ctx->ws->send(*payload, uWS::OpCode::TEXT);
        }
    }
}

void WsServer::PushReadSync(int64_t user_id, const std::string& session_id,
                            int64_t read_seq, int64_t unread) {
    if (user_id <= 0 || session_id.empty()) return;
    const std::string frame =
        JsonObj()
            .Str("type", "read_sync")
            .Str("session_id", session_id)
            .I64("read_seq", read_seq)
            .I64("unread", unread)
            .Dump();
    SendTextMany(registry_->ConnsForUsers({user_id}),
                 std::make_shared<const std::string>(frame));
}

void WsServer::PushReadReceipt(int64_t user_id, const std::string& session_id,
                               int64_t reader, int64_t read_seq) {
    if (user_id <= 0 || session_id.empty()) return;
    const std::string frame =
        JsonObj()
            .Str("type", "read_receipt")
            .Str("session_id", session_id)
            .I64("reader", reader)
            .I64("read_seq", read_seq)
            .Dump();
    SendTextMany(registry_->ConnsForUsers({user_id}),
                 std::make_shared<const std::string>(frame));
}

void WsServer::PushTyping(int64_t user_id, const std::string& session_id,
                          int64_t from_user_id, int64_t to_user_id) {
    if (user_id <= 0 || session_id.empty()) return;
    const std::string frame =
        JsonObj()
            .Str("type", "typing")
            .Str("session_id", session_id)
            .I64("from_user_id", from_user_id)
            .I64("to_user_id", to_user_id)
            .Dump();
    SendTextMany(registry_->ConnsForUsers({user_id}),
                 std::make_shared<const std::string>(frame));
}

// 所属 loop 上执行：先乐观写本机 ConnRegistry 并立即回 ACK；首次入房时
// 异步向 Logic 上报（fencing + room_member + Redis 在线计数），失败撤销本机进房。
void WsServer::HandleChatroomJoin(ConnToken token, int64_t user_id,
                                  const std::string& conn_id, int64_t room_id,
                                  const std::string& client_msg_id) {
    if (room_id <= 0) {
        SendText(token, MakeWsErrorFrame(client_msg_id,
                                         "room_id must be positive", 400));
        return;
    }
    if (!registry_) return;
    const bool first = registry_->JoinRoom(user_id, room_id);
    JsonObj ack;
    ack.Str("type", "ack").Str("op", "chatroom_join");
    if (!client_msg_id.empty()) ack.Str("client_msg_id", client_msg_id);
    SendText(token, ack.Dump());
    if (!first || !logic_) return;

    const std::string comet_id = cfg_.comet_id;
    logic_->ReportRoomJoin(
        user_id, room_id, comet_id, conn_id,
        [this, token, user_id, room_id](int code) {
            if (code == 0) return;
            // 撤销本机乐观进房；多个连接共享用户级状态，整用户退出该房间。
            if (registry_) registry_->LeaveRoom(user_id, room_id);
            JsonObj err;
            err.Str("type", "error")
                .Str("client_msg_id", "")
                .Str("message",
                     (code == 403 || code == 409 || code == 503)
                         ? "not a room subscriber"
                         : "room join failed")
                .Str("op", "chatroom_join");
            SendText(token, err.Dump());
        });
}

void WsServer::HandleChatroomLeave(ConnToken token, int64_t user_id,
                                   const std::string& conn_id, int64_t room_id) {
    if (room_id <= 0) {
        SendText(token, MakeWsErrorFrame("", "room_id must be positive", 400));
        return;
    }
    bool removed = false;
    if (registry_) removed = registry_->LeaveRoom(user_id, room_id);
    SendText(token, JsonObj()
                        .Str("type", "ack")
                        .Str("op", "chatroom_leave")
                        .Dump());
    if (removed && logic_) {
        logic_->ReportRoomLeave(user_id, room_id, cfg_.comet_id, conn_id,
                                [](int) {});
    }
}

// 在所属 loop 上执行：只解析、start RPC，然后立刻返回。
void WsServer::HandleText(ConnToken token, int64_t user_id,
                          const std::string& conn_id, const std::string& payload) {
    UpstreamMessageMeta meta;
    if (!ParseUpstreamMessage(payload, &meta)) {
        SendText(token, MakeWsErrorFrame("", "invalid message format"));
        return;
    }
    const bool is_group =
        meta.type == "group_chat" ||
        (meta.type == "single_chat" &&
         (meta.group_id > 0 || meta.session_id.starts_with("group:")));
    const bool is_chat = meta.type == "single_chat" && !is_group;
    const bool is_recall = meta.type == "recall";
    const bool is_delete =
        meta.type == "delete" || meta.type == "delete_self" ||
        meta.type == "hide" || meta.type == "message_delete" ||
        meta.type == "delete_message";
    const bool is_typing = meta.type == "typing";
    const bool is_chatroom_join = meta.type == "chatroom_join";
    const bool is_chatroom_leave = meta.type == "chatroom_leave";
    const bool is_chatroom =
        meta.type == "chatroom" || meta.type == "chatroom_msg";
    if (!is_chat && !is_group && !is_recall && !is_delete && !is_typing &&
        !is_chatroom_join && !is_chatroom_leave && !is_chatroom) {
        SendText(token,
                 MakeWsErrorFrame(meta.client_msg_id, "unsupported type"));
        return;
    }
    if (is_chatroom_join) {
        HandleChatroomJoin(token, user_id, conn_id, meta.room_id,
                           meta.client_msg_id);
        return;
    }
    if (is_chatroom_leave) {
        HandleChatroomLeave(token, user_id, conn_id, meta.room_id);
        return;
    }
    if (is_chatroom) {
        if (meta.room_id <= 0) {
            SendText(token, MakeWsErrorFrame(meta.client_msg_id,
                                             "room_id must be positive", 400));
            return;
        }
        // WS 发言闸门：未本机 chatroom_join 直接拒绝，不打 Logic RPC。
        if (!registry_ || !registry_->UserInRoom(meta.room_id, user_id)) {
            SendText(token, MakeWsErrorFrame(meta.client_msg_id, "not in room"));
            return;
        }
    }
    if (is_group) {
        if (meta.group_id <= 0 && !meta.session_id.starts_with("group:")) {
            SendText(token, MakeWsErrorFrame(meta.client_msg_id,
                                             "group_id is required", 400));
            return;
        }
    }
    if (is_chat && meta.to_user_id <= 0) {
        SendText(token,
                 MakeWsErrorFrame(meta.client_msg_id, "to_user_id must be positive"));
        return;
    }
    if (is_typing && meta.session_id.empty() && meta.to_user_id <= 0) {
        SendText(token, MakeWsErrorFrame(meta.client_msg_id,
                                         "session_id or to_user_id is required",
                                         400));
        return;
    }
    if ((is_recall || is_delete) && meta.session_id.empty() &&
        meta.group_id > 0) {
        meta.session_id = "group:" + std::to_string(meta.group_id);
    }
    if ((is_recall || is_delete) &&
        (meta.session_id.empty() || meta.msg_seq <= 0)) {
        SendText(token, MakeWsErrorFrame(meta.client_msg_id,
                                         "session_id and msg_seq are required",
                                         400));
        return;
    }

    UpstreamMessageRequest req;
    req.set_from_user_id(user_id);
    req.set_scene(SCENE_SINGLE);
    req.set_to_user_id(meta.to_user_id);
    req.set_client_msg_id(meta.client_msg_id);
    req.set_comet_id(cfg_.comet_id);
    req.set_conn_id(conn_id);
    req.set_content_json(payload);
    if (is_recall) {
        req.set_kind(UPSTREAM_RECALL);
        req.set_session_id(meta.session_id);
        req.set_msg_seq(meta.msg_seq);
        if (meta.session_id.starts_with("group:")) req.set_scene(SCENE_GROUP);
    } else if (is_delete) {
        req.set_kind(UPSTREAM_DELETE);
        req.set_session_id(meta.session_id);
        req.set_msg_seq(meta.msg_seq);
    } else if (is_typing) {
        req.set_kind(UPSTREAM_TYPING);
        req.set_session_id(meta.session_id);
    } else if (is_chatroom) {
        req.set_scene(SCENE_CHATROOM);
        req.set_room_id(meta.room_id);
        req.set_session_id("room:" + std::to_string(meta.room_id));
        req.set_to_user_id(0);
    } else if (is_group) {
        req.set_scene(SCENE_GROUP);
        req.set_to_user_id(0);
        req.set_group_id(meta.group_id);
        req.set_session_id(meta.session_id);
    }

    // 回调在 workflow 线程：只拿 token，经 SendText → defer 回所属 loop 再写。
    const std::string client_msg_id = meta.client_msg_id;
    const bool is_room_msg = is_chatroom;
    const int64_t room_id = meta.room_id;
    const std::string conn_id_copy = conn_id;
    const bool started = logic_->SendUpstream(
        req, [this, token, client_msg_id, is_typing, is_room_msg, room_id,
              conn_id_copy](bool ok, UpstreamMessageReply rep) {
            if (!ok) {
                const int code = rep.error().code();
                std::string msg = rep.error().message();
                if (msg.empty()) msg = "send failed";
                LOG_ERROR("SendUpstream failed code={} msg={}", code, msg);
                if (!is_typing || !client_msg_id.empty()) {
                    SendText(token, MakeWsErrorFrame(client_msg_id, msg,
                                                     code > 0 ? code : 500));
                }
                return;
            }
            // typing 是易失事件：成功不回 ACK，避免给旧客户端/发送端增加无用帧。
            if (is_typing) return;
            SendText(token, MakeWsAckFrame(client_msg_id, rep.message().msg_id()));
            // 来源 Comet 在 RPC 成功后本机扇出（含发送方连接）；其余 Comet 由 Job 扩散。
            if (is_room_msg) {
                PushToRoom(room_id, rep.message(), cfg_.comet_id,
                           conn_id_copy);
            }
        });
    if (!started && (!is_typing || !client_msg_id.empty())) {
        SendText(token, MakeWsErrorFrame(client_msg_id, "send failed", 500));
    }
}

void WsServer::ThreadMain(LoopSlot* slot) {
    uWS::App app;
    slot->loop.store(uWS::Loop::get(), std::memory_order_release);
    slot->app.store(&app, std::memory_order_release);

    const int loop_index = slot->index;
    app.ws<PerSocketData>(
        "/*",
        {
            .compression = uWS::DISABLED,
            .maxPayloadLength = 64 * 1024,
            .idleTimeout = 120,
            .maxBackpressure = 64 * 1024,
            .sendPingsAutomatically = true,
            .upgrade =
                [this, loop_index, slot](auto* res, auto* req, auto* context) {
                    // 每 IP 新建连接速率限制：在 upgrade 回调里纯内存判定，
                    // 只访问本 loop 的 limiter，不跨线程。
                    if (handshake_spec_.enabled) {
                        const std::string peer_ip{
                            res->getRemoteAddressAsText()};
                        const std::string xff{
                            req->getHeader("x-forwarded-for")};
                        const std::string ip = ResolveClientIp(
                            peer_ip, xff, cfg_.trusted_proxies);
                        const std::string key =
                            ip.empty() ? std::string("unknown") : ip;
                        const RateDecision d = slot->handshake_limiter.Allow(
                            key, handshake_spec_, SteadyNowMs());
                        if (!d.allowed) {
                            const int retry = RetryAfterSeconds(
                                d.retry_after_ms);
                            res->writeStatus("429 Too Many Requests")
                                ->writeHeader("Retry-After",
                                              std::to_string(retry))
                                ->end("too many requests");
                            return;
                        }
                    }
                    // upgrade 阶段本地验签 ?ticket=（HMAC + 单机防重放，无 RPC）；
                    // 无 ticket 时按 ws_ticket_required 决定是否回退 ?token=。
                    std::string ticket(req->getQuery("ticket"));
                    std::string token(req->getQuery("token"));
                    const WsUpgradeAuthResult auth = AuthenticateWsUpgrade(
                        ticket, token, cfg_, &ticket_replay_guard_);
                    if (!auth.allowed) {
                        res->writeStatus("401 Unauthorized")->end("unauthorized");
                        return;
                    }
                    PerSocketData data;
                    data.ctx = std::make_shared<WsConnContext>();
                    data.ctx->loop_index = loop_index;
                    if (auth.use_ticket && auth.user_id > 0) {
                        // 短票已在 upgrade 阶段确认身份，open 后仅异步上报在线。
                        data.ctx->user_id = auth.user_id;
                        data.ctx->pending_token.clear();
                    } else {
                        data.ctx->pending_token =
                            auth.pending_token.empty() ? std::move(token)
                                                       : auth.pending_token;
                    }
                    data.ctx->conn_id = fmt::format(
                        "{}:{}:{}", cfg_.comet_id, fencing_token_,
                        conn_id_counter_.fetch_add(1, std::memory_order_relaxed));
                    res->template upgrade<PerSocketData>(
                        std::move(data), req->getHeader("sec-websocket-key"),
                        req->getHeader("sec-websocket-protocol"),
                        req->getHeader("sec-websocket-extensions"), context);
                },
            .open =
                [this, slot](auto* ws) {
                    auto* data = ws->getUserData();
                    if (!data || !data->ctx) return;
                    data->ctx->ws = ws;
                    HandleOpen(slot, data->ctx);
                },
            .message =
                [this](auto* ws, std::string_view message, uWS::OpCode opCode) {
                    if (opCode != uWS::OpCode::TEXT) return;
                    auto* data = ws->getUserData();
                    if (!data || !data->ctx || data->ctx->user_id <= 0) {
                        ws->end(4003, "not ready");
                        return;
                    }
                    // uWS 缓冲只在本回调内有效；必须先拷成 std::string。
                    HandleText(data->ctx->token, data->ctx->user_id,
                               data->ctx->conn_id, std::string(message));
                },
            .close =
                [this](auto* ws, int /*code*/, std::string_view /*msg*/) {
                    auto* data = ws->getUserData();
                    if (!data || !data->ctx) return;
                    HandleClose(data->ctx);
                },
        });

    const int port = cfg_.listen_port;
    app.listen(cfg_.listen_addr, port, LIBUS_LISTEN_DEFAULT,
               [slot, port](auto* listen_socket) {
                   slot->listen_socket.store(listen_socket, std::memory_order_release);
                   if (!listen_socket) {
                       LOG_ERROR("Comet uWS listen failed on port {} loop={}", port,
                                 slot->index);
                   }
               });
    {
        std::lock_guard<std::mutex> lock(slot->gate->mu);
        ++slot->gate->ready;
    }
    slot->gate->cv.notify_all();

    if (!stopped_.load(std::memory_order_acquire)) app.run();
    slot->app.store(nullptr, std::memory_order_release);
    slot->loop.store(nullptr, std::memory_order_release);
}

}  // namespace zvcast
