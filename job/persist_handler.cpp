#include "persist_handler.h"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "logging.h"
#include "model.h"
#include "mysql_txn.h"
#include "proto_enums.h"
#include "recent_window.h"
#include "sql/message_sql.h"
#include "sql/session_sql.h"
#include "wf_mysql.h"

namespace zvcast {

namespace {

constexpr int kMysqlDupEntry = 1062;  // ER_DUP_ENTRY：至少一次投递下的重试
constexpr int kMaxRetries = 3;        // 非 dup 的事务失败再跑整段

// 单聊 upsert session.last_msg_seq = GREATEST(...)：只抬 persisted，乱序重投也不回退。
bool BuildUpsertSql(const PushToCometRequest& req, int64_t max_seq,
                    std::string* sql, std::string* err_msg) {
    if (!sql) return false;
    sql->clear();
    const std::string& session_id = req.message().session_id();
    if (req.scene() == SCENE_SINGLE) {
        const auto peers = ParseSingleSessionPeers(session_id);
        if (!peers) {
            if (err_msg)
                *err_msg =
                    fmt::format("invalid single session_id: {}", session_id);
            return false;
        }
        *sql = sql::session::UpsertSingle(session_id, peers->low.value(),
                                          peers->high.value(), max_seq);
        return true;
    }
    if (req.scene() == SCENE_GROUP) {
        const auto gid = ParseGroupSessionId(session_id);
        if (!gid) {
            if (err_msg)
                *err_msg =
                    fmt::format("invalid group session_id: {}", session_id);
            return false;
        }
        *sql = sql::session::UpsertGroup(session_id, *gid, max_seq);
        return true;
    }
    if (req.scene() == SCENE_CHATROOM) {
        int64_t room_id = req.room_id();
        if (room_id <= 0) {
            if (auto parsed = ParseRoomSessionId(session_id)) {
                room_id = parsed->value();
            }
        }
        if (room_id <= 0) {
            if (err_msg)
                *err_msg =
                    fmt::format("invalid room session_id: {}", session_id);
            return false;
        }
        *sql = sql::session::UpsertRoom(session_id, room_id, max_seq);
        return true;
    }
    if (err_msg) *err_msg = "unsupported scene";
    return false;
}

// 一批 INSERT 行；max_seq 取本批最大序号，给 session upsert 用 GREATEST。
std::vector<sql::message::InsertRow> BuildRows(
    const std::vector<PushToCometRequest>& reqs, int64_t* max_seq) {
    std::vector<sql::message::InsertRow> rows;
    rows.reserve(reqs.size());
    int64_t seq = 0;
    for (const auto& req : reqs) {
        const ChatMessage& msg = req.message();
        sql::message::InsertRow row;
        row.session_id = msg.session_id();
        row.msg_seq = msg.msg_seq();
        row.sender_id = msg.sender_id();
        row.msg_type = MsgTypeToString(msg.msg_type());
        row.content_json = msg.content_json();
        row.timestamp_ms = msg.timestamp_ms();
        row.client_msg_id = msg.client_msg_id();
        seq = std::max(seq, row.msg_seq);
        rows.push_back(std::move(row));
    }
    if (max_seq) *max_seq = seq;
    return rows;
}

// 同一事务：可选 upsert session + 多行 INSERT（每段最多 kMaxInsertRows=32）。
std::vector<MySQLTransactionStep> BuildPersistSteps(
    const PushToCometRequest& first, int64_t max_seq,
    const std::vector<sql::message::InsertRow>& rows, std::string* err_msg) {
    std::vector<MySQLTransactionStep> steps;
    std::string upsert;
    if (!BuildUpsertSql(first, max_seq, &upsert, err_msg)) return {};
    if (!upsert.empty()) {
        steps.push_back({"upsert_session", std::move(upsert)});
    }
    size_t offset = 0;
    while (offset < rows.size()) {
        const size_t n =
            std::min(sql::message::kMaxInsertRows, rows.size() - offset);
        MySQLTransactionStep step;
        step.name = "insert_messages";
        step.sql = sql::message::InsertMany(rows, offset, n);
        steps.push_back(std::move(step));
        offset += n;
    }
    return steps;
}

// 撤回控制消息的落盘动作：upsert 目标消息为 recalled=1 / content_json=''。
// 放在 message 行插入之后执行；目标不存在时会插入一条 recalled=1 墓碑行，
// 之后原消息再到达撞主键时保留墓碑，最终状态仍为已撤回。
std::vector<MySQLTransactionStep> BuildRecallSteps(
    const std::vector<PushToCometRequest>& reqs) {
    std::vector<MySQLTransactionStep> steps;
    for (const auto& req : reqs) {
        const ChatMessage& msg = req.message();
        int64_t target_seq = msg.recall_msg_seq();
        if (msg.msg_type() != MSG_TYPE_RECALL && target_seq <= 0) continue;
        if (target_seq <= 0) {
            // 兼容只带了 content_json 的旧记录：从 recall content 里找 target。
            // 正常 Logic 都会填 recall_msg_seq，这里不额外解析。
            continue;
        }
        MySQLTransactionStep step;
        step.name = "recall_target";
        step.sql = sql::message::UpsertRecalled(
            msg.session_id(), target_seq, msg.recall_target_sender_id(),
            msg.recall_target_msg_type(), msg.recall_target_timestamp_ms(),
            msg.recall_target_client_msg_id());
        steps.push_back(std::move(step));
    }
    return steps;
}

struct PersistState;
co::Task<void> AckRecentThenFinish(std::shared_ptr<PersistState> st);

// hop 挂在 PersistState：txn → dup 回退 → 逐条 INSERT。
// insert_one 必须是成员：回调 shared_from_this 保活。不要把步进挂在
// 会过期的局部 shared_ptr<function> 上，否则 SELECT 后 inflight 挂死。
struct PersistState : std::enable_shared_from_this<PersistState> {
    SeriesWork* cur{nullptr};
    std::string mysql_url;
    RedisStore* redis{nullptr};
    int recent_keep{0};
    std::string session_id;
    std::vector<PushToCometRequest> reqs;  // 本批记录（同一 session）
    std::vector<sql::message::InsertRow> rows;
    int64_t max_seq{0};  // 本批最大 seq，upsert GREATEST
    std::function<void(bool)> cb;
    std::vector<MySQLTransactionStep> steps;         // 先整事务，dup 再拆开
    std::vector<MySQLTransactionStep> recall_steps;  // dup 回退时行插入后补跑
    int attempt{0};  // 非 dup 事务失败已重试次数

    void finish(bool ok) {
        auto done = std::move(cb);
        if (done) done(ok);
    }

    // MySQL 事务提交成功后：先按已落盘水位推进 recent_acked 并安全裁窗，
    // 再提交消费 offset。Redis 失败只告警，不阻塞落盘。
    void finish_persisted() {
        if (redis && recent_keep > 0 && max_seq > 0 && !session_id.empty()) {
            co::Spawn(AckRecentThenFinish(shared_from_this()));
            return;
        }
        finish(true);
    }

    void apply_recalls(size_t index) {
        if (index >= recall_steps.size()) {
            finish_persisted();
            return;
        }
        push_mysql_query(
            cur, mysql_url, recall_steps[index].sql,
            [st = shared_from_this(), index](WFMySQLTask*,
                                             const MySQLQueryResult& result) {
                if (!result.success) {
                    LOG_ERROR("[Persist] recall target update failed: {}",
                              result.error_msg);
                    st->finish(false);
                    return;
                }
                st->apply_recalls(index + 1);
            });
    }

    void insert_one(size_t index) {
        if (index >= rows.size()) {
            apply_recalls(0);
            return;
        }
        push_mysql_query(cur, mysql_url, sql::message::Insert(rows[index]),
                         [st = shared_from_this(), index](
                             WFMySQLTask*, const MySQLQueryResult& result) {
                             st->on_insert_one(index, result);
                         });
    }

    void on_insert_one(size_t index, const MySQLQueryResult& result) {
        if (result.success) {
            insert_one(index + 1);
            return;
        }
        if (result.error_code != kMysqlDupEntry) {
            LOG_ERROR("[Persist] one-by-one insert failed: {}",
                      result.error_msg);
            finish(false);
            return;
        }
        const sql::message::InsertRow& dup = rows[index];
        push_mysql_query(cur, mysql_url,
                         sql::message::SelectByPk(dup.session_id, dup.msg_seq),
                         [st = shared_from_this(), index](
                             WFMySQLTask*, const MySQLQueryResult& sel) {
                             st->on_select_dup(index, sel);
                         });
    }

    void on_select_dup(size_t index, const MySQLQueryResult& sel) {
        const sql::message::InsertRow& dup = rows[index];
        if (!sel.success || !sel.has_result_set || sel.rows.empty()) {
            LOG_ERROR(
                "[Persist] duplicate seq but row missing "
                "session={} seq={}",
                dup.session_id, dup.msg_seq);
            finish(false);
            return;
        }
        const auto& cells = sel.rows.front();
        if (cells.size() >= 3) {
            const std::string existing_json = CellStr(cells[0]);
            const int64_t existing_sender = CellI64(cells[1]);
            const std::string existing_client = CellStr(cells[2]);
            const bool existing_recalled =
                cells.size() >= 4 && CellI64(cells[3]) != 0;
            // 已撤回占位行（含“撤回先于原消息落盘”的墓碑）优先：原消息重放
            // 时保留 recalled=1，不覆盖。相同内容重放也按成功处理。
            if (!existing_recalled &&
                (existing_json != dup.content_json ||
                 existing_sender != dup.sender_id ||
                 existing_client != dup.client_msg_id)) {
                // 主键冲突且内容不同：序号被复用。只打日志，不覆盖已有行。
                LOG_ERROR(
                    "[Persist] seq reuse session={} seq={} "
                    "existing_sender={} incoming_sender={}",
                    dup.session_id, dup.msg_seq, existing_sender,
                    dup.sender_id);
            }
        }
        insert_one(index + 1);
    }

    void fallback_dup() {
        std::string upsert;
        std::string upsert_err;
        if (!BuildUpsertSql(reqs.front(), max_seq, &upsert, &upsert_err)) {
            LOG_ERROR("[Persist] fallback upsert SQL failed: {}",
                      upsert_err);
            finish(false);
            return;
        }
        if (upsert.empty()) {
            insert_one(0);
            return;
        }
        push_mysql_query(
            cur, mysql_url, upsert,
            [st = shared_from_this()](WFMySQLTask*, const MySQLQueryResult& r) {
                if (!r.success) {
                    LOG_ERROR("[Persist] fallback upsert failed: {}",
                              r.error_msg);
                    st->finish(false);
                    return;
                }
                st->insert_one(0);
            });
    }

    void run() {
        auto txn_steps = steps;
        push_mysql_transaction(
            cur, mysql_url, std::move(txn_steps),
            [st = shared_from_this()](WFMySQLTask*,
                                      const MySQLTransactionResult& result) {
                st->on_txn(result);
            });
    }

    void on_txn(const MySQLTransactionResult& result) {
        if (result.success) {
            finish_persisted();
            return;
        }
        if (result.error_code == kMysqlDupEntry) {
            // 至少一次投递会撞主键；内容相同当成功，不同打 seq reuse。
            fallback_dup();
            return;
        }
        if (attempt < kMaxRetries) {
            ++attempt;
            LOG_ERROR(
                "[Persist] MySQL persist retry {}/{} batch={} "
                "error: {}",
                attempt, kMaxRetries, reqs.size(), result.error_msg);
            run();
            return;
        }
        LOG_ERROR("[Persist] All retries exhausted, batch={} error: {}",
                  reqs.size(), result.error_msg);
        finish(false);
    }
};

co::Task<void> AckRecentThenFinish(std::shared_ptr<PersistState> st) {
    if (st->redis && st->recent_keep > 0 && st->max_seq > 0 &&
        !st->session_id.empty()) {
        const bool ok = co_await st->redis->AckPersistedRecent(
            st->cur, st->session_id, st->max_seq, st->recent_keep);
        if (!ok) {
            LOG_WARN(
                "[Persist] AckPersistedRecent failed session={} seq={}",
                st->session_id, st->max_seq);
        }
    }
    st->finish(true);
}

}  // namespace

bool PersistHandler::Init() {
    if (cfg_.mysql_host.empty()) {
        LOG_ERROR("[Persist] MySQL host not configured");
        return false;
    }
    mysql_url_ = BuildMysqlUrl(cfg_.mysql_host, cfg_.mysql_port, cfg_.mysql_user,
                               cfg_.mysql_password, cfg_.mysql_db);
    if (cfg_.session_recent_keep > 0) {
        RedisStore::Options ro;
        ro.host = cfg_.redis_host;
        ro.port = cfg_.redis_port;
        ro.password = cfg_.redis_password;
        ro.db = cfg_.redis_db;
        ro.timeout_ms = cfg_.redis_rw_timeout_ms;
        ro.cluster_nodes = cfg_.redis_cluster_nodes;
        if (!redis_.Init(ro)) {
            LOG_ERROR("[Persist] Redis init failed, recent window trim disabled");
            return false;
        }
    }

    KafkaConsumer::Options opts;
    opts.max_batch = static_cast<size_t>(std::max(1, cfg_.job_max_batch));
    const std::string group = fmt::format("{}_persist", cfg_.kafka_consumer_group);
    if (!consumer_.Init(
            cfg_.kafka_brokers, group, cfg_.kafka_push_topic,
            [this](const std::string& /*key*/, const std::vector<std::string>& vs,
                   SeriesWork* cur, KafkaConsumer::Done done) {
                HandleBatch(vs, cur, std::move(done));
            },
            opts)) {
        LOG_ERROR("[Persist] Kafka consumer init failed");
        return false;
    }
    LOG_INFO("[Persist] consumer ready group={}", group);
    return true;
}

void PersistHandler::HandleBatch(const std::vector<std::string>& values,
                                 SeriesWork* cur, KafkaConsumer::Done done) {
    std::vector<PushToCometRequest> reqs;
    reqs.reserve(values.size());
    for (const auto& value : values) {
        PushToCometRequest req;
        if (!req.ParseFromString(value)) {
            LOG_ERROR("[Persist] bad PushToCometRequest, skipped");
            continue;
        }
        // Logic 发送管线拆分出的 push_only 记录只给 Push 组推送，不落盘。
        if (req.push_only()) continue;
        // read_sync / read_receipt / typing 等控制事件不落盘，只有消息记录写 MySQL。
        if (req.kind() != PUSH_KIND_MESSAGE &&
            req.kind() != PUSH_KIND_UNSPECIFIED) {
            continue;
        }
        reqs.push_back(std::move(req));
    }
    if (reqs.empty()) {
        done(true);
        return;
    }

    int64_t max_seq = 0;
    auto rows = BuildRows(reqs, &max_seq);
    std::string err;
    auto steps = BuildPersistSteps(reqs.front(), max_seq, rows, &err);
    if (steps.empty()) {
        LOG_ERROR("[Persist] build SQL failed, batch dropped: {}", err);
        done(true);
        return;
    }
    auto recall_steps = BuildRecallSteps(reqs);
    auto txn_steps = steps;
    for (const auto& rs : recall_steps) txn_steps.push_back(rs);

    auto st = std::make_shared<PersistState>();
    st->cur = cur;
    st->mysql_url = mysql_url_;
    st->redis = cfg_.session_recent_keep > 0 ? &redis_ : nullptr;
    st->recent_keep = cfg_.session_recent_keep;
    st->session_id = reqs.front().message().session_id();
    st->reqs = std::move(reqs);
    st->rows = std::move(rows);
    st->max_seq = max_seq;
    st->steps = std::move(txn_steps);
    st->recall_steps = std::move(recall_steps);
    st->cb = [done = std::move(done)](bool ok) {
        // 没有 DLQ：失败也提交 offset，否则同一条会永远卡住这个分区。
        if (!ok) LOG_ERROR("[Persist] batch dropped after retries");
        done(true);
    };
    st->run();
}

}  // namespace zvcast
