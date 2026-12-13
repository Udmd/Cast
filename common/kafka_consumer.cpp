#include "kafka_consumer.h"

#include "kafka_url.h"
#include "logging.h"
#include "wf_runtime.h"

#include "workflow/KafkaDataTypes.h"
#include "workflow/KafkaResult.h"
#include "workflow/WFGlobal.h"
#include "workflow/WFKafkaClient.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"
#include "workflow/kafka_parser.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <memory>
#include <utility>
#include <vector>

namespace zvcast {

// 消费流水线：
//   FetchMore 发起唯一的 fetch → HandleFetch 把 record 拷出来
//   → StartFetch 按 partition 扇出 → ProcessFetch 按 key 合并回调 Handler
//   → 全成功才 FinishFetch(commit=true)。
// commit 必须独立 start()：链回 fetch series 会跟 KafkaClientTask::done 竞态。

struct KafkaConsumer::FetchedRecord {
    std::string topic;
    int partition{0};
    long long offset{0};
    std::string key;
    std::string value;
};

struct KafkaConsumer::FetchState {
    KafkaConsumer* self{nullptr};
    SeriesWork* series{nullptr};  // 当前处理链；commit 不挂在这条上
    // 外层 = 一个 partition 的记录（broker 返回顺序），内层 = 该分区内的消息。
    std::vector<std::vector<FetchedRecord>> groups;
    size_t group_index{0};  // 当前分区
    size_t rec_index{0};    // 当前分区内下标
    // 非空：fanout 子任务结束（成功/失败记到共享 ok）；空：走 FinishFetch。
    std::function<void(bool)> on_done;
};

constexpr int kFetchMsgMaxBytes = 256 * 1024;  // 单分区一次 fetch 上限
// wfkafka 解析截断 batch 的缺陷（见 HandleFetch）：每次 EBADMSG 把单分区上限
// 往下挪一步，截断点落进前一个 batch 的记录区，那种半截 batch 能被正常跳过。
constexpr int kFetchShrinkStep = 128;
constexpr int kFetchShrinkMax = 64 * 1024;

protocol::KafkaConfig MakeConsumerConfig(int fetch_msg_max_bytes = kFetchMsgMaxBytes) {
    protocol::KafkaConfig conf;
    conf.set_client_id("zvcast");
    conf.set_fetch_timeout(500);
    conf.set_fetch_max_bytes(1024 * 1024);
    conf.set_fetch_msg_max_bytes(fetch_msg_max_bytes);
    conf.set_offset_timestamp(KAFKA_TIMESTAMP_EARLIEST);
    conf.set_session_timeout(10000);
    conf.set_rebalance_timeout(10000);
    return conf;
}

// 连续传输层 reset 才重建 WFKafkaClient。ETIMEDOUT 是空闲 fetch，不要算进去。
// 单机压测见 persist 组 error=104 空转 30s、offset 不前进：RetryLater 在转，
// 但同一个坏连接上再 create_kafka_task 仍 reset。push 组可以同时是 LAG=0。
constexpr int kResetStreakRebuild = 8;

bool IsBrokerTransportError(int err) {
    return err == ECONNRESET || err == EPIPE || err == ECONNABORTED ||
           err == ENOTCONN || err == ECONNREFUSED;
}

KafkaConsumer::~KafkaConsumer() { Stop(); }

bool KafkaConsumer::Init(const std::string& brokers, const std::string& group_id,
                         const std::string& topic, Handler callback,
                         const Options& options) {
    InitWorkflowRuntime();
    topic_ = topic;
    callback_ = std::move(callback);
    options_ = options;
    if (options_.max_inflight == 0) options_.max_inflight = 1;
    if (options_.max_batch == 0) options_.max_batch = 1;
    const std::string url = BrokersToKafkaUrl(brokers);
    if (url.empty() || topic.empty() || group_id.empty() || !callback_) {
        LOG_ERROR("KafkaConsumer invalid init args");
        return false;
    }
    url_ = url;
    group_id_ = group_id;
    client_ = std::make_unique<WFKafkaClient>();
    if (client_->init(url_, group_id_) != 0) {
        LOG_ERROR("KafkaConsumer init failed url={} group={}", url_, group_id_);
        client_.reset();
        return false;
    }
    client_->set_config(MakeConsumerConfig());
    LOG_INFO("KafkaConsumer ready topic={} group={}", topic, group_id_);
    return true;
}

void KafkaConsumer::Start() {
    if (!client_ || running_.exchange(true)) return;
    FetchMore();
}

void KafkaConsumer::Stop() {
    running_.store(false);
    if (!client_) return;
    // 先等 inflight 归零再 deinit：FetchMore 在 idle_mu_ 里占坑后，
    // 仍能用活着的 client_ 把任务 start 出去。先 deinit 会和这段窗口打架。
    {
        std::unique_lock<std::mutex> lock(idle_mu_);
        if (!idle_cv_.wait_for(lock, std::chrono::seconds(8), [this] {
                return inflight_.load() == 0;
            })) {
            LOG_ERROR("KafkaConsumer Stop timed out inflight={}",
                      inflight_.load());
        }
    }
    client_->deinit();
    {
        std::unique_lock<std::mutex> lock(idle_mu_);
        idle_cv_.wait_for(lock, std::chrono::seconds(2),
                          [this] { return inflight_.load() == 0; });
    }
    client_.reset();
}

void KafkaConsumer::DecInflight() {
    const size_t prev = inflight_.fetch_sub(1);
    if (prev == 1) {
        std::lock_guard<std::mutex> lock(idle_mu_);
        idle_cv_.notify_all();
    }
}

void KafkaConsumer::FetchMore() {
    {
        std::lock_guard<std::mutex> lock(idle_mu_);
        if (!running_.load() || !client_) return;
        // 一次 fetch 覆盖所有已分配 partition。再开一个会跟未提交 offset 打架。
        // job_max_inflight 是保留旋钮；跨分区并行发生在这一次 fetch 内部。
        if (inflight_.load() >= 1) return;
        inflight_.fetch_add(1);
    }
    const std::string query = fmt::format("api=fetch&topic={}", topic_);
    // 重试次数必须是 0：wfkafka 的 KafkaMessage::encode 只追加不清空，同一个
    // 请求对象重试时会带着第一次的头和体再编一遍，broker 报 InvalidRequest 并断开
    // （docs/cpp/04）。失败交给 RetryLater，用全新任务重发。
    auto* task = client_->create_kafka_task(
        query, 0, [this](WFKafkaTask* t) { HandleFetch(t); });
    task->set_config(MakeConsumerConfig(kFetchMsgMaxBytes - fetch_shrink_.load()));
    task->start();
}

void KafkaConsumer::RetryLater() {
    DecInflight();
    if (!running_.load()) return;
    if (reset_streak_.load() >= kResetStreakRebuild) {
        RebuildClient();
    }
    if (!client_) return;
    auto* timer = WFTaskFactory::create_timer_task(
        200 * 1000, [this](WFTimerTask*) { FetchMore(); });
    timer->start();
}

void KafkaConsumer::RebuildClient() {
    std::lock_guard<std::mutex> lock(idle_mu_);
    if (!running_.load() || inflight_.load() != 0) return;
    if (url_.empty() || group_id_.empty()) return;
    LOG_WARN(
        "KafkaConsumer rebuild client topic={} group={} after {} transport "
        "resets",
        topic_, group_id_, reset_streak_.load());
    if (client_) {
        client_->deinit();
        client_.reset();
    }
    auto next = std::make_unique<WFKafkaClient>();
    if (next->init(url_, group_id_) != 0) {
        LOG_ERROR("KafkaConsumer rebuild init failed url={} group={}", url_,
                  group_id_);
        return;
    }
    next->set_config(MakeConsumerConfig());
    client_ = std::move(next);
    reset_streak_.store(0);
}

void KafkaConsumer::FinishFetch(FetchState* st, bool commit) {
    auto* self = st->self;
    if (commit && self->client_ && self->running_.load()) {
        auto* commit_task = self->client_->create_kafka_task(
            "api=commit", 3, [st, self](WFKafkaTask* t) {
                if (!t || t->get_state() != WFT_STATE_SUCCESS) {
                    LOG_ERROR("Kafka commit failed state={} error={} kerr={}",
                              t ? t->get_state() : -1,
                              t ? t->get_error() : -1,
                              t ? t->get_kafka_error() : -1);
                }
                delete st;
                self->DecInflight();
                if (self->running_.load()) self->FetchMore();
            });
        commit_task->set_config(MakeConsumerConfig());
        for (const auto& g : st->groups) {
            for (const auto& rec : g) {
                commit_task->add_commit_item(rec.topic, rec.partition,
                                             rec.offset);
            }
        }
        // commit 独立 start()：链回 fetch series 会跟 KafkaClientTask::done
        // 竞态（回调 → delete → pop），inflight 卡住 FetchMore 不再跑。
        commit_task->start();
        return;
    }
    delete st;
    self->DecInflight();
    if (self->running_.load() && self->client_) self->FetchMore();
}

void KafkaConsumer::CompleteProcess(FetchState* st, bool ok) {
    if (st->on_done) {
        auto cb = std::move(st->on_done);
        cb(ok);
        return;
    }
    FinishFetch(st, ok);
}

void KafkaConsumer::ProcessFetch(FetchState* st) {
    while (st->group_index < st->groups.size() &&
           st->rec_index >= st->groups[st->group_index].size()) {
        ++st->group_index;
        st->rec_index = 0;
    }
    if (st->group_index >= st->groups.size()) {
        CompleteProcess(st, true);
        return;
    }
    auto& group = st->groups[st->group_index];
    const std::string key = group[st->rec_index].key;
    std::vector<std::string> values;
    size_t took = 0;
    // 同一 partition 内连续相同 key 合成一批；换 key 或达到 max_batch 就停。
    // 这样单聊 session_id 作 key 时，同一会话的多条消息可以一次落盘/推送。
    while (st->rec_index < group.size() && took < options_.max_batch) {
        if (group[st->rec_index].key != key) break;
        values.push_back(group[st->rec_index].value);
        ++st->rec_index;
        ++took;
    }
    callback_(key, values, st->series, [this, st](bool ok) {
        if (!ok) {
            LOG_ERROR("Kafka consumer handler failed, will not commit this fetch");
            CompleteProcess(st, false);
            return;
        }
        if (!series_continue(st->series, [this, st] { ProcessFetch(st); })) {
            CompleteProcess(st, false);
        }
    });
}

void KafkaConsumer::StartFetch(FetchState* st) {
    if (st->groups.size() <= 1) {
        ProcessFetch(st);
        return;
    }
    // 多个 partition：每个分区一条 branch series，ParallelWork 等全部结束再 commit。
    auto ok = std::make_shared<std::atomic<bool>>(true);
    auto* join = make_join_work([st, ok]() {
        st->self->FinishFetch(st, ok->load(std::memory_order_acquire));
    });
    std::vector<FetchState*> parts;
    parts.reserve(st->groups.size());
    for (const auto& g : st->groups) {
        auto* branch = make_branch_series();
        join->add_series(branch);
        auto* part = new FetchState();
        part->self = st->self;
        part->series = branch;
        part->groups.push_back(g);
        part->on_done = [part, ok](bool part_ok) {
            if (!part_ok) ok->store(false, std::memory_order_release);
            delete part;
        };
        parts.push_back(part);
    }
    if (!series_push(st->series, join)) {
        for (auto* part : parts) delete part;
        FinishFetch(st, false);
        return;
    }
    for (auto* part : parts) ProcessFetch(part);
}

void KafkaConsumer::HandleFetch(WFKafkaTask* task) {
    if (!running_.load() || !client_ || !task ||
        task->get_state() != WFT_STATE_SUCCESS) {
        if (task && task->get_state() != WFT_STATE_SUCCESS) {
            const int err = task->get_error();
            if (err == ETIMEDOUT) {
                static std::atomic<int64_t> timeouts{0};
                const int64_t n = timeouts.fetch_add(1) + 1;
                if ((n & (n - 1)) == 0) {  // 1, 2, 4, 8... 次时打一条，免得刷屏
                    LOG_WARN("Kafka fetch timeout topic={} group={} total={}",
                             topic_, group_id_, n);
                }
            } else if (err == EBADMSG) {
                // broker 按字节上限切 fetch 响应，最后一个 record batch 可能被截断。
                // wfkafka 只有读完 61 字节 batch 头之后才判「半截」，切口落在头里
                // 就报 EBADMSG。同一 offset、同一上限每次切在同一处，不挪就永远卡住。
                const int shrink = std::min(
                    fetch_shrink_.load() + kFetchShrinkStep, kFetchShrinkMax);
                fetch_shrink_.store(shrink);
                LOG_WARN("Kafka fetch EBADMSG topic={} group={}, retry with "
                         "partition max bytes {}",
                         topic_, group_id_, kFetchMsgMaxBytes - shrink);
            } else {
                LOG_ERROR("Kafka fetch failed state={} error={} kerr={} msg={}",
                          task->get_state(), err, task->get_kafka_error(),
                          WFGlobal::get_error_string(task->get_state(), err));
                if (IsBrokerTransportError(err)) {
                    reset_streak_.fetch_add(1);
                }
            }
        }
        RetryLater();
        return;
    }
    reset_streak_.store(0);
    fetch_shrink_.store(0);

    std::vector<std::vector<protocol::KafkaRecord*>> raw;
    task->get_result()->fetch_records(raw);
    auto* st = new FetchState();
    st->self = this;
    st->series = series_of(task);
    // WFKafkaTask 回调返回后会被删除，record 的 key/value 指针随之失效，必须先拷贝。
    for (const auto& g : raw) {
        std::vector<FetchedRecord> copied;
        copied.reserve(g.size());
        for (auto* rec : g) {
            if (!rec) continue;
            FetchedRecord out;
            const char* topic = rec->get_topic();
            out.topic = topic ? topic : topic_;
            out.partition = rec->get_partition();
            out.offset = rec->get_offset();
            const void* kp = nullptr;
            size_t kn = 0;
            rec->get_key(&kp, &kn);
            if (kp && kn > 0) {
                out.key.assign(static_cast<const char*>(kp), kn);
            }
            const void* vp = nullptr;
            size_t vn = 0;
            rec->get_value(&vp, &vn);
            if (vp && vn > 0) {
                out.value.assign(static_cast<const char*>(vp), vn);
            }
            copied.push_back(std::move(out));
        }
        if (!copied.empty()) st->groups.push_back(std::move(copied));
    }
    size_t n = 0;
    for (const auto& g : st->groups) n += g.size();
    if (n == 0) {
        delete st;
        DecInflight();
        FetchMore();
        return;
    }
    LOG_INFO("Kafka fetch got {} records topic={}", n, topic_);
    // 不要把 MySQL/业务链回 fetch series：WFKafkaTask::done 会删任务再 pop，
    // 下一项可能被丢掉。独立 timer series 处理，commit 用 start()。
    auto* timer = WFTaskFactory::create_timer_task(0, [st](WFTimerTask* t) {
        st->series = series_of(t);
        st->self->StartFetch(st);
    });
    timer->start();
}

}  // namespace zvcast
