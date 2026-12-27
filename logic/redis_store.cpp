#include "redis_store.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <coroutine>
#include <cstdio>
#include <utility>

#include "logging.h"
#include "recent_window.h"
#include "wf_runtime.h"
#include "workflow/RedisMessage.h"
#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

namespace zvcast {
namespace {

std::string PercentEncode(const std::string& s) {
    std::string out;
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            out.push_back(static_cast<char>(c));
        } else {
            char buf[4];
            std::snprintf(buf, sizeof(buf), "%%%02X", c);
            out += buf;
        }
    }
    return out;
}

std::string MakeRedisUrl(const std::string& host, int port,
                         const std::string& password, int db) {
    const std::string auth =
        password.empty() ? "" : fmt::format(":{}@", PercentEncode(password));
    return db > 0 ? fmt::format("redis://{}{}:{}/{}", auth, host, port, db)
                  : fmt::format("redis://{}{}:{}", auth, host, port);
}

// 维护 route:<uid> (HASH conn→comet) 与派生 routecomet:<uid> (STRING 逗号去重)，
// 供 500 人群扇出时一次 MGET 批量取路由。
constexpr const char* kRouteAddScript = R"lua(
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local vals = redis.call('HVALS', KEYS[1])
local seen = {}
local out = {}
for i = 1, #vals do
  local c = vals[i]
  if c and c ~= '' and not seen[c] then
    seen[c] = true
    out[#out + 1] = c
  end
end
redis.call('SET', KEYS[2], table.concat(out, ','))
return 1
)lua";

constexpr const char* kRouteRemoveScript = R"lua(
redis.call('HDEL', KEYS[1], ARGV[1])
local vals = redis.call('HVALS', KEYS[1])
local seen = {}
local out = {}
for i = 1, #vals do
  local c = vals[i]
  if c and c ~= '' and not seen[c] then
    seen[c] = true
    out[#out + 1] = c
  end
end
if #out == 0 then
  redis.call('DEL', KEYS[2])
else
  redis.call('SET', KEYS[2], table.concat(out, ','))
end
return 1
)lua";

std::string TokenKey(const std::string& token) { return "token:" + token; }
std::string RouteKey(int64_t uid) { return fmt::format("route:{}", uid); }
std::string RouteCometKey(int64_t uid) { return fmt::format("routecomet:{}", uid); }
std::string SeqKey(const std::string& sid) { return "session:" + sid + ":seq"; }
std::string SeqCeilKey(const std::string& sid) {
    return "session:" + sid + ":ceil";
}

// 号段内发号：KEYS[1]=seq, KEYS[2]=ceil。
// 返回 {1, new_seq} 成功；{0, current_seq} 需要向 MySQL 预租或补 ceil；
// 状态缺失（seq/ceil 任一不存在）也返回 {0, existing_seq_or_0}。
constexpr const char* kSeqTryNextScript = R"lua(
local seq_raw = redis.call('GET', KEYS[1])
local ceil_raw = redis.call('GET', KEYS[2])
if not seq_raw or not ceil_raw then
  local cur = 0
  if seq_raw then
    cur = tonumber(seq_raw) or 0
  end
  return {0, cur}
end
local seq = tonumber(seq_raw)
local ceil = tonumber(ceil_raw)
if not seq or seq <= 0 or not ceil then
  return {0, 0}
end
if seq < ceil then
  local n = redis.call('INCR', KEYS[1])
  return {1, n}
end
return {0, seq}
)lua";

// 应用 MySQL 预租号段：KEYS[1]=seq, KEYS[2]=ceil,
// ARGV[1]=previous_high, ARGV[2]=new_high。
// seq 丢了：从 previous_high（MySQL 持久水位）之后续号，绝不从 0/1 重发。
constexpr const char* kSeqApplyLeaseScript = R"lua(
local old_high = tonumber(ARGV[1])
local new_high = tonumber(ARGV[2])
if not old_high or not new_high or new_high <= old_high then
  return {0, 0}
end
local seq_raw = redis.call('GET', KEYS[1])
local ceil_raw = redis.call('GET', KEYS[2])
local seq = nil
if seq_raw then
  seq = tonumber(seq_raw)
end
if not seq_raw or not seq or seq <= 0 then
  redis.call('SET', KEYS[1], tostring(old_high))
  redis.call('SET', KEYS[2], tostring(new_high))
  local n = redis.call('INCR', KEYS[1])
  return {1, n}
end
local ceil = 0
if ceil_raw then
  ceil = tonumber(ceil_raw) or 0
end
if new_high > ceil then
  ceil = new_high
  redis.call('SET', KEYS[2], tostring(ceil))
end
if seq < ceil then
  local n = redis.call('INCR', KEYS[1])
  return {1, n}
end
return {0, seq}
)lua";
std::string HotKey(const std::string& sid) { return "hotmsg:" + sid; }
std::string RecentKey(const std::string& sid) {
    return "session:" + sid + ":recent";
}
std::string RecentAckedKey(const std::string& sid) {
    return "session:" + sid + ":recent_acked";
}

// 写近期窗口：同 msg_seq 先删旧成员再 ZADD，保证覆盖旧内容。
constexpr const char* kRecentAddScript = R"lua(
local key = KEYS[1]
local score = ARGV[1]
redis.call('ZREMRANGEBYSCORE', key, score, score)
redis.call('ZADD', key, score, ARGV[2])
return 1
)lua";

// 按已落盘水位裁窗：KEYS[1]=recent, KEYS[2]=recent_acked
// ARGV[1]=persisted_seq, ARGV[2]=keep。
// 用 GREATEST 抬高 acked 后，只删 score <= acked - keep；未落盘消息
// （score > acked）永远保留，因此 Job 积压时窗口自动拉长兜住全部未落盘消息。
constexpr const char* kRecentAckTrimScript = R"lua(
local recent = KEYS[1]
local acked_key = KEYS[2]
local max_seq = tonumber(ARGV[1])
local keep = tonumber(ARGV[2])
if not max_seq or max_seq <= 0 then
  return {0, 0}
end
local old = tonumber(redis.call('GET', acked_key)) or 0
local acked = old
if max_seq > acked then
  acked = max_seq
  redis.call('SET', acked_key, tostring(acked))
end
local upper = 0
if keep and keep > 0 and acked > keep then
  upper = acked - keep
end
if upper > 0 then
  redis.call('ZREMRANGEBYSCORE', recent, '-inf', upper)
end
return {acked, upper}
)lua";
std::string HotUserKey(int64_t uid) { return fmt::format("hot:user:{}", uid); }
std::string ReadCacheKey(int64_t uid) { return fmt::format("read:{}", uid); }
std::string ReadSeqKey(const std::string& sid, int64_t uid) {
    return "read_seq:" + sid + ":uid:" + std::to_string(uid);
}

// 单会话已读游标只升不降：key 不存在时初始化，否则仅当新值更大才覆盖。
constexpr const char* kReadSeqSetScript = R"lua(
local key = KEYS[1]
local val = tonumber(ARGV[1])
if not val or val < 0 then
  return {0, 0}
end
local raw = redis.call('GET', key)
local cur = nil
if raw then
  cur = tonumber(raw)
end
if not cur then
  redis.call('SET', key, tostring(val))
  return {1, val}
end
if val > cur then
  redis.call('SET', key, tostring(val))
  return {1, val}
end
return {1, cur}
)lua";
std::string AdminKey(int64_t uid) { return fmt::format("admin:{}", uid); }
std::string LoginFailAccountKey(const std::string& account) {
    return "login:fail:acct:" + account;
}
std::string LoginLockAccountKey(const std::string& account) {
    return "login:lock:acct:" + account;
}
std::string LoginFailIpKey(const std::string& ip) {
    return "login:fail:ip:" + ip;
}
std::string LoginLockIpKey(const std::string& ip) {
    return "login:lock:ip:" + ip;
}
std::string SpecialSeqKey(const std::string& sid) {
    return "special:" + sid;
}
std::string RecallUserKey(int64_t uid) {
    return fmt::format("recall:user:{}", uid);
}
std::string IdempKey(int64_t uid, const std::string& client_msg_id) {
    return "idemp:" + std::to_string(uid) + ":" + client_msg_id;
}

// 消息幂等 Claim：KEYS[1]=idemp:{uid}:{cid}
// ARGV[1]=fingerprint, ARGV[2]=owner, ARGV[3]=pending_ttl_sec
// 返回 {code, owner, packed}：0=CLAIMED, 1=CONFLICT, 2=IN_FLIGHT,
// 3=PREPARED, 4=DONE。
constexpr const char* kIdempClaimScript = R"lua(
local key = KEYS[1]
local fp = ARGV[1]
local owner = ARGV[2]
local ttl = tonumber(ARGV[3])
local cur = redis.call('HMGET', key, 'state', 'fingerprint', 'owner', 'packed')
local state = cur[1]
if not state then
  redis.call('HSET', key, 'state', 'CLAIMED', 'fingerprint', fp,
             'owner', owner)
  redis.call('EXPIRE', key, ttl)
  return {0, owner, ''}
end
if (cur[2] or '') ~= fp then
  return {1, '', ''}
end
if state == 'CLAIMED' then
  return {2, '', ''}
elseif state == 'PREPARED' then
  return {3, cur[3] or '', cur[4] or ''}
elseif state == 'DONE' then
  return {4, cur[3] or '', cur[4] or ''}
end
return {1, '', ''}
)lua";

// Prepare：KEYS[1]=idemp key
// ARGV[1]=owner, ARGV[2]=packed, ARGV[3]=pending_ttl_sec
constexpr const char* kIdempPrepareScript = R"lua(
local cur = redis.call('HMGET', KEYS[1], 'state', 'owner')
if cur[1] == 'CLAIMED' and cur[2] == ARGV[1] then
  redis.call('HSET', KEYS[1], 'state', 'PREPARED', 'packed', ARGV[2])
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
  return 1
end
return 0
)lua";

// Complete：KEYS[1]=idemp key
// ARGV[1]=owner, ARGV[2]=packed, ARGV[3]=done_ttl_sec
constexpr const char* kIdempCompleteScript = R"lua(
local cur = redis.call('HMGET', KEYS[1], 'state', 'owner')
if cur[1] == 'DONE' then
  return 1
end
if cur[1] == 'PREPARED' and cur[2] == ARGV[1] then
  redis.call('HSET', KEYS[1], 'state', 'DONE', 'packed', ARGV[2])
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
  return 1
end
return 0
)lua";

// Abort：仅当状态仍为 CLAIMED 且 owner 相等时删除 key。
// 严禁对 session:{sid}:seq 执行 DECR（序号只增不减）。
constexpr const char* kIdempAbortScript = R"lua(
local cur = redis.call('HMGET', KEYS[1], 'state', 'owner')
if cur[1] == 'CLAIMED' and cur[2] == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
)lua";

constexpr int64_t kHotMaxSessions = 2048;

// 热窗口写：KEYS[1]=hotmsg:<sid>, KEYS[2]/[3]=hot:user:<uid1>/<uid2>
// ARGV: 1=msg_seq, 2=消息 JSON, 3=hot_max, 4=now_ms, 5=session_id, 6=user_max
// 单 key 字符串里按 seq 升序存 "seq\tjson" 行，读侧用一次 MGET 批量取。
constexpr const char* kHotAddScript = R"lua(
local key = KEYS[1]
local seq = tonumber(ARGV[1])
local msg = ARGV[2]
local maxn = tonumber(ARGV[3])
local raw = redis.call('GET', key)
local lines = {}
if raw and #raw > 0 then
  local pos = 1
  local n = #raw
  while pos <= n do
    local nl = string.find(raw, '\n', pos, true)
    if nl then
      lines[#lines + 1] = string.sub(raw, pos, nl - 1)
      pos = nl + 1
    else
      lines[#lines + 1] = string.sub(raw, pos)
      break
    end
  end
end
local rec = tostring(seq) .. '\t' .. msg
local insert_at = #lines + 1
for i = #lines, 1, -1 do
  local s = tonumber(string.match(lines[i], '^(%d+)\t'))
  if s == seq then
    insert_at = 0
    break
  end
  if s and s < seq then
    break
  end
  insert_at = i
end
if insert_at ~= 0 then
  table.insert(lines, insert_at, rec)
end
if maxn > 0 and #lines > maxn then
  local trimmed = {}
  local first = #lines - maxn + 1
  for i = first, #lines do
    trimmed[#trimmed + 1] = lines[i]
  end
  lines = trimmed
end
redis.call('SET', key, table.concat(lines, '\n'))
local now = ARGV[4]
local sid = ARGV[5]
local umax = tonumber(ARGV[6])
if KEYS[2] ~= '' then
  redis.call('ZADD', KEYS[2], now, sid)
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -(umax + 1))
end
if KEYS[3] ~= '' and KEYS[3] ~= KEYS[2] then
  redis.call('ZADD', KEYS[3], now, sid)
  redis.call('ZREMRANGEBYRANK', KEYS[3], 0, -(umax + 1))
end
return #lines
)lua";

// 热窗口撤回替换：KEYS[1]=hotmsg:<sid>，ARGV: 1=seq, 2=recalled JSON, 3=hot_max。
// 找到同 seq 的行则替换；找不到则按 seq 升序插入。
constexpr const char* kHotRecallScript = R"lua(
local key = KEYS[1]
local seq = tonumber(ARGV[1])
local msg = ARGV[2]
local maxn = tonumber(ARGV[3])
local raw = redis.call('GET', key)
local lines = {}
if raw and #raw > 0 then
  local pos = 1
  local n = #raw
  while pos <= n do
    local nl = string.find(raw, '\n', pos, true)
    if nl then
      lines[#lines + 1] = string.sub(raw, pos, nl - 1)
      pos = nl + 1
    else
      lines[#lines + 1] = string.sub(raw, pos)
      break
    end
  end
end
local rec = tostring(seq) .. '\t' .. msg
local found = false
for i = 1, #lines do
  local s = tonumber(string.match(lines[i], '^(%d+)\t'))
  if s == seq then
    lines[i] = rec
    found = true
    break
  end
end
if not found then
  local insert_at = #lines + 1
  for i = #lines, 1, -1 do
    local s = tonumber(string.match(lines[i], '^(%d+)\t'))
    if s and s < seq then
      break
    end
    insert_at = i
  end
  table.insert(lines, insert_at, rec)
end
if maxn > 0 and #lines > maxn then
  local trimmed = {}
  local first = #lines - maxn + 1
  for i = first, #lines do
    trimmed[#trimmed + 1] = lines[i]
  end
  lines = trimmed
end
redis.call('SET', key, table.concat(lines, '\n'))
return found and 1 or 2
)lua";

// 多实例全局令牌桶：KEYS[1]=限流 key；ARGV[1]=burst, ARGV[2]=rate/s, ARGV[3]=idle ttl ms
constexpr const char* kRateLimitScript = R"lua(
local key = KEYS[1]
local burst = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local data = redis.call('HMGET', key, 'tokens', 'last')
local tokens = tonumber(data[1])
local last = tonumber(data[2])
if not tokens or not last then
  tokens = burst
  last = now
elseif now > last then
  tokens = math.min(burst, tokens + (now - last) / 1000.0 * rate)
  last = now
end
local allowed = 0
local retry = 0
if tokens >= 1.0 then
  tokens = tokens - 1.0
  allowed = 1
else
  retry = math.ceil((1.0 - tokens) / rate * 1000.0)
  if retry < 1 then retry = 1 end
end
redis.call('HSET', key, 'tokens', tostring(tokens), 'last', tostring(last))
redis.call('PEXPIRE', key, ttl)
return {allowed, retry}
)lua";

// 登录失败计数 + 锁定：KEYS[1]/[2]=fail acct/ip，KEYS[3]/[4]=lock acct/ip
// ARGV[1]=fail_max, ARGV[2]=lock_seconds, ARGV[3]=lock_until_ms
constexpr const char* kLoginFailureScript = R"lua(
local function bump(fail_key, lock_key)
  local n = redis.call('INCR', fail_key)
  if n == 1 then
    redis.call('EXPIRE', fail_key, tonumber(ARGV[2]))
  end
  if n >= tonumber(ARGV[1]) then
    redis.call('SET', lock_key, ARGV[3], 'EX', ARGV[2])
    redis.call('DEL', fail_key)
  end
  return n
end
bump(KEYS[1], KEYS[3])
bump(KEYS[2], KEYS[4])
return 1
)lua";

// 撤回序号登记：KEYS[1]=special:<sid>, KEYS[2..n]=recall:user:<uid>（单聊 2 个，群聊为全体成员）
// ARGV[1]=target_seq, ARGV[2]=control_seq, ARGV[3]=session_id
constexpr const char* kRecordRecallScript = R"lua(
local special = KEYS[1]
redis.call('ZADD', special, ARGV[1], ARGV[1])
redis.call('ZADD', special, ARGV[2], ARGV[2])
for i = 2, #KEYS do
  redis.call('SADD', KEYS[i], ARGV[3])
end
return 1
)lua";

struct HotRecord {
    int64_t seq{0};
    std::string json;
};

std::vector<HotRecord> ParseHotRecords(const std::string& raw) {
    std::vector<HotRecord> out;
    size_t pos = 0;
    while (pos < raw.size()) {
        const size_t nl = raw.find('\n', pos);
        const size_t line_end = (nl == std::string::npos) ? raw.size() : nl;
        const size_t tab = raw.find('\t', pos);
        if (tab != std::string::npos && tab < line_end) {
            int64_t seq = 0;
            bool ok = tab > pos;
            for (size_t i = pos; i < tab; ++i) {
                const char c = raw[i];
                if (c < '0' || c > '9') {
                    ok = false;
                    break;
                }
                seq = seq * 10 + (c - '0');
            }
            if (ok && seq > 0) {
                out.push_back({seq, raw.substr(tab + 1, line_end - tab - 1)});
            }
        }
        if (nl == std::string::npos) break;
        pos = nl + 1;
    }
    return out;
}

int64_t ReplyInt(const RedisReply& reply) {
    if (reply.is_integer()) return reply.integer();
    if (!reply.is_string()) return 0;
    const auto piece = reply.data();
    try {
        return std::stoll(piece.s);
    } catch (...) {
        return 0;
    }
}

}  // namespace

bool RedisStore::Init(const Options& opt) {
    InitWorkflowRuntime();
    url_ = MakeRedisUrl(opt.host, opt.port, opt.password, opt.db);
    timeout_ms_ = opt.timeout_ms > 0 ? opt.timeout_ms : 2000;
    hot_max_messages_ = opt.hot_max_messages > 0 ? opt.hot_max_messages : 500;

    // 启动期唯一允许的同步等待：PING 通了才算就绪。
    WFFacilities::WaitGroup wg(1);
    bool ok = false;
    auto* task = WFTaskFactory::create_redis_task(url_, 1, [&](WFRedisTask* t) {
        protocol::RedisValue v;
        if (t->get_state() == WFT_STATE_SUCCESS) t->get_resp()->get_result(v);
        ok = t->get_state() == WFT_STATE_SUCCESS && !v.is_error();
        wg.done();
    });
    task->get_req()->set_request("PING", {});
    task->set_receive_timeout(timeout_ms_);
    task->set_send_timeout(timeout_ms_);
    task->start();
    wg.wait();
    if (!ok) {
        LOG_ERROR("Redis PING failed: {}:{}", opt.host, opt.port);
        url_.clear();
        return false;
    }
    LOG_INFO("RedisStore ready at {}:{}", opt.host, opt.port);
    return true;
}

// 一次 WFRedisTask 的 awaiter：await_suspend 里建任务、挂到调用方 series，
// 任务回调里 resume。回调只捕获 this。不可移动：回调里存的是 this。
// （GCC 11 对「协程里 co_await 一个捕获协程局部变量的泛型 lambda」会 ICE，
// 所以这里不用 co::Await，手写 awaiter。）
struct RedisTaskAwaiter {
    const std::string& url;
    const std::string& cmd;
    const std::vector<std::string>& params;
    int timeout_ms;
    SeriesWork* series;

    bool pushed{false};  // false = 没挂上 series，回调不会来
    int state{WFT_STATE_UNDEFINED};
    int error{0};
    protocol::RedisValue value;  // 回调里拷出；回调返回后任务即被删除
    std::coroutine_handle<> handle;
    std::atomic<bool> arrived{false};  // 回调与 await_suspend 谁后到谁 resume

    RedisTaskAwaiter(const std::string& u, const std::string& c,
                     const std::vector<std::string>& p, int t, SeriesWork* s)
        : url(u), cmd(c), params(p), timeout_ms(t), series(s) {}
    RedisTaskAwaiter(const RedisTaskAwaiter&) = delete;
    RedisTaskAwaiter& operator=(const RedisTaskAwaiter&) = delete;

    bool await_ready() const noexcept { return false; }
    bool await_suspend(std::coroutine_handle<> h) {
        handle = h;
        auto* task = WFTaskFactory::create_redis_task(url, 1, [this](WFRedisTask* t) {
            state = t->get_state();
            error = t->get_error();
            if (state == WFT_STATE_SUCCESS) t->get_resp()->get_result(value);
            if (arrived.exchange(true, std::memory_order_acq_rel)) handle.resume();
        });
        task->get_req()->set_request(cmd, params);
        task->set_receive_timeout(timeout_ms);
        task->set_send_timeout(timeout_ms);
        if (!series_push(series, task)) return false;  // 不挂起，按失败继续
        pushed = true;
        return !arrived.exchange(true, std::memory_order_acq_rel);
    }
    void await_resume() const noexcept {}
};

// 一条命令。series 为空时任务被 dismiss、回调不会来，按失败返回。
co::Task<RedisStore::CmdResult> RedisStore::Exec(SeriesWork* cur, const Cmd* cmd) {
    if (url_.empty() || !cur) co_return CmdResult{};
    RedisTaskAwaiter task(url_, cmd->name, cmd->params, timeout_ms_, cur);
    co_await task;
    if (!task.pushed) co_return CmdResult{};
    if (task.state != WFT_STATE_SUCCESS) {
        LOG_ERROR("Redis task failed cmd={} state={} error={}", cmd->name, task.state,
                  task.error);
        co_return CmdResult{};
    }
    CmdResult r;
    r.ok = !task.value.is_error();
    if (!r.ok) LOG_ERROR("Redis error cmd={}: {}", cmd->name, task.value.string_value());
    r.reply = RedisReply(std::move(task.value));
    co_return r;
}

co::Task<bool> RedisStore::SetToken(SeriesWork* cur, std::string token,
                                    int64_t user_id, int ttl_seconds) {
    const Cmd cmd{"SETEX",
                  {TokenKey(token), std::to_string(ttl_seconds), std::to_string(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<int64_t> RedisStore::GetUserIdByToken(SeriesWork* cur, std::string token) {
    if (token.empty()) co_return 0;
    const Cmd cmd{"GET", {TokenKey(token)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || r.reply.is_nil()) co_return 0;
    const int64_t uid = ReplyInt(r.reply);
    co_return uid > 0 ? uid : 0;
}

co::Task<bool> RedisStore::AddRoute(SeriesWork* cur, int64_t user_id,
                                    std::string conn_id, std::string comet_id) {
    if (user_id <= 0 || conn_id.empty() || comet_id.empty()) co_return false;
    const Cmd cmd{"EVAL",
                  {kRouteAddScript, "2", RouteKey(user_id),
                   RouteCometKey(user_id), std::move(conn_id),
                   std::move(comet_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::RemoveRoute(SeriesWork* cur, int64_t user_id,
                                       std::string conn_id) {
    if (user_id <= 0 || conn_id.empty()) co_return false;
    const Cmd cmd{"EVAL",
                  {kRouteRemoveScript, "2", RouteKey(user_id),
                   RouteCometKey(user_id), std::move(conn_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetUserRoutes(
    SeriesWork* cur, int64_t user_id) {
    const Cmd cmd{"HVALS", {RouteKey(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> comets;
    comets.reserve(r.reply.size());
    for (size_t i = 0; i < r.reply.size(); ++i) {
        std::string c = r.reply[i].data().s;
        if (!c.empty()) comets.push_back(std::move(c));
    }
    // 同一用户多条连接可能在同一台 Comet：每台只推一次。
    std::sort(comets.begin(), comets.end());
    comets.erase(std::unique(comets.begin(), comets.end()), comets.end());
    co_return comets;
}

co::Task<std::optional<std::unordered_map<int64_t, std::vector<std::string>>>>
RedisStore::GetUserRoutesBatch(SeriesWork* cur, std::vector<int64_t> user_ids) {
    std::sort(user_ids.begin(), user_ids.end());
    user_ids.erase(std::unique(user_ids.begin(), user_ids.end()),
                   user_ids.end());
    user_ids.erase(std::remove_if(user_ids.begin(), user_ids.end(),
                                  [](int64_t uid) { return uid <= 0; }),
                   user_ids.end());
    std::unordered_map<int64_t, std::vector<std::string>> out;
    if (user_ids.empty()) co_return out;
    std::vector<std::string> params;
    params.reserve(user_ids.size() + 1);
    for (int64_t uid : user_ids) params.push_back(RouteCometKey(uid));
    const Cmd cmd{"MGET", std::move(params)};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    for (size_t i = 0; i < user_ids.size(); ++i) {
        std::vector<std::string> comets;
        if (i < r.reply.size() && r.reply[i].is_string()) {
            const std::string raw = r.reply[i].data().s;
            size_t pos = 0;
            while (pos < raw.size()) {
                const size_t comma = raw.find(',', pos);
                const size_t end =
                    comma == std::string::npos ? raw.size() : comma;
                if (end > pos) comets.push_back(raw.substr(pos, end - pos));
                if (comma == std::string::npos) break;
                pos = comma + 1;
            }
        }
        // 离线用户没有 routecomet（MGET 返回 nil）视为无在线路由；不做逐用户回退，
        // 否则 500 人群离线多时会退化成 500 次串行 Redis 往返。
        out.emplace(user_ids[i], std::move(comets));
    }
    co_return out;
}

co::Task<int64_t> RedisStore::GetSessionSeq(SeriesWork* cur,
                                            std::string session_id) {
    if (session_id.empty()) co_return 0;
    const Cmd cmd{"GET", {SeqKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || r.reply.is_nil()) co_return 0;
    co_return ReplyInt(r.reply);
}

co::Task<std::optional<int64_t>> RedisStore::PeekSessionIssuedSeq(
    SeriesWork* cur, std::string session_id) {
    if (session_id.empty()) co_return int64_t{0};
    const Cmd cmd{"GET", {SeqKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) co_return std::nullopt;
    if (r.reply.is_nil()) co_return int64_t{0};
    const int64_t seq = ReplyInt(r.reply);
    co_return seq > 0 ? seq : 0;
}

co::Task<int64_t> RedisStore::IncrSessionSeq(SeriesWork* cur,
                                             std::string session_id) {
    const Cmd cmd{"INCR", {SeqKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_integer()) co_return 0;
    co_return r.reply.integer();
}

co::Task<RedisStore::SeqStepResult> RedisStore::TryNextSessionSeq(
    SeriesWork* cur, std::string session_id) {
    SeqStepResult out;
    if (session_id.empty()) co_return out;
    const Cmd cmd{"EVAL",
                  {kSeqTryNextScript, "2", SeqKey(session_id),
                   SeqCeilKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 2) co_return out;
    const int64_t code = r.reply[0].is_integer()
                             ? r.reply[0].integer()
                             : ReplyInt(r.reply[0]);
    const int64_t value = r.reply[1].is_integer()
                              ? r.reply[1].integer()
                              : ReplyInt(r.reply[1]);
    if (code == 1) {
        out.status = SeqStepResult::Status::kIssued;
        out.seq = value;
    } else if (code == 0) {
        out.status = SeqStepResult::Status::kNeedLease;
        out.seq = value;
    }
    co_return out;
}

co::Task<RedisStore::SeqApplyResult> RedisStore::ApplySessionLeaseAndNext(
    SeriesWork* cur, std::string session_id, int64_t previous_high,
    int64_t new_high) {
    SeqApplyResult out;
    if (session_id.empty() || new_high <= previous_high ||
        previous_high < 0) {
        co_return out;
    }
    const Cmd cmd{"EVAL",
                  {kSeqApplyLeaseScript, "2", SeqKey(session_id),
                   SeqCeilKey(session_id), std::to_string(previous_high),
                   std::to_string(new_high)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 2) co_return out;
    const int64_t code = r.reply[0].is_integer()
                             ? r.reply[0].integer()
                             : ReplyInt(r.reply[0]);
    const int64_t value = r.reply[1].is_integer()
                              ? r.reply[1].integer()
                              : ReplyInt(r.reply[1]);
    if (code == 1) {
        out.status = SeqApplyResult::Status::kIssued;
        out.seq = value;
    } else if (code == 0) {
        out.status = SeqApplyResult::Status::kRetry;
    }
    co_return out;
}

co::Task<bool> RedisStore::AddRecentMessage(SeriesWork* cur,
                                            std::string session_id,
                                            int64_t msg_seq,
                                            std::string packed) {
    if (session_id.empty() || msg_seq <= 0 || packed.empty()) co_return false;
    const Cmd cmd{"EVAL",
                  {kRecentAddScript, "1", RecentKey(session_id),
                   std::to_string(msg_seq), std::move(packed)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("recent add failed session={} seq={}", session_id, msg_seq);
    }
    co_return r.ok;
}

co::Task<bool> RedisStore::RemoveRecentMessage(SeriesWork* cur,
                                               std::string session_id,
                                               int64_t msg_seq) {
    if (session_id.empty() || msg_seq <= 0) co_return false;
    const Cmd cmd{"ZREMRANGEBYSCORE",
                  {RecentKey(session_id), std::to_string(msg_seq),
                   std::to_string(msg_seq)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>>
RedisStore::ListRecentMessages(SeriesWork* cur, std::string session_id,
                               int64_t anchor_seq, int limit) {
    if (session_id.empty()) co_return std::vector<std::string>{};
    if (limit <= 0) limit = 20;
    std::vector<std::string> params;
    params.reserve(6);
    params.push_back(RecentKey(session_id));
    if (anchor_seq > 0) {
        params.push_back("(" + std::to_string(anchor_seq));
    } else {
        params.push_back("+inf");
    }
    params.push_back("-inf");
    params.push_back("LIMIT");
    params.push_back("0");
    params.push_back(std::to_string(limit));
    const Cmd cmd{"ZREVRANGEBYSCORE", std::move(params)};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> out;
    out.reserve(r.reply.size());
    for (size_t i = 0; i < r.reply.size(); ++i) {
        if (r.reply[i].is_string()) out.push_back(r.reply[i].data().s);
    }
    co_return out;
}

co::Task<bool> RedisStore::AckPersistedRecent(SeriesWork* cur,
                                              std::string session_id,
                                              int64_t persisted_seq, int keep) {
    if (session_id.empty() || persisted_seq <= 0 || keep <= 0) co_return false;
    const Cmd cmd{"EVAL",
                  {kRecentAckTrimScript, "2", RecentKey(session_id),
                   RecentAckedKey(session_id), std::to_string(persisted_seq),
                   std::to_string(keep)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 1) {
        LOG_WARN("recent ack trim failed session={} seq={}", session_id,
                 persisted_seq);
        co_return false;
    }
    co_return true;
}

co::Task<bool> RedisStore::AddHotMessage(SeriesWork* cur, std::string session_id,
                                         int64_t msg_seq,
                                         std::string message_json,
                                         int64_t sender_id, int64_t peer_id,
                                         int64_t now_ms) {
    if (session_id.empty() || msg_seq <= 0) co_return false;
    const std::string key = HotKey(session_id);
    const int64_t uid1 = sender_id > 0 ? sender_id : peer_id;
    const int64_t uid2 = peer_id > 0 ? peer_id : uid1;
    const std::string ukey1 = uid1 > 0 ? HotUserKey(uid1) : std::string();
    const std::string ukey2 = uid2 > 0 ? HotUserKey(uid2) : std::string();
    const Cmd cmd{"EVAL",
                  {kHotAddScript,
                   "3",
                   key,
                   ukey1,
                   ukey2,
                   std::to_string(msg_seq),
                   std::move(message_json),
                   std::to_string(hot_max_messages_),
                   std::to_string(now_ms),
                   session_id,
                   std::to_string(kHotMaxSessions)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) LOG_WARN("hot add failed session={} seq={}", session_id, msg_seq);
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetHotSessions(
    SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return std::vector<std::string>{};
    const Cmd cmd{"ZREVRANGE", {HotUserKey(user_id), "0", "-1"}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> sessions;
    sessions.reserve(r.reply.size());
    for (size_t i = 0; i < r.reply.size(); ++i) {
        if (!r.reply[i].is_string()) continue;
        std::string sid = r.reply[i].data().s;
        if (!sid.empty()) sessions.push_back(std::move(sid));
    }
    co_return sessions;
}

co::Task<std::optional<std::map<std::string, RedisStore::HotBatchEntry>>>
RedisStore::GetHotBatch(SeriesWork* cur, std::vector<HotQuery> queries,
                        int limit) {
    if (queries.empty()) co_return std::map<std::string, HotBatchEntry>{};
    if (limit <= 0) limit = 1;
    std::vector<std::string> params;
    params.reserve(queries.size() + 1);
    for (const auto& q : queries) params.push_back(HotKey(q.session_id));
    const Cmd cmd{"MGET", std::move(params)};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;

    std::map<std::string, HotBatchEntry> out;
    for (size_t i = 0; i < queries.size(); ++i) {
        HotBatchEntry entry;
        if (i < r.reply.size() && r.reply[i].is_string()) {
            const std::vector<HotRecord> records =
                ParseHotRecords(r.reply[i].data().s);
            if (!records.empty()) {
                entry.max_seq = records.back().seq;
                const int64_t cursor = queries[i].cursor;
                for (auto it = records.rbegin();
                     it != records.rend() &&
                     static_cast<int>(entry.messages.size()) < limit;
                     ++it) {
                    if (it->seq <= cursor) break;
                    entry.messages.push_back({it->seq, it->json});
                }
            }
        }
        out.emplace(queries[i].session_id, std::move(entry));
    }
    co_return out;
}

co::Task<std::optional<RedisStore::HotRange>> RedisStore::GetHotRangeDesc(
    SeriesWork* cur, std::string session_id, int64_t anchor_seq, int limit) {
    if (limit <= 0) limit = 1;
    const Cmd cmd{"GET", {HotKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) co_return std::nullopt;
    HotRange out;
    if (!r.reply.is_string()) co_return out;
    const std::vector<HotRecord> records = ParseHotRecords(r.reply.data().s);
    if (!records.empty()) out.max_seq = records.back().seq;
    for (auto it = records.rbegin();
         it != records.rend() &&
         static_cast<int>(out.messages.size()) < limit;
         ++it) {
        if (anchor_seq > 0 && it->seq >= anchor_seq) continue;
        out.messages.push_back({it->seq, it->json});
    }
    co_return out;
}

co::Task<int64_t> RedisStore::GetHotLatest(SeriesWork* cur,
                                           std::string session_id) {
    const Cmd cmd{"GET", {HotKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_string()) co_return 0;
    const std::vector<HotRecord> records = ParseHotRecords(r.reply.data().s);
    co_return records.empty() ? 0 : records.back().seq;
}

co::Task<std::optional<RedisStore::SyncCache>> RedisStore::GetSyncCache(
    SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return SyncCache{};
    const Cmd cmd{"HGETALL", {ReadCacheKey(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    SyncCache out;
    for (size_t i = 0; i + 1 < r.reply.size(); i += 2) {
        if (!r.reply[i].is_string() || !r.reply[i + 1].is_string()) continue;
        const std::string field = r.reply[i].data().s;
        if (field == "_loaded") {
            out.reads_loaded = true;
            continue;
        }
        if (field == "_hidden_loaded") {
            out.hidden_loaded = true;
            continue;
        }
        if (field == "_groups_loaded") {
            out.groups_loaded = true;
            continue;
        }
        if (field == "_groups") {
            const std::string raw = r.reply[i + 1].data().s;
            size_t pos = 0;
            while (pos < raw.size()) {
                const size_t comma = raw.find(',', pos);
                const size_t end =
                    comma == std::string::npos ? raw.size() : comma;
                if (end > pos) {
                    try {
                        const int64_t gid = std::stoll(raw.substr(pos, end - pos));
                        if (gid > 0) out.group_gids.push_back(gid);
                    } catch (...) {
                    }
                }
                if (comma == std::string::npos) break;
                pos = comma + 1;
            }
            continue;
        }
        if (field.size() > 2 && field[0] == 'h' && field[1] == ':') {
            const size_t pos = field.rfind(':');
            if (pos == std::string::npos || pos <= 2) continue;
            const std::string sid = field.substr(2, pos - 2);
            int64_t seq = 0;
            try {
                seq = std::stoll(field.substr(pos + 1));
            } catch (...) {
                continue;
            }
            if (seq > 0) out.hidden[sid].insert(seq);
            continue;
        }
        int64_t seq = 0;
        try {
            seq = std::stoll(r.reply[i + 1].data().s);
        } catch (...) {
            seq = 0;
        }
        if (seq > 0) out.reads[field] = seq;
    }
    co_return out;
}

co::Task<std::optional<std::unordered_map<std::string, int64_t>>>
RedisStore::GetReadCache(SeriesWork* cur, int64_t user_id) {
    auto cache = co_await GetSyncCache(cur, user_id);
    if (!cache || !cache->reads_loaded) co_return std::nullopt;
    co_return std::move(cache->reads);
}

co::Task<bool> RedisStore::SaveReadCache(
    SeriesWork* cur, int64_t user_id,
    const std::unordered_map<std::string, int64_t>& read_seqs) {
    if (user_id <= 0) co_return false;
    std::vector<std::string> params;
    params.reserve(read_seqs.size() * 2 + 4);
    params.push_back(ReadCacheKey(user_id));
    for (const auto& [sid, seq] : read_seqs) {
        params.push_back(sid);
        params.push_back(std::to_string(seq));
    }
    params.push_back("_loaded");
    params.push_back("1");
    const Cmd cmd{"HSET", std::move(params)};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::SetReadCache(SeriesWork* cur, int64_t user_id,
                                        std::string session_id,
                                        int64_t read_seq) {
    if (user_id <= 0 || session_id.empty()) co_return false;
    const Cmd cmd{"HSET",
                  {ReadCacheKey(user_id), std::move(session_id),
                   std::to_string(read_seq)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<std::optional<int64_t>> RedisStore::GetReadSeqCache(
    SeriesWork* cur, std::string session_id, int64_t user_id) {
    if (session_id.empty() || user_id <= 0) co_return std::nullopt;
    const Cmd cmd{"GET", {ReadSeqKey(session_id, user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || r.reply.is_nil()) co_return std::nullopt;
    co_return ReplyInt(r.reply);
}

co::Task<std::optional<int64_t>> RedisStore::SetReadSeqMonotonic(
    SeriesWork* cur, std::string session_id, int64_t user_id,
    int64_t read_seq) {
    if (session_id.empty() || user_id <= 0) co_return std::nullopt;
    if (read_seq < 0) read_seq = 0;
    const Cmd cmd{"EVAL",
                  {kReadSeqSetScript, "1", ReadSeqKey(session_id, user_id),
                   std::to_string(read_seq)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 2) co_return std::nullopt;
    const int64_t ok = r.reply[0].is_integer() ? r.reply[0].integer()
                                               : ReplyInt(r.reply[0]);
    if (ok != 1) co_return std::nullopt;
    co_return r.reply[1].is_integer() ? r.reply[1].integer()
                                      : ReplyInt(r.reply[1]);
}


co::Task<std::optional<std::string>> RedisStore::GetHotMessageJson(
    SeriesWork* cur, std::string session_id, int64_t msg_seq) {
    if (session_id.empty() || msg_seq <= 0) co_return std::nullopt;
    const Cmd cmd{"GET", {HotKey(session_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_string()) co_return std::nullopt;
    const std::vector<HotRecord> records = ParseHotRecords(r.reply.data().s);
    for (const auto& rec : records) {
        if (rec.seq == msg_seq) co_return rec.json;
    }
    co_return std::nullopt;
}

co::Task<bool> RedisStore::MarkHotMessageRecalled(SeriesWork* cur,
                                                  std::string session_id,
                                                  int64_t msg_seq,
                                                  std::string recalled_json) {
    if (session_id.empty() || msg_seq <= 0) co_return false;
    const Cmd cmd{"EVAL",
                  {kHotRecallScript,
                   "1",
                   HotKey(session_id),
                   std::to_string(msg_seq),
                   std::move(recalled_json),
                   std::to_string(hot_max_messages_)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("hot mark recalled failed session={} seq={}", session_id,
                 msg_seq);
    }
    co_return r.ok;
}

co::Task<std::optional<RedisStore::HiddenMap>> RedisStore::GetHiddenCache(
    SeriesWork* cur, int64_t user_id) {
    auto cache = co_await GetSyncCache(cur, user_id);
    if (!cache || !cache->hidden_loaded) co_return std::nullopt;
    co_return std::move(cache->hidden);
}

co::Task<bool> RedisStore::SaveHiddenCache(SeriesWork* cur, int64_t user_id,
                                           const HiddenMap& hidden) {
    if (user_id <= 0) co_return false;
    std::vector<std::string> params;
    size_t count = 0;
    for (const auto& [sid, seqs] : hidden) count += seqs.size();
    params.reserve(count * 2 + 4);
    params.push_back(ReadCacheKey(user_id));
    for (const auto& [sid, seqs] : hidden) {
        for (int64_t seq : seqs) {
            params.push_back("h:" + sid + ":" + std::to_string(seq));
            params.push_back("1");
        }
    }
    params.push_back("_hidden_loaded");
    params.push_back("1");
    const Cmd cmd{"HSET", std::move(params)};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::AddHiddenCache(SeriesWork* cur, int64_t user_id,
                                          std::string session_id,
                                          int64_t msg_seq) {
    if (user_id <= 0 || session_id.empty() || msg_seq <= 0) co_return false;
    const Cmd cmd{"HSET", {ReadCacheKey(user_id),
                           "h:" + session_id + ":" + std::to_string(msg_seq),
                           "1"}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::SetAdminFlag(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return false;
    const Cmd cmd{"SET", {AdminKey(user_id), "1"}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::GetAdminFlag(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return false;
    const Cmd cmd{"GET", {AdminKey(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_string()) co_return false;
    co_return r.reply.data().s == "1";
}


co::Task<std::optional<int64_t>> RedisStore::GetLoginLockRemaining(
    SeriesWork* cur, const std::string& account, const std::string& ip,
    int64_t now_ms) {
    const std::string acct = account.empty() ? "-" : account;
    const std::string ip_key = ip.empty() ? "-" : ip;
    const Cmd cmd{"MGET", {LoginLockAccountKey(acct), LoginLockIpKey(ip_key)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    int64_t remaining = 0;
    const size_t n = std::min<size_t>(r.reply.size(), 2);
    for (size_t i = 0; i < n; ++i) {
        int64_t until_ms = 0;
        if (r.reply[i].is_string()) {
            try {
                until_ms = std::stoll(r.reply[i].data().s);
            } catch (...) {
                until_ms = 0;
            }
        } else if (r.reply[i].is_integer()) {
            until_ms = r.reply[i].integer();
        }
        if (until_ms > now_ms) {
            remaining = std::max(remaining, until_ms - now_ms);
        }
    }
    co_return remaining;
}

co::Task<bool> RedisStore::RecordLoginFailure(SeriesWork* cur,
                                              const std::string& account,
                                              const std::string& ip,
                                              int fail_max,
                                              int lock_seconds,
                                              int64_t now_ms) {
    const std::string acct = account.empty() ? "-" : account;
    const std::string ip_key = ip.empty() ? "-" : ip;
    if (fail_max <= 0 || lock_seconds <= 0) co_return true;
    const int64_t until_ms =
        now_ms + static_cast<int64_t>(lock_seconds) * 1000;
    const Cmd cmd{
        "EVAL",
        {kLoginFailureScript,
         "4",
         LoginFailAccountKey(acct),
         LoginFailIpKey(ip_key),
         LoginLockAccountKey(acct),
         LoginLockIpKey(ip_key),
         std::to_string(fail_max),
         std::to_string(lock_seconds),
         std::to_string(until_ms)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("record login failure failed account={} ip={}", acct, ip_key);
    }
    co_return r.ok;
}

co::Task<bool> RedisStore::ResetLoginFailures(SeriesWork* cur,
                                              const std::string& account,
                                              const std::string& ip) {
    const std::string acct = account.empty() ? "-" : account;
    const std::string ip_key = ip.empty() ? "-" : ip;
    const Cmd cmd{"DEL", {LoginFailAccountKey(acct), LoginFailIpKey(ip_key)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<std::optional<RedisStore::RateLimitDecision>>
RedisStore::ConsumeRateLimit(SeriesWork* cur, std::string key, double burst,
                             double rate_per_sec, int64_t idle_ttl_ms) {
    if (key.empty() || burst <= 0.0 || rate_per_sec <= 0.0) {
        co_return RateLimitDecision{true, 0};
    }
    if (idle_ttl_ms <= 0) idle_ttl_ms = 600000;
    const Cmd cmd{"EVAL",
                  {kRateLimitScript,
                   "1",
                   std::move(key),
                   std::to_string(burst),
                   std::to_string(rate_per_sec),
                   std::to_string(idle_ttl_ms)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 2) {
        co_return std::nullopt;
    }
    RateLimitDecision d;
    d.allowed = r.reply[0].is_integer() && r.reply[0].integer() != 0;
    d.retry_after_ms = r.reply[1].is_integer() ? r.reply[1].integer() : 1;
    co_return d;
}

co::Task<bool> RedisStore::TryAcquireThrottle(SeriesWork* cur, std::string key,
                                              int ttl_seconds) {
    if (key.empty()) co_return false;
    if (ttl_seconds <= 0) ttl_seconds = 1;
    const Cmd cmd{"SET", {std::move(key), "1", "NX", "EX",
                          std::to_string(ttl_seconds)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) co_return false;
    co_return r.reply.is_string() && r.reply.data().s == "OK";
}


co::Task<RedisStore::IdempClaimResult> RedisStore::ClaimIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string fingerprint, std::string owner, int pending_ttl_sec) {
    IdempClaimResult result;
    if (user_id <= 0 || client_msg_id.empty() || fingerprint.empty() ||
        owner.empty()) {
        co_return result;
    }
    if (pending_ttl_sec <= 0) pending_ttl_sec = 30;
    const Cmd cmd{"EVAL",
                  {kIdempClaimScript,
                   "1",
                   IdempKey(user_id, client_msg_id),
                   std::move(fingerprint),
                   std::move(owner),
                   std::to_string(pending_ttl_sec)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 1) co_return result;
    const int64_t code = r.reply[0].is_integer()
                             ? r.reply[0].integer()
                             : ReplyInt(r.reply[0]);
    switch (code) {
        case 0:
            result.status = IdempClaimStatus::kClaimed;
            break;
        case 1:
            result.status = IdempClaimStatus::kConflict;
            break;
        case 2:
            result.status = IdempClaimStatus::kInFlight;
            break;
        case 3:
            result.status = IdempClaimStatus::kPrepared;
            break;
        case 4:
            result.status = IdempClaimStatus::kDone;
            break;
        default:
            co_return IdempClaimResult{};
    }
    if (r.reply.size() >= 3 && r.reply[1].is_string() &&
        r.reply[2].is_string()) {
        result.owner = r.reply[1].data().s;
        result.packed = r.reply[2].data().s;
    } else if (r.reply.size() >= 2 && r.reply[1].is_string()) {
        // CLAIMED 时 Lua 返回 {0, owner, ''}，后面元素可能被空串省略。
        result.owner = r.reply[1].data().s;
    }
    co_return result;
}

co::Task<bool> RedisStore::PrepareIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string owner, std::string packed, int pending_ttl_sec) {
    if (user_id <= 0 || client_msg_id.empty() || owner.empty() ||
        packed.empty()) {
        co_return false;
    }
    if (pending_ttl_sec <= 0) pending_ttl_sec = 30;
    const Cmd cmd{"EVAL",
                  {kIdempPrepareScript,
                   "1",
                   IdempKey(user_id, client_msg_id),
                   std::move(owner),
                   std::move(packed),
                   std::to_string(pending_ttl_sec)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("idemp prepare failed uid={} cid={}", user_id, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

co::Task<bool> RedisStore::CompleteIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string owner, std::string packed, int done_ttl_sec) {
    if (user_id <= 0 || client_msg_id.empty() || owner.empty() ||
        packed.empty()) {
        co_return false;
    }
    if (done_ttl_sec <= 0) done_ttl_sec = 86400;
    const Cmd cmd{"EVAL",
                  {kIdempCompleteScript,
                   "1",
                   IdempKey(user_id, client_msg_id),
                   std::move(owner),
                   std::move(packed),
                   std::to_string(done_ttl_sec)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("idemp complete failed uid={} cid={}", user_id, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

co::Task<bool> RedisStore::AbortIdempotency(SeriesWork* cur, int64_t user_id,
                                            std::string client_msg_id,
                                            std::string owner) {
    if (user_id <= 0 || client_msg_id.empty() || owner.empty()) {
        co_return false;
    }
    const Cmd cmd{"EVAL",
                  {kIdempAbortScript,
                   "1",
                   IdempKey(user_id, client_msg_id),
                   std::move(owner)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("idemp abort failed uid={} cid={}", user_id, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

co::Task<bool> RedisStore::RecordRecallSeqs(SeriesWork* cur,
                                            std::string session_id,
                                            std::vector<int64_t> user_ids,
                                            int64_t target_seq,
                                            int64_t control_seq) {
    if (session_id.empty() || target_seq <= 0 || control_seq <= 0) {
        co_return false;
    }
    std::sort(user_ids.begin(), user_ids.end());
    user_ids.erase(std::unique(user_ids.begin(), user_ids.end()),
                   user_ids.end());
    std::vector<std::string> args;
    args.reserve(user_ids.size() + 5);
    args.push_back(kRecordRecallScript);
    args.push_back(std::to_string(user_ids.size() + 1));
    args.push_back(SpecialSeqKey(session_id));
    for (int64_t uid : user_ids) {
        if (uid > 0) args.push_back(RecallUserKey(uid));
    }
    // 重新计算 numkeys：负数/0 已被过滤，避免与 keys 数量不一致
    const size_t numkeys = args.size() - 2;
    args[1] = std::to_string(numkeys);
    args.push_back(std::to_string(target_seq));
    args.push_back(std::to_string(control_seq));
    args.push_back(session_id);
    const Cmd cmd{"EVAL", std::move(args)};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok) {
        LOG_WARN("record recall seqs failed session={} target={} control={}",
                 session_id, target_seq, control_seq);
    }
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>>
RedisStore::GetRecallSessions(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return std::vector<std::string>{};
    const Cmd cmd{"SMEMBERS", {RecallUserKey(user_id)}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> out;
    out.reserve(r.reply.size());
    for (size_t i = 0; i < r.reply.size(); ++i) {
        if (r.reply[i].is_string() && !r.reply[i].data().s.empty()) {
            out.push_back(r.reply[i].data().s);
        }
    }
    co_return out;
}

co::Task<int64_t> RedisStore::CountSpecialSeqsAfter(SeriesWork* cur,
                                                    std::string session_id,
                                                    int64_t after_seq) {
    if (session_id.empty()) co_return 0;
    const Cmd cmd{"ZCOUNT",
                  {SpecialSeqKey(session_id),
                   "(" + std::to_string(after_seq < 0 ? 0 : after_seq),
                   "+inf"}};
    const CmdResult r = co_await Exec(cur, &cmd);
    if (!r.ok || !r.reply.is_integer()) co_return 0;
    co_return r.reply.integer();
}


co::Task<bool> RedisStore::SaveUserGroups(SeriesWork* cur, int64_t user_id,
                                          const std::vector<int64_t>& gids) {
    if (user_id <= 0) co_return false;
    std::string joined;
    for (int64_t gid : gids) {
        if (gid <= 0) continue;
        if (!joined.empty()) joined += ",";
        joined += std::to_string(gid);
    }
    const Cmd cmd{"HSET", {ReadCacheKey(user_id), "_groups", joined,
                           "_groups_loaded", "1"}};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

co::Task<bool> RedisStore::InvalidateUserGroupCache(
    SeriesWork* cur, std::vector<int64_t> user_ids) {
    std::sort(user_ids.begin(), user_ids.end());
    user_ids.erase(std::unique(user_ids.begin(), user_ids.end()),
                   user_ids.end());
    std::vector<std::string> keys;
    keys.reserve(user_ids.size());
    for (int64_t uid : user_ids) {
        if (uid > 0) keys.push_back(ReadCacheKey(uid));
    }
    if (keys.empty()) co_return true;
    const Cmd cmd{"DEL", std::move(keys)};
    const CmdResult r = co_await Exec(cur, &cmd);
    co_return r.ok;
}

}  // namespace zvcast
