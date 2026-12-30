#include "redis_store.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <coroutine>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <sstream>
#include <strings.h>
#include <type_traits>
#include <utility>

#include "logging.h"
#include "recent_window.h"
#include "redis_slot.h"
#include "wf_runtime.h"
#include "workflow/RedisMessage.h"
#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

namespace zvcast {

// ==================== ScriptSha ====================

ScriptSha::Snapshot ScriptSha::Get() const {
    std::lock_guard<std::mutex> lock(mu_);
    return snap_;
}

void ScriptSha::Set(std::string sha) {
    // 构造全新 const 快照整体替换；旧快照由持有者保活。
    Snapshot next = std::make_shared<const std::string>(std::move(sha));
    std::lock_guard<std::mutex> lock(mu_);
    snap_ = std::move(next);
}

void ScriptSha::ClearIf(const Snapshot& used) {
    if (!used) return;
    std::lock_guard<std::mutex> lock(mu_);
    // 按指针相等比较：只清理自己刚触发 NOSCRIPT 的旧快照，
    // 不误清其它线程刚加载成功的新快照。
    if (snap_.get() == used.get()) snap_.reset();
}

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

// 维护 route:{uid}:conns (HASH conn→comet|fence)、route:{uid}:expiry
// (HASH conn→expire_ms) 与派生 route:{uid}:comets (STRING 逗号去重)。
// 三个 key 共享 {uid} tag；过期时间通过 PEXPIREAT 同步到路由 key 上，
// Comet 被 kill -9 且无人读取时也能在租约窗口内自动消失（G5）。
constexpr const char* kRouteAddScript = R"lua(
local conns, expiry, comets = KEYS[1], KEYS[2], KEYS[3]
local cid, comet, fence, expire_at = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
redis.call('HSET', conns, cid, comet .. '|' .. fence)
redis.call('HSET', expiry, cid, expire_at)
local all = redis.call('HGETALL', conns)
local seen, out, maxexp = {}, {}, 0
for i = 1, #all, 2 do
  local value = all[i + 1]
  local c = string.match(value, '^([^|]+)')
  if c and c ~= '' and not seen[c] then
    seen[c] = true
    out[#out + 1] = c
  end
  local e = tonumber(redis.call('HGET', expiry, all[i])) or 0
  if e > maxexp then maxexp = e end
end
redis.call('SET', comets, table.concat(out, ','))
if maxexp > 0 then
  redis.call('PEXPIREAT', conns, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
  redis.call('PEXPIREAT', comets, maxexp)
end
return 1
)lua";

constexpr const char* kRouteRemoveScript = R"lua(
local conns, expiry, comets = KEYS[1], KEYS[2], KEYS[3]
redis.call('HDEL', conns, ARGV[1])
redis.call('HDEL', expiry, ARGV[1])
local all = redis.call('HGETALL', conns)
local seen, out, maxexp = {}, {}, 0
for i = 1, #all, 2 do
  local value = all[i + 1]
  local c = string.match(value, '^([^|]+)')
  if c and c ~= '' and not seen[c] then
    seen[c] = true
    out[#out + 1] = c
  end
  local e = tonumber(redis.call('HGET', expiry, all[i])) or 0
  if e > maxexp then maxexp = e end
end
if #out == 0 then
  redis.call('DEL', comets)
else
  redis.call('SET', comets, table.concat(out, ','))
  redis.call('PEXPIREAT', conns, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
  redis.call('PEXPIREAT', comets, maxexp)
end
return 1
)lua";

// 读路径惰性清理：剔除 expiry <= now_ms 或 fence 不匹配当前 fence:{comet} 的
// 连接项（fence 映射由调用方预取后作为 ARGV 传入，Cluster 下避免跨槽）。
// KEYS: conns, expiry, comets
// ARGV: now_ms, pair_count, comet, fence, comet, fence, ...
// 返回存活去重后的 comet_id 列表。
constexpr const char* kRouteReadCleanScript = R"lua(
local conns, expiry, comets = KEYS[1], KEYS[2], KEYS[3]
local now = tonumber(ARGV[1])
local npairs = tonumber(ARGV[2])
local fences = {}
local idx = 3
for i = 1, npairs do
  local c = ARGV[idx]
  local f = ARGV[idx + 1]
  idx = idx + 2
  fences[c] = f
end
local all = redis.call('HGETALL', conns)
local seen, out, maxexp, live = {}, {}, 0, 0
for i = 1, #all, 2 do
  local cid = all[i]
  local value = all[i + 1]
  local c, fence = string.match(value, '^([^|]*)|([^|]*)$')
  if not c then c = value; fence = '' end
  local e = tonumber(redis.call('HGET', expiry, cid)) or 0
  local cur = fences[c]
  local ok = (e > now) and (cur ~= nil) and (fence ~= '') and (cur == fence)
  if ok then
    live = live + 1
    if not seen[c] then seen[c] = true; out[#out + 1] = c end
    if e > maxexp then maxexp = e end
  else
    redis.call('HDEL', conns, cid)
    redis.call('HDEL', expiry, cid)
  end
end
if live == 0 then
  redis.call('DEL', comets)
else
  redis.call('SET', comets, table.concat(out, ','))
  redis.call('PEXPIREAT', conns, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
  redis.call('PEXPIREAT', comets, maxexp)
end
return out
)lua";

// 心跳续租：KEYS 为每个用户 3 把（conns, expiry, comets）；
// ARGV: now_ms, expire_at_ms, comet_id, fencing_token, nusers,
//       然后逐用户: nconns, conn_id...
// 先清本用户已过期项，再刷新本代连接 expiry（值含 comet|fence）。
constexpr const char* kRouteRenewScript = R"lua(
local now = tonumber(ARGV[1])
local expire_at = ARGV[2]
local comet = ARGV[3]
local fence = ARGV[4]
local nusers = tonumber(ARGV[5])
local val = comet .. '|' .. fence
local argi = 6
local renewed = 0
for ui = 1, nusers do
  local connsKey = KEYS[(ui - 1) * 3 + 1]
  local expKey = KEYS[(ui - 1) * 3 + 2]
  local cometsKey = KEYS[(ui - 1) * 3 + 3]
  local nconns = tonumber(ARGV[argi])
  argi = argi + 1
  local expall = redis.call('HGETALL', expKey)
  for i = 1, #expall, 2 do
    local e = tonumber(expall[i + 1]) or 0
    if e <= now then
      redis.call('HDEL', connsKey, expall[i])
      redis.call('HDEL', expKey, expall[i])
    end
  end
  for ci = 1, nconns do
    local cid = ARGV[argi]
    argi = argi + 1
    local cur = redis.call('HGET', connsKey, cid)
    if (not cur) or cur == val then
      redis.call('HSET', connsKey, cid, val)
      redis.call('HSET', expKey, cid, expire_at)
      renewed = renewed + 1
    end
  end
  local all = redis.call('HGETALL', connsKey)
  local seen, out, maxexp = {}, {}, 0
  for i = 1, #all, 2 do
    local value = all[i + 1]
    local c = string.match(value, '^([^|]+)')
    if c and c ~= '' and not seen[c] then
      seen[c] = true
      out[#out + 1] = c
    end
    local e = tonumber(redis.call('HGET', expKey, all[i])) or 0
    if e > maxexp then maxexp = e end
  end
  if #out == 0 then
    redis.call('DEL', cometsKey)
  else
    redis.call('SET', cometsKey, table.concat(out, ','))
    redis.call('PEXPIREAT', connsKey, maxexp)
    redis.call('PEXPIREAT', expKey, maxexp)
    redis.call('PEXPIREAT', cometsKey, maxexp)
  end
end
return renewed
)lua";

std::string TokenKey(const std::string& token) {
    return "token:{" + token + "}";
}
std::string RouteKey(int64_t uid) {
    return "route:{" + std::to_string(uid) + "}:conns";
}
std::string RouteCometKey(int64_t uid) {
    return "route:{" + std::to_string(uid) + "}:comets";
}
std::string RouteExpiryKey(int64_t uid) {
    return "route:{" + std::to_string(uid) + "}:expiry";
}
std::string FenceKey(const std::string& comet_id) {
    return "fence:{" + comet_id + "}";
}
std::string SeqKey(const std::string& sid) { return "session:{" + sid + "}:seq"; }
std::string SeqCeilKey(const std::string& sid) {
    return "session:{" + sid + "}:ceil";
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
// 陈旧 Redis 快照自救：删除同 tag 的 seq/ceil，下次预租会从 MySQL
// reserved_high 之后初始化，绝不复用已落盘/已发号段。
constexpr const char* kSeqResetScript = R"lua(
redis.call('DEL', KEYS[1], KEYS[2])
return 1
)lua";

std::string HotKey(const std::string& sid) { return "hotmsg:{" + sid + "}"; }
std::string RecentKey(const std::string& sid) {
    return "session:{" + sid + "}:recent";
}
std::string RecentAckedKey(const std::string& sid) {
    return "session:{" + sid + "}:recent_acked";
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
std::string HotUserKey(int64_t uid) {
    return "hot:user:{" + std::to_string(uid) + "}";
}
std::string ReadCacheKey(int64_t uid) {
    return "read:{" + std::to_string(uid) + "}";
}
std::string ReadSeqKey(const std::string& sid, int64_t uid) {
    return "read_seq:{" + sid + "}:uid:" + std::to_string(uid);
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
std::string AdminKey(int64_t uid) {
    return "admin:{" + std::to_string(uid) + "}";
}
std::string LoginFailAccountKey(const std::string& account) {
    return "login:fail:acct:{" + account + "}";
}
std::string LoginLockAccountKey(const std::string& account) {
    return "login:lock:acct:{" + account + "}";
}
std::string LoginFailIpKey(const std::string& ip) {
    return "login:fail:ip:{" + ip + "}";
}
std::string LoginLockIpKey(const std::string& ip) {
    return "login:lock:ip:{" + ip + "}";
}
std::string SpecialSeqKey(const std::string& sid) {
    return "special:{" + sid + "}";
}
std::string RecallUserKey(int64_t uid) {
    return "recall:user:{" + std::to_string(uid) + "}";
}
std::string IdempKey(int64_t uid, const std::string& client_msg_id) {
    return "idemp:{" + std::to_string(uid) + "}:" + client_msg_id;
}
std::string RoomOnlineKey(int64_t room_id) {
    return "room:{" + std::to_string(room_id) + "}:online";
}
std::string RoomNodesKey(int64_t room_id) {
    return "room:{" + std::to_string(room_id) + "}:nodes";
}
std::string RoomExpiryKey(int64_t room_id) {
    return "room:{" + std::to_string(room_id) + "}:expiry";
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

// 热窗口写：KEYS[1]=hotmsg:{sid}（单 key Lua；用户热会话索引另用单 key Lua）
// ARGV: 1=msg_seq, 2=消息 JSON, 3=hot_max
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
return #lines
)lua";

// 用户热会话索引：KEYS[1]=hot:user:{uid}（单 key）
// ARGV[1]=now_ms, ARGV[2]=session_id, ARGV[3]=user_max
constexpr const char* kHotUserTouchScript = R"lua(
local key = KEYS[1]
local now = ARGV[1]
local sid = ARGV[2]
local umax = tonumber(ARGV[3])
redis.call('ZADD', key, now, sid)
redis.call('ZREMRANGEBYRANK', key, 0, -(umax + 1))
return 1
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

// 登录失败计数 + 锁定（单维度，同一 hash tag）：
// KEYS[1]=fail key, KEYS[2]=lock key
// ARGV[1]=fail_max, ARGV[2]=lock_seconds, ARGV[3]=lock_until_ms
// 账号与 IP 两个维度由 Exec 拆成两次串行调用（不同 hash tag 不能放同一 Lua）。
constexpr const char* kLoginFailureScript = R"lua(
local fail_key = KEYS[1]
local lock_key = KEYS[2]
local n = redis.call('INCR', fail_key)
if n == 1 then
  redis.call('EXPIRE', fail_key, tonumber(ARGV[2]))
end
if n >= tonumber(ARGV[1]) then
  redis.call('SET', lock_key, ARGV[3], 'EX', ARGV[2])
  redis.call('DEL', fail_key)
end
return n
)lua";

// 撤回序号登记：KEYS[1]=special:{sid}（单 key Lua）
// ARGV[1]=target_seq, ARGV[2]=control_seq
constexpr const char* kRecordRecallScript = R"lua(
local special = KEYS[1]
redis.call('ZADD', special, ARGV[1], ARGV[1])
redis.call('ZADD', special, ARGV[2], ARGV[2])
return 1
)lua";

// 聊天室进房：KEYS[1]=online, KEYS[2]=nodes, KEYS[3]=expiry
// ARGV[1]=member(comet|fence|uid), ARGV[2]=comet, ARGV[3]=fence_field(comet|fence),
// ARGV[4]=expire_at_ms
constexpr const char* kRoomJoinScript = R"lua(
local online, nodes, expiry = KEYS[1], KEYS[2], KEYS[3]
redis.call('SADD', online, ARGV[1])
redis.call('SADD', nodes, ARGV[2])
redis.call('HSET', expiry, ARGV[3], ARGV[4])
local all = redis.call('HGETALL', expiry)
local maxexp = 0
for i = 1, #all, 2 do
  local e = tonumber(all[i + 1]) or 0
  if e > maxexp then maxexp = e end
end
if maxexp > 0 then
  redis.call('PEXPIREAT', online, maxexp)
  redis.call('PEXPIREAT', nodes, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
end
return 1
)lua";

// 聊天室离房：KEYS[1]=online, KEYS[2]=nodes, KEYS[3]=expiry
// ARGV[1]=member(comet|fence|uid), ARGV[2]=comet, ARGV[3]=fence_field(comet|fence)
constexpr const char* kRoomLeaveScript = R"lua(
local online, nodes, expiry = KEYS[1], KEYS[2], KEYS[3]
local member, comet, field = ARGV[1], ARGV[2], ARGV[3]
redis.call('SREM', online, member)
local members = redis.call('SMEMBERS', online)
local c_prefix = comet .. '|'
local f_prefix = field .. '|'
local has_comet, has_fence = false, false
for i = 1, #members do
  local m = members[i]
  if string.sub(m, 1, #c_prefix) == c_prefix then has_comet = true end
  if string.sub(m, 1, #f_prefix) == f_prefix then has_fence = true end
end
if not has_comet then redis.call('SREM', nodes, comet) end
if not has_fence then redis.call('HDEL', expiry, field) end
if #members == 0 then
  redis.call('DEL', online, nodes, expiry)
  return 1
end
local all = redis.call('HGETALL', expiry)
local maxexp = 0
for i = 1, #all, 2 do
  local e = tonumber(all[i + 1]) or 0
  if e > maxexp then maxexp = e end
end
if maxexp > 0 then
  redis.call('PEXPIREAT', online, maxexp)
  redis.call('PEXPIREAT', nodes, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
end
return 1
)lua";

// 心跳刷新房间租约：KEYS online,nodes,expiry
// ARGV: now_ms, expire_at_ms, field(comet|fence), comet_id
constexpr const char* kRoomRenewScript = R"lua(
local online, nodes, expiry = KEYS[1], KEYS[2], KEYS[3]
local now = tonumber(ARGV[1])
local expire_at = ARGV[2]
local field = ARGV[3]
local expiry_all = redis.call('HGETALL', expiry)
for i = 1, #expiry_all, 2 do
  local f = expiry_all[i]
  local e = tonumber(expiry_all[i + 1]) or 0
  if e <= now then
    local prefix = f .. '|'
    local members = redis.call('SMEMBERS', online)
    for j = 1, #members do
      if string.sub(members[j], 1, #prefix) == prefix then
        redis.call('SREM', online, members[j])
      end
    end
    redis.call('HDEL', expiry, f)
  end
end
redis.call('HSET', expiry, field, expire_at)
local members = redis.call('SMEMBERS', online)
local comets = {}
for i = 1, #members do
  local c = string.match(members[i], '^([^|]+)')
  if c and c ~= '' then comets[c] = true end
end
redis.call('DEL', nodes)
for c, _ in pairs(comets) do redis.call('SADD', nodes, c) end
local maxexp = 0
expiry_all = redis.call('HGETALL', expiry)
for i = 1, #expiry_all, 2 do
  local e = tonumber(expiry_all[i + 1]) or 0
  if e > maxexp then maxexp = e end
end
if maxexp > 0 then
  redis.call('PEXPIREAT', online, maxexp)
  redis.call('PEXPIREAT', nodes, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
end
return 1
)lua";

// 读路径惰性清理房间在线：剔除 expiry<=now 或 fence 不匹配当前 fence 的项，
// 重建 nodes 并返回 {online_count, comet1, comet2, ...}。
// KEYS online,nodes,expiry；ARGV: now_ms, pair_count, comet,fence,...
constexpr const char* kRoomReadCleanScript = R"lua(
local online, nodes, expiry = KEYS[1], KEYS[2], KEYS[3]
local now = tonumber(ARGV[1])
local npairs = tonumber(ARGV[2])
local fences = {}
local idx = 3
for i = 1, npairs do
  fences[ARGV[idx]] = ARGV[idx + 1]
  idx = idx + 2
end
local members = redis.call('SMEMBERS', online)
local uids, comets, uidcount = {}, {}, 0
for i = 1, #members do
  local m = members[i]
  local comet, fence, uid = string.match(m, '^([^|]+)|([^|]*)|([^|]+)$')
  if not comet then
    comet, uid = string.match(m, '^([^|]+)|([^|]+)$')
    fence = ''
  end
  local live = false
  if comet and uid and fence ~= '' then
    local cur = fences[comet]
    local field = comet .. '|' .. fence
    local e = tonumber(redis.call('HGET', expiry, field)) or 0
    if cur ~= nil and cur == fence and e > now then live = true end
  end
  if live then
    if not uids[uid] then
      uids[uid] = true
      uidcount = uidcount + 1
    end
    comets[comet] = true
  else
    redis.call('SREM', online, m)
  end
end
local expiry_all = redis.call('HGETALL', expiry)
for i = 1, #expiry_all, 2 do
  local f = expiry_all[i]
  local e = tonumber(expiry_all[i + 1]) or 0
  local c, fe = string.match(f, '^([^|]+)|([^|]*)$')
  local cur = c and fences[c] or nil
  if e <= now or (cur ~= nil and fe ~= cur) then
    redis.call('HDEL', expiry, f)
  end
end
redis.call('DEL', nodes)
local out = {uidcount}
for c, _ in pairs(comets) do
  redis.call('SADD', nodes, c)
  out[#out + 1] = c
end
local maxexp = 0
expiry_all = redis.call('HGETALL', expiry)
for i = 1, #expiry_all, 2 do
  local e = tonumber(expiry_all[i + 1]) or 0
  if e > maxexp then maxexp = e end
end
if maxexp > 0 then
  redis.call('PEXPIREAT', online, maxexp)
  redis.call('PEXPIREAT', nodes, maxexp)
  redis.call('PEXPIREAT', expiry, maxexp)
elseif redis.call('SCARD', online) == 0 then
  redis.call('DEL', online, nodes, expiry)
end
return out
)lua";

constexpr const char* const kScriptSources[] = {
    kRouteAddScript,        // RouteAdd
    kRouteRemoveScript,     // RouteRemove
    kRouteReadCleanScript,  // RouteReadClean
    kRouteRenewScript,      // RouteRenew
    kSeqTryNextScript,      // SeqTryNext
    kSeqApplyLeaseScript,   // SeqApplyLease
    kSeqResetScript,        // SeqReset
    kRecentAddScript,       // RecentAdd
    kRecentAckTrimScript,   // RecentAckTrim
    kReadSeqSetScript,      // ReadSeqSet
    kIdempClaimScript,      // IdempClaim
    kIdempPrepareScript,    // IdempPrepare
    kIdempCompleteScript,   // IdempComplete
    kIdempAbortScript,      // IdempAbort
    kHotAddScript,          // HotAdd
    kHotUserTouchScript,    // HotUserTouch
    kHotRecallScript,       // HotRecall
    kRateLimitScript,       // RateLimit
    kLoginFailureScript,    // LoginFailure
    kRecordRecallScript,    // RecordRecall
    kRoomJoinScript,        // RoomJoin
    kRoomLeaveScript,       // RoomLeave
    kRoomRenewScript,       // RoomRenew
    kRoomReadCleanScript,   // RoomReadClean
};
static_assert(sizeof(kScriptSources) / sizeof(kScriptSources[0]) == 24,
              "LuaScript enum and kScriptSources must stay in sync");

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

int64_t NowMsSystem() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string ValueComet(const std::string& raw) {
    const size_t pos = raw.find('|');
    return pos == std::string::npos ? raw : raw.substr(0, pos);
}

bool ParseFenceValue(const RedisReply& reply, std::string* out) {
    if (!out) return false;
    out->clear();
    if (reply.is_nil()) return true;
    if (reply.is_string()) {
        *out = reply.data().s;
        return true;
    }
    if (reply.is_integer()) {
        *out = std::to_string(reply.integer());
        return true;
    }
    return true;
}

std::string TrimCopy(const std::string& s) {
    const size_t b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos) return {};
    const size_t e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

bool ParseHostPort(const std::string& text, std::string* host, int* port) {
    if (!host || !port) return false;
    std::string hp = TrimCopy(text);
    const size_t colon = hp.rfind(':');
    if (colon == std::string::npos || colon == 0 ||
        colon + 1 >= hp.size()) {
        return false;
    }
    std::string h = hp.substr(0, colon);
    if (h.size() >= 2 && h.front() == '[' && h.back() == ']') {
        h = h.substr(1, h.size() - 2);
    }
    int p = 0;
    try {
        size_t idx = 0;
        p = std::stoi(hp.substr(colon + 1), &idx);
        if (idx != hp.size() - colon - 1 || p <= 0 || p > 65535) return false;
    } catch (...) {
        return false;
    }
    if (h.empty()) return false;
    *host = h;
    *port = p;
    return true;
}

bool ParseClusterNodes(const std::string& spec, const std::string& password,
                       std::vector<std::pair<std::string, int>>* nodes,
                       std::vector<std::string>* urls) {
    if (!nodes || !urls) return false;
    std::stringstream ss(spec);
    std::string item;
    while (std::getline(ss, item, ',')) {
        item = TrimCopy(item);
        if (item.empty()) continue;
        if (item.rfind("redis://", 0) == 0) item = item.substr(8);
        std::string host;
        int port = 0;
        if (!ParseHostPort(item, &host, &port)) {
            LOG_ERROR("invalid redis cluster node '{}'", item);
            return false;
        }
        nodes->emplace_back(host, port);
        urls->push_back(MakeRedisUrl(host, port, password, 0));
    }
    return !nodes->empty();
}

bool SyncRedisCommand(const std::string& url, const std::string& cmd,
                      const std::vector<std::string>& params, int timeout_ms,
                      protocol::RedisValue* out) {
    WFFacilities::WaitGroup wg(1);
    bool ok = false;
    protocol::RedisValue value;
    auto* task = WFTaskFactory::create_redis_task(url, 1, [&](WFRedisTask* t) {
        if (t->get_state() == WFT_STATE_SUCCESS) {
            t->get_resp()->get_result(value);
        }
        ok = t->get_state() == WFT_STATE_SUCCESS && !value.is_error();
        wg.done();
    });
    task->get_req()->set_request(cmd, params);
    task->set_receive_timeout(timeout_ms);
    task->set_send_timeout(timeout_ms);
    task->start();
    wg.wait();
    if (!ok) {
        if (!value.is_error()) {
            LOG_ERROR("Redis sync command failed cmd={} url={}", cmd, url);
        } else {
            LOG_ERROR("Redis sync command error cmd={} url={}: {}", cmd, url,
                      value.string_value());
        }
        return false;
    }
    if (out) *out = std::move(value);
    return true;
}

std::string KeyForExecCommand(const RedisArgv& argv) {
    if (argv.params.empty()) return {};
    if (strcasecmp(argv.cmd.c_str(), "EVAL") == 0 ||
        strcasecmp(argv.cmd.c_str(), "EVALSHA") == 0) {
        if (argv.params.size() < 3) return {};
        int numkeys = 0;
        try {
            size_t idx = 0;
            numkeys = std::stoi(argv.params[1], &idx);
            if (idx != argv.params[1].size()) return {};
        } catch (...) {
            return {};
        }
        if (numkeys <= 0) return {};
        return argv.params[2];
    }
    return argv.params[0];
}

// 解析 Redis Cluster 重定向错误："MOVED <slot> <host:port>" / "ASK ..."
bool ParseRedirectError(const std::string& raw, bool* ask, int* slot,
                        std::string* hostport) {
    if (!ask || !slot || !hostport) return false;
    std::string err = TrimCopy(raw);
    if (!err.empty() && err[0] == '-') err = TrimCopy(err.substr(1));
    if (strncasecmp(err.c_str(), "ASK ", 4) == 0) {
        *ask = true;
        err = TrimCopy(err.substr(4));
    } else if (strncasecmp(err.c_str(), "MOVED ", 6) == 0) {
        *ask = false;
        err = TrimCopy(err.substr(6));
    } else {
        return false;
    }
    std::stringstream ss(err);
    std::string slot_text;
    std::string hp;
    if (!(ss >> slot_text >> hp)) return false;
    try {
        size_t idx = 0;
        const int s = std::stoi(slot_text, &idx);
        if (idx != slot_text.size() || s < 0 || s >= kRedisClusterSlots) {
            return false;
        }
        *slot = s;
    } catch (...) {
        return false;
    }
    *hostport = hp;
    return true;
}

int RedisValueToInt(const protocol::RedisValue& v) {
    if (v.is_int()) return static_cast<int>(v.int_value());
    if (v.is_string()) {
        try {
            return std::stoi(v.string_value());
        } catch (...) {
            return -1;
        }
    }
    return -1;
}

}  // namespace

bool RedisStore::ApplyClusterSlots(const protocol::RedisValue& value,
                                   const std::string& seed_host) {
    if (!value.is_array() || value.arr_size() == 0) return false;
    std::vector<std::string> next(kRedisClusterSlots);
    std::vector<std::string> masters;
    size_t covered = 0;
    for (size_t i = 0; i < value.arr_size(); ++i) {
        const protocol::RedisValue& entry = value[i];
        if (!entry.is_array() || entry.arr_size() < 3) continue;
        const int start = RedisValueToInt(entry[0]);
        const int end = RedisValueToInt(entry[1]);
        const protocol::RedisValue& master = entry[2];
        if (!master.is_array() || master.arr_size() < 2) continue;
        std::string host = master[0].is_string() ? master[0].string_value() : "";
        if (host.empty()) host = seed_host;
        const int port = RedisValueToInt(master[1]);
        if (start < 0 || end >= kRedisClusterSlots || start > end ||
            host.empty() || port <= 0 || port > 65535) {
            continue;
        }
        const std::string node_url = MakeRedisUrl(host, port, redis_password_, 0);
        for (int slot = start; slot <= end; ++slot) {
            next[slot] = node_url;
        }
        covered += static_cast<size_t>(end - start + 1);
        if (std::find(masters.begin(), masters.end(), node_url) ==
            masters.end()) {
            masters.push_back(node_url);
        }
    }
    if (covered == 0 || masters.empty()) return false;
    if (covered < kRedisClusterSlots) {
        LOG_WARN("Redis Cluster slots partial coverage: {}/{}", covered,
                 kRedisClusterSlots);
    }
    {
        std::unique_lock<std::shared_mutex> lock(slot_mu_);
        slot_urls_ = std::move(next);
        master_urls_ = std::move(masters);
    }
    return true;
}

std::string RedisStore::NodeUrlForKey(const std::string& key) const {
    if (!cluster_mode_) return url_;
    if (!key.empty()) {
        const uint16_t slot = RedisKeySlot(key);
        {
            std::shared_lock<std::shared_mutex> lock(slot_mu_);
            if (slot < slot_urls_.size() && !slot_urls_[slot].empty()) {
                return slot_urls_[slot];
            }
        }
    }
    {
        std::shared_lock<std::shared_mutex> lock(slot_mu_);
        if (!master_urls_.empty()) return master_urls_.front();
    }
    return !seed_urls_.empty() ? seed_urls_.front() : url_;
}

bool RedisStore::Init(const Options& opt) {
    InitWorkflowRuntime();
    timeout_ms_ = opt.timeout_ms > 0 ? opt.timeout_ms : 2000;
    hot_max_messages_ = opt.hot_max_messages > 0 ? opt.hot_max_messages : 500;
    redis_password_ = opt.password;
    cluster_mode_ = !opt.cluster_nodes.empty();

    if (cluster_mode_) {
        if (opt.db != 0) {
            LOG_ERROR(
                "Redis Cluster requires redis_db=0 (got {}); check "
                "redis_cluster_nodes/redis_db",
                opt.db);
            return false;
        }
        seed_nodes_.clear();
        seed_urls_.clear();
        if (!ParseClusterNodes(opt.cluster_nodes, opt.password, &seed_nodes_,
                               &seed_urls_)) {
            LOG_ERROR("Redis Cluster node list is invalid: '{}'",
                      opt.cluster_nodes);
            return false;
        }
        bool slots_ok = false;
        for (size_t i = 0; i < seed_urls_.size(); ++i) {
            protocol::RedisValue value;
            if (!SyncRedisCommand(seed_urls_[i], "CLUSTER", {"SLOTS"},
                                  timeout_ms_, &value)) {
                continue;
            }
            if (ApplyClusterSlots(value, seed_nodes_[i].first)) {
                slots_ok = true;
                break;
            }
        }
        if (!slots_ok) {
            LOG_ERROR("Redis Cluster CLUSTER SLOTS failed on all seed nodes");
            return false;
        }
        std::vector<std::string> masters;
        {
            std::shared_lock<std::shared_mutex> lock(slot_mu_);
            masters = master_urls_;
        }
        // 启动期把全部 Lua 脚本预加载到每个主节点并记录 SHA 快照。
        for (const auto& master : masters) {
            for (size_t i = 0; i < kLuaScriptCount; ++i) {
                protocol::RedisValue loaded;
                if (!SyncRedisCommand(
                        master, "SCRIPT",
                        {"LOAD", ScriptSource(static_cast<LuaScript>(i))},
                        timeout_ms_, &loaded) ||
                    !loaded.is_string() || loaded.string_value().empty()) {
                    LOG_ERROR("Redis Cluster SCRIPT LOAD failed master={} script={}",
                              master, i);
                    return false;
                }
                script_shas_[i].Set(loaded.string_value());
            }
        }
        LOG_INFO("RedisStore cluster ready seeds={} masters={} scripts={}",
                 seed_urls_.size(), masters.size(), kLuaScriptCount);
        return true;
    }

    url_ = MakeRedisUrl(opt.host, opt.port, opt.password, opt.db);
    // 启动期唯一允许的同步等待：PING 通了才算就绪。
    protocol::RedisValue ping_value;
    if (!SyncRedisCommand(url_, "PING", {}, timeout_ms_, &ping_value)) {
        LOG_ERROR("Redis PING failed: {}:{}", opt.host, opt.port);
        url_.clear();
        return false;
    }
    // 启动期预加载全部 Lua 脚本并记录 SHA 快照（此后热路径走 EVALSHA）。
    for (size_t i = 0; i < kLuaScriptCount; ++i) {
        protocol::RedisValue loaded;
        if (!SyncRedisCommand(
                url_, "SCRIPT",
                {"LOAD", ScriptSource(static_cast<LuaScript>(i))},
                timeout_ms_, &loaded) ||
            !loaded.is_string() || loaded.string_value().empty()) {
            LOG_ERROR("Redis SCRIPT LOAD failed script={}", i);
            url_.clear();
            return false;
        }
        script_shas_[i].Set(loaded.string_value());
    }
    LOG_INFO("RedisStore ready at {}:{} scripts={}", opt.host, opt.port,
             kLuaScriptCount);
    return true;
}

// ==================== 连接槽 / TaskAwaiter / Exec / EvalSha ====================

RedisStore::RedisConnSlot::RedisConnSlot(RedisStore* s) : store(s) {
    if (store) acquired = store->AcquireRedisConn();
}

RedisStore::RedisConnSlot::~RedisConnSlot() {
    if (store && acquired) store->ReleaseRedisConn();
}

bool RedisStore::AcquireRedisConn() {
    // 与 workflow endpoint max_connections（4096）对齐的并发连接配额。
    static constexpr int64_t kMaxRedisConnections = 4096;
    const int64_t now =
        active_redis_conns_.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (now > kMaxRedisConnections) {
        active_redis_conns_.fetch_sub(1, std::memory_order_acq_rel);
        LOG_ERROR("Redis connection quota exhausted active={}",
                  now - 1);
        return false;
    }
    return true;
}

void RedisStore::ReleaseRedisConn() {
    active_redis_conns_.fetch_sub(1, std::memory_order_acq_rel);
}

const char* RedisStore::ScriptSource(LuaScript id) {
    const size_t idx = static_cast<size_t>(id);
    if (idx >= kLuaScriptCount) return "";
    return kScriptSources[idx];
}

// 一次 WFRedisTask 的原生 awaiter：作为协程帧局部变量存活。
// 回调只捕获 [this]（8 字节可平凡拷贝，std::function 内联零分配）；
// 同步失败（series / url / 建任务失败）直接返回 false 不挂起；
// 异步回调用 arrived 原子与 await_suspend 会合，保证只 resume 一次。
bool RedisStore::TaskAwaiter::await_suspend(std::coroutine_handle<> h) {
    if (!series || url.empty()) {
        state = WFT_STATE_SYS_ERROR;
        pushed = false;
        return false;
    }
    handle = h;
    auto done = [this](WFRedisTask* t) {
        state = t ? t->get_state() : WFT_STATE_SYS_ERROR;
        error = t ? t->get_error() : 0;
        if (state == WFT_STATE_SUCCESS && t && t->get_resp()) {
            t->get_resp()->get_result(value);
        }
        if (arrived.exchange(true, std::memory_order_acq_rel)) {
            handle.resume();
        }
    };
    static_assert(std::is_trivially_copyable_v<decltype(done)>,
                  "Redis callback must be trivially copyable for inline storage");
    static_assert(sizeof(done) == sizeof(void*),
                  "Redis callback captures only this (8 bytes)");

    auto* task = WFTaskFactory::create_redis_task(url, 1, done);
    if (!task) {
        state = WFT_STATE_SYS_ERROR;
        pushed = false;
        return false;
    }
    task->get_req()->set_request(argv.cmd, argv.params);
    if (asking) task->get_req()->set_asking(true);
    task->set_receive_timeout(timeout_ms);
    task->set_send_timeout(timeout_ms);
    if (!series_push(series, task)) {
        // 空 series / push 失败：任务被 dismiss，回调不会来，按同步失败继续。
        state = WFT_STATE_SYS_ERROR;
        pushed = false;
        return false;
    }
    pushed = true;
    return !arrived.exchange(true, std::memory_order_acq_rel);
}

// 单条命令 / Cluster 重定向循环。RAII RedisConnSlot 在任意 co_return 分支
// 析构时确定性归还配额。allow_error=true 时不把 Redis error 当 ERROR 日志，
// 供 EvalSha 检查 NOSCRIPT。
co::Task<RedisStore::CmdResult> RedisStore::Exec(SeriesWork* cur,
                                                 const RedisArgv* argv,
                                                 bool allow_error) {
    if (!cur || !argv || argv->cmd.empty()) co_return CmdResult{};
    RedisConnSlot conn_slot(this);
    if (!conn_slot.ok()) co_return CmdResult{};

    if (!cluster_mode_) {
        if (url_.empty()) co_return CmdResult{};
        TaskAwaiter task(url_, *argv, timeout_ms_, cur, false);
        co_await task;
        if (!task.pushed) co_return CmdResult{};
        if (task.state != WFT_STATE_SUCCESS) {
            LOG_ERROR("Redis task failed cmd={} state={} error={}", argv->cmd,
                      task.state, task.error);
            co_return CmdResult{};
        }
        CmdResult r;
        r.ok = !task.value.is_error();
        if (!r.ok && !allow_error) {
            LOG_ERROR("Redis error cmd={}: {}", argv->cmd,
                      task.value.string_value());
        }
        r.reply = RedisReply(std::move(task.value));
        co_return r;
    }

    const std::string key = KeyForExecCommand(*argv);
    std::string url = NodeUrlForKey(key);
    if (url.empty()) co_return CmdResult{};
    bool asking = false;
    constexpr int kMaxRedirectHops = 3;

    for (int hop = 0;; ++hop) {
        TaskAwaiter task(url, *argv, timeout_ms_, cur, asking);
        co_await task;
        if (!task.pushed) co_return CmdResult{};
        if (task.state != WFT_STATE_SUCCESS) {
            LOG_ERROR("Redis cluster task failed cmd={} url={} state={} error={}",
                      argv->cmd, url, task.state, task.error);
            co_return CmdResult{};
        }
        if (!task.value.is_error()) {
            CmdResult r;
            r.ok = true;
            r.reply = RedisReply(std::move(task.value));
            co_return r;
        }

        const std::string err = task.value.string_value();
        bool redirect_ask = false;
        int slot_idx = -1;
        std::string hostport;
        if (ParseRedirectError(err, &redirect_ask, &slot_idx, &hostport)) {
            if (hop >= kMaxRedirectHops) {
                LOG_ERROR(
                    "Redis cluster redirect limit exceeded ({}) cmd={} url={}",
                    kMaxRedirectHops, argv->cmd, url);
                co_return CmdResult{};
            }
            std::string host;
            int port = 0;
            if (ParseHostPort(hostport, &host, &port)) {
                const std::string target =
                    MakeRedisUrl(host, port, redis_password_, 0);
                if (!redirect_ask) {
                    // MOVED：刷新该槽位到目标主节点，再重发。
                    std::unique_lock<std::shared_mutex> lock(slot_mu_);
                    if (slot_idx >= 0 && slot_idx < kRedisClusterSlots) {
                        if (slot_urls_.size() < kRedisClusterSlots) {
                            slot_urls_.resize(kRedisClusterSlots);
                        }
                        slot_urls_[slot_idx] = target;
                    }
                    asking = false;
                } else {
                    // ASK：临时迁移，带 ASKING 直连目标节点重发（不刷槽表）。
                    asking = true;
                }
                url = target;
                continue;
            }
        }

        if (!allow_error) {
            LOG_ERROR("Redis error cmd={} url={}: {}", argv->cmd, url, err);
        }
        CmdResult r;
        r.ok = false;
        r.reply = RedisReply(std::move(task.value));
        co_return r;
    }
}

co::Task<RedisStore::CmdResult> RedisStore::ExecAt(
    SeriesWork* cur, const std::string& url, const RedisArgv* argv,
    bool allow_error) {
    if (!cur || !argv || argv->cmd.empty() || url.empty()) {
        co_return CmdResult{};
    }
    RedisConnSlot conn_slot(this);
    if (!conn_slot.ok()) co_return CmdResult{};
    TaskAwaiter task(url, *argv, timeout_ms_, cur, false);
    co_await task;
    if (!task.pushed) co_return CmdResult{};
    if (task.state != WFT_STATE_SUCCESS) {
        LOG_ERROR("Redis task failed cmd={} url={} state={} error={}",
                  argv->cmd, url, task.state, task.error);
        co_return CmdResult{};
    }
    CmdResult r;
    r.ok = !task.value.is_error();
    if (!r.ok && !allow_error) {
        LOG_ERROR("Redis error cmd={} url={}: {}", argv->cmd, url,
                  task.value.string_value());
    }
    r.reply = RedisReply(std::move(task.value));
    co_return r;
}

co::Task<std::string> RedisStore::ReloadScript(SeriesWork* cur,
                                               const char* source) {
    if (!source || !*source) co_return std::string();
    RedisArgv load = RedisArgv::Make("SCRIPT", "LOAD", source);
    if (!cluster_mode_) {
        const CmdResult r = co_await ExecAt(cur, url_, &load, false);
        if (!r.ok || !r.reply.is_string()) co_return std::string();
        co_return r.reply.data().s;
    }
    std::vector<std::string> masters;
    {
        std::shared_lock<std::shared_mutex> lock(slot_mu_);
        masters = master_urls_;
    }
    if (masters.empty() && !seed_urls_.empty()) {
        masters.push_back(seed_urls_.front());
    }
    std::string sha;
    for (const auto& master : masters) {
        const CmdResult r = co_await ExecAt(cur, master, &load, false);
        if (!r.ok || !r.reply.is_string()) {
            LOG_ERROR("Redis SCRIPT LOAD failed master={}", master);
            co_return std::string();
        }
        const std::string got = r.reply.data().s;
        if (got.empty()) {
            LOG_ERROR("Redis SCRIPT LOAD returned empty sha master={}", master);
            co_return std::string();
        }
        if (sha.empty()) {
            sha = got;
        } else if (sha != got) {
            LOG_ERROR(
                "Redis SCRIPT LOAD sha mismatch master={} expected={} got={}",
                master, sha, got);
            co_return std::string();
        }
    }
    co_return sha;
}

co::Task<RedisStore::CmdResult> RedisStore::EvalSha(SeriesWork* cur,
                                                    LuaScript id,
                                                    RedisArgv eval) {
    const size_t sid = static_cast<size_t>(id);
    if (!cur || sid >= kLuaScriptCount || eval.params.empty()) {
        co_return CmdResult{};
    }
    const char* source = ScriptSource(id);
    ScriptSha& script = script_shas_[sid];

    ScriptSha::Snapshot used = script.Get();
    if (!used || used->empty()) {
        std::string loaded = co_await ReloadScript(cur, source);
        if (loaded.empty()) {
            LOG_ERROR("Redis initial SCRIPT LOAD failed script={}", sid);
            co_return CmdResult{};
        }
        script.Set(loaded);
        used = script.Get();
        if (!used) co_return CmdResult{};
    }

    eval.cmd = "EVALSHA";
    eval.params[0] = *used;

    constexpr int kMaxNoscriptRetries = 5;
    for (int attempt = 0; attempt <= kMaxNoscriptRetries; ++attempt) {
        CmdResult r = co_await Exec(cur, &eval, true);
        if (r.ok) co_return r;
        if (!r.reply.is_error()) co_return r;  // 传输/超时/重定向失败
        const std::string err = r.reply.error_message();
        if (err.find("NOSCRIPT") == std::string::npos) {
            LOG_ERROR("Redis EVALSHA error script={}: {}", sid, err);
            co_return r;
        }
        if (attempt == kMaxNoscriptRetries) {
            LOG_ERROR("Redis EVALSHA NOSCRIPT retries exhausted script={}",
                      sid);
            co_return r;
        }
        // 只清理自己这次用过的旧快照；若别的线程已加载新快照，直接复用。
        script.ClearIf(used);
        ScriptSha::Snapshot fresh = script.Get();
        std::string next_sha;
        if (fresh && fresh.get() != used.get() && !fresh->empty()) {
            next_sha = *fresh;
            used = std::move(fresh);
        } else {
            next_sha = co_await ReloadScript(cur, source);
            if (next_sha.empty()) {
                LOG_ERROR("Redis EVALSHA reload failed script={}", sid);
                co_return r;
            }
            script.Set(next_sha);
            used = script.Get();
            if (!used) co_return r;
            next_sha = *used;
        }
        // 原地替换 params[0]（SHA 长度固定 40，复用 string 容量）。
        eval.params[0] = std::move(next_sha);
    }
    co_return CmdResult{};
}

co::Task<bool> RedisStore::SetToken(SeriesWork* cur, std::string token,
                                    int64_t user_id, int ttl_seconds) {
    const CmdResult r = co_await PushCommand(cur, "SETEX", TokenKey(token), std::to_string(ttl_seconds), std::to_string(user_id));
    co_return r.ok;
}

co::Task<int64_t> RedisStore::GetUserIdByToken(SeriesWork* cur, std::string token) {
    if (token.empty()) co_return 0;
    const CmdResult r = co_await PushCommand(cur, "GET", TokenKey(token));
    if (!r.ok || r.reply.is_nil()) co_return 0;
    const int64_t uid = ReplyInt(r.reply);
    co_return uid > 0 ? uid : 0;
}

co::Task<int64_t> RedisStore::AcquireCometFence(SeriesWork* cur,
                                              std::string comet_id) {
    if (comet_id.empty()) co_return 0;
    const CmdResult r =
        co_await PushCommand(cur, "INCR", FenceKey(comet_id));
    if (!r.ok || !r.reply.is_integer()) co_return 0;
    const int64_t fence = r.reply.integer();
    co_return fence > 0 ? fence : 0;
}

co::Task<std::optional<int64_t>> RedisStore::GetCometFence(
    SeriesWork* cur, std::string comet_id) {
    if (comet_id.empty()) co_return int64_t{0};
    const CmdResult r = co_await PushCommand(cur, "GET", FenceKey(comet_id));
    if (!r.ok) co_return std::nullopt;
    if (r.reply.is_nil()) co_return int64_t{0};
    const int64_t fence = ReplyInt(r.reply);
    co_return fence > 0 ? fence : 0;
}

co::Task<bool> RedisStore::AddRoute(SeriesWork* cur, int64_t user_id,
                                    std::string conn_id, std::string comet_id,
                                    std::string fencing_token,
                                    int64_t expire_at_ms) {
    if (user_id <= 0 || conn_id.empty() || comet_id.empty() ||
        fencing_token.empty()) {
        co_return false;
    }
    if (expire_at_ms <= 0) expire_at_ms = NowMsSystem() + 30000;
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::RouteAdd, "3", RouteKey(user_id),
        RouteExpiryKey(user_id), RouteCometKey(user_id), std::move(conn_id),
        std::move(comet_id), std::move(fencing_token),
        std::to_string(expire_at_ms));
    co_return r.ok;
}

co::Task<bool> RedisStore::AddRoute(SeriesWork* cur, int64_t user_id,
                                    std::string conn_id,
                                    std::string comet_id) {
    // 兼容旧签名：无 fencing 的旧代探测条目，使用默认短租约。
    co_return co_await AddRoute(cur, user_id, std::move(conn_id),
                                std::move(comet_id), std::string("0"),
                                NowMsSystem() + 30000);
}

co::Task<bool> RedisStore::RemoveRoute(SeriesWork* cur, int64_t user_id,
                                       std::string conn_id) {
    if (user_id <= 0 || conn_id.empty()) co_return false;
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::RouteRemove, "3", RouteKey(user_id),
        RouteExpiryKey(user_id), RouteCometKey(user_id), std::move(conn_id));
    co_return r.ok;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetUserRoutes(
    SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return std::vector<std::string>{};
    // 1) 读原始 conns，收集涉及的 comet 列表。
    const CmdResult raw =
        co_await PushCommand(cur, "HGETALL", RouteKey(user_id));
    if (!raw.ok || !raw.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> comets;
    for (size_t i = 0; i + 1 < raw.reply.size(); i += 2) {
        if (!raw.reply[i + 1].is_string()) continue;
        std::string comet =
            ValueComet(raw.reply[i + 1].data().s);
        if (!comet.empty()) comets.push_back(std::move(comet));
    }
    std::sort(comets.begin(), comets.end());
    comets.erase(std::unique(comets.begin(), comets.end()), comets.end());

    // 2) 预取当前各 comet 的 fence（不同 hash tag，Cluster 下不可放进同一 Lua）。
    std::vector<std::pair<std::string, std::string>> fences;
    fences.reserve(comets.size());
    for (const auto& comet : comets) {
        const CmdResult fr =
            co_await PushCommand(cur, "GET", FenceKey(comet));
        if (!fr.ok) co_return std::nullopt;
        std::string fence;
        ParseFenceValue(fr.reply, &fence);
        fences.emplace_back(comet, std::move(fence));
    }

    // 3) Lua 惰性清理过期 / fence 不匹配项并返回存活 comet 列表。
    const int64_t now_ms = NowMsSystem();
    RedisArgv eval;
    eval.cmd = "EVALSHA";
    eval.params.push_back(std::string());
    eval.params.push_back("3");
    eval.params.push_back(RouteKey(user_id));
    eval.params.push_back(RouteExpiryKey(user_id));
    eval.params.push_back(RouteCometKey(user_id));
    eval.params.push_back(std::to_string(now_ms));
    eval.params.push_back(std::to_string(fences.size()));
    for (const auto& [comet, fence] : fences) {
        eval.params.push_back(comet);
        eval.params.push_back(fence);
    }
    const CmdResult r =
        co_await EvalSha(cur, LuaScript::RouteReadClean, std::move(eval));
    if (!r.ok) co_return std::nullopt;
    std::vector<std::string> live;
    if (r.reply.is_array()) {
        for (size_t i = 0; i < r.reply.size(); ++i) {
            if (!r.reply[i].is_string()) continue;
            std::string c = r.reply[i].data().s;
            if (!c.empty()) live.push_back(std::move(c));
        }
    }
    std::sort(live.begin(), live.end());
    live.erase(std::unique(live.begin(), live.end()), live.end());
    co_return live;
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
    for (int64_t uid : user_ids) {
        auto routes = co_await GetUserRoutes(cur, uid);
        if (!routes) co_return std::nullopt;
        out.emplace(uid, std::move(*routes));
    }
    co_return out;
}

co::Task<std::optional<RedisStore::PresenceRenewResult>>
RedisStore::RenewPresence(SeriesWork* cur, std::string comet_id,
                          std::string fencing_token,
                          std::vector<PresenceRenewConn> conns,
                          std::vector<PresenceRenewRoom> rooms,
                          int64_t now_ms, int64_t expire_at_ms) {
    PresenceRenewResult result;
    const size_t kMaxLogicBatch = 256;
    // ---- route expiry 刷新：单批 ≤256；Cluster 下按 slot 分组 ----
    for (size_t offset = 0; offset < conns.size(); offset += kMaxLogicBatch) {
        const size_t end = std::min(conns.size(), offset + kMaxLogicBatch);
        std::vector<PresenceRenewConn> chunk(conns.begin() + offset,
                                             conns.begin() + end);
        std::vector<std::vector<PresenceRenewConn>> groups;
        if (!cluster_mode_) {
            groups.push_back(std::move(chunk));
        } else {
            std::map<uint16_t, std::vector<PresenceRenewConn>> by_slot;
            for (auto& c : chunk) {
                if (c.user_id <= 0 || c.conn_id.empty()) continue;
                const uint16_t slot = RedisKeySlot(RouteKey(c.user_id));
                by_slot[slot].push_back(std::move(c));
            }
            for (auto& [slot, group] : by_slot) {
                (void)slot;
                groups.push_back(std::move(group));
            }
        }
        for (auto& group : groups) {
            std::vector<int64_t> uids;
            std::unordered_map<int64_t, size_t> uid_pos;
            std::vector<std::vector<std::string>> user_conns;
            for (auto& c : group) {
                if (c.user_id <= 0 || c.conn_id.empty()) continue;
                auto it = uid_pos.find(c.user_id);
                size_t pos = 0;
                if (it == uid_pos.end()) {
                    pos = uids.size();
                    uid_pos.emplace(c.user_id, pos);
                    uids.push_back(c.user_id);
                    user_conns.emplace_back();
                } else {
                    pos = it->second;
                }
                user_conns[pos].push_back(std::move(c.conn_id));
            }
            if (uids.empty()) continue;
            RedisArgv eval;
            eval.cmd = "EVALSHA";
            eval.params.push_back(std::string());
            eval.params.push_back(std::to_string(uids.size() * 3));
            for (int64_t uid : uids) {
                eval.params.push_back(RouteKey(uid));
                eval.params.push_back(RouteExpiryKey(uid));
                eval.params.push_back(RouteCometKey(uid));
            }
            eval.params.push_back(std::to_string(now_ms));
            eval.params.push_back(std::to_string(expire_at_ms));
            eval.params.push_back(comet_id);
            eval.params.push_back(fencing_token);
            eval.params.push_back(std::to_string(uids.size()));
            for (size_t i = 0; i < uids.size(); ++i) {
                eval.params.push_back(std::to_string(user_conns[i].size()));
                for (const auto& cid : user_conns[i]) {
                    eval.params.push_back(cid);
                }
            }
            const CmdResult r =
                co_await EvalSha(cur, LuaScript::RouteRenew, std::move(eval));
            if (!r.ok) co_return std::nullopt;
            result.renewed_conns += ReplyInt(r.reply);
        }
    }

    // ---- room expiry 刷新：每批 ≤256 个房间 ----
    const std::string field = comet_id + "|" + fencing_token;
    for (size_t offset = 0; offset < rooms.size(); offset += kMaxLogicBatch) {
        const size_t end = std::min(rooms.size(), offset + kMaxLogicBatch);
        for (size_t i = offset; i < end; ++i) {
            const int64_t room_id = rooms[i].room_id;
            if (room_id <= 0) continue;
            const CmdResult r = co_await PushEvalSha(
                cur, LuaScript::RoomRenew, "3", RoomOnlineKey(room_id),
                RoomNodesKey(room_id), RoomExpiryKey(room_id),
                std::to_string(now_ms), std::to_string(expire_at_ms), field,
                comet_id);
            if (!r.ok) co_return std::nullopt;
            ++result.renewed_rooms;
        }
    }
    co_return result;
}

co::Task<int64_t> RedisStore::GetSessionSeq(SeriesWork* cur,
                                            std::string session_id) {
    if (session_id.empty()) co_return 0;
    const CmdResult r = co_await PushCommand(cur, "GET", SeqKey(session_id));
    if (!r.ok || r.reply.is_nil()) co_return 0;
    co_return ReplyInt(r.reply);
}

co::Task<std::optional<int64_t>> RedisStore::PeekSessionIssuedSeq(
    SeriesWork* cur, std::string session_id) {
    if (session_id.empty()) co_return int64_t{0};
    const CmdResult r = co_await PushCommand(cur, "GET", SeqKey(session_id));
    if (!r.ok) co_return std::nullopt;
    if (r.reply.is_nil()) co_return int64_t{0};
    const int64_t seq = ReplyInt(r.reply);
    co_return seq > 0 ? seq : 0;
}

co::Task<int64_t> RedisStore::IncrSessionSeq(SeriesWork* cur,
                                             std::string session_id) {
    const CmdResult r = co_await PushCommand(cur, "INCR", SeqKey(session_id));
    if (!r.ok || !r.reply.is_integer()) co_return 0;
    co_return r.reply.integer();
}

co::Task<RedisStore::SeqStepResult> RedisStore::TryNextSessionSeq(
    SeriesWork* cur, std::string session_id) {
    SeqStepResult out;
    if (session_id.empty()) co_return out;
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::SeqTryNext, "2", SeqKey(session_id),
                   SeqCeilKey(session_id));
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
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::SeqApplyLease, "2", SeqKey(session_id),
                   SeqCeilKey(session_id), std::to_string(previous_high),
                   std::to_string(new_high));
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

co::Task<bool> RedisStore::ResetSessionSeqState(SeriesWork* cur,
                                                 std::string session_id) {
    if (session_id.empty()) co_return false;
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::SeqReset, "2", SeqKey(session_id),
                   SeqCeilKey(session_id));
    co_return r.ok;
}

co::Task<bool> RedisStore::AddRecentMessage(SeriesWork* cur,
                                            std::string session_id,
                                            int64_t msg_seq,
                                            std::string packed) {
    if (session_id.empty() || msg_seq <= 0 || packed.empty()) co_return false;
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::RecentAdd, "1", RecentKey(session_id),
                   std::to_string(msg_seq), std::move(packed));
    if (!r.ok) {
        LOG_WARN("recent add failed session={} seq={}", session_id, msg_seq);
    }
    co_return r.ok;
}

co::Task<bool> RedisStore::RemoveRecentMessage(SeriesWork* cur,
                                               std::string session_id,
                                               int64_t msg_seq) {
    if (session_id.empty() || msg_seq <= 0) co_return false;
    const CmdResult r = co_await PushCommand(cur, "ZREMRANGEBYSCORE", RecentKey(session_id), std::to_string(msg_seq),
                   std::to_string(msg_seq));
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
    const CmdResult r = co_await PushCommand(cur, RedisArgv("ZREVRANGEBYSCORE", std::move(params)));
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
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::RecentAckTrim, "2", RecentKey(session_id),
                   RecentAckedKey(session_id), std::to_string(persisted_seq),
                   std::to_string(keep));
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
    // hotmsg:{sid} 与 hot:user:{uid} 的 hash tag 不同（sid vs uid），
    // 不能放进同一条 Lua：拆成串行步骤，各自单 key 原子。
    const CmdResult mr = co_await PushEvalSha(cur, LuaScript::HotAdd, "1", HotKey(session_id),
                       std::to_string(msg_seq), std::move(message_json),
                       std::to_string(hot_max_messages_));
    bool ok = mr.ok;
    if (!ok) LOG_WARN("hot add failed session={} seq={}", session_id, msg_seq);

    const int64_t uid1 = sender_id > 0 ? sender_id : peer_id;
    const int64_t uid2 = peer_id > 0 ? peer_id : uid1;
    std::vector<int64_t> uids;
    if (uid1 > 0) uids.push_back(uid1);
    if (uid2 > 0 && uid2 != uid1) uids.push_back(uid2);
    for (int64_t uid : uids) {
        const CmdResult tr = co_await PushEvalSha(cur, LuaScript::HotUserTouch, "1", HotUserKey(uid),
                             std::to_string(now_ms), session_id,
                             std::to_string(kHotMaxSessions));
        if (!tr.ok) {
            LOG_WARN("hot user index failed uid={} session={}", uid,
                     session_id);
            ok = false;
        }
    }
    co_return ok;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetHotSessions(
    SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return std::vector<std::string>{};
    const CmdResult r = co_await PushCommand(cur, "ZREVRANGE", HotUserKey(user_id), "0", "-1");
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
    // 不同会话的 hotmsg:{sid} 槽位不同：Cluster 下拆成逐 key GET。
    std::map<std::string, HotBatchEntry> out;
    for (const auto& q : queries) {
        const CmdResult r = co_await PushCommand(cur, "GET", HotKey(q.session_id));
        if (!r.ok) co_return std::nullopt;
        HotBatchEntry entry;
        if (r.reply.is_string()) {
            const std::vector<HotRecord> records =
                ParseHotRecords(r.reply.data().s);
            if (!records.empty()) {
                entry.max_seq = records.back().seq;
                for (auto it = records.rbegin();
                     it != records.rend() &&
                     static_cast<int>(entry.messages.size()) < limit;
                     ++it) {
                    if (it->seq <= q.cursor) break;
                    entry.messages.push_back({it->seq, it->json});
                }
            }
        }
        out.emplace(q.session_id, std::move(entry));
    }
    co_return out;
}

co::Task<std::optional<RedisStore::HotRange>> RedisStore::GetHotRangeDesc(
    SeriesWork* cur, std::string session_id, int64_t anchor_seq, int limit) {
    if (limit <= 0) limit = 1;
    const CmdResult r = co_await PushCommand(cur, "GET", HotKey(session_id));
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
    const CmdResult r = co_await PushCommand(cur, "GET", HotKey(session_id));
    if (!r.ok || !r.reply.is_string()) co_return 0;
    const std::vector<HotRecord> records = ParseHotRecords(r.reply.data().s);
    co_return records.empty() ? 0 : records.back().seq;
}

co::Task<std::optional<RedisStore::SyncCache>> RedisStore::GetSyncCache(
    SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return SyncCache{};
    const CmdResult r = co_await PushCommand(cur, "HGETALL", ReadCacheKey(user_id));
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
    const CmdResult r = co_await PushCommand(cur, RedisArgv("HSET", std::move(params)));
    co_return r.ok;
}

co::Task<bool> RedisStore::SetReadCache(SeriesWork* cur, int64_t user_id,
                                        std::string session_id,
                                        int64_t read_seq) {
    if (user_id <= 0 || session_id.empty()) co_return false;
    const CmdResult r = co_await PushCommand(cur, "HSET", ReadCacheKey(user_id), std::move(session_id),
                   std::to_string(read_seq));
    co_return r.ok;
}

co::Task<std::optional<int64_t>> RedisStore::GetReadSeqCache(
    SeriesWork* cur, std::string session_id, int64_t user_id) {
    if (session_id.empty() || user_id <= 0) co_return std::nullopt;
    const CmdResult r = co_await PushCommand(cur, "GET", ReadSeqKey(session_id, user_id));
    if (!r.ok || r.reply.is_nil()) co_return std::nullopt;
    co_return ReplyInt(r.reply);
}

co::Task<std::optional<int64_t>> RedisStore::SetReadSeqMonotonic(
    SeriesWork* cur, std::string session_id, int64_t user_id,
    int64_t read_seq) {
    if (session_id.empty() || user_id <= 0) co_return std::nullopt;
    if (read_seq < 0) read_seq = 0;
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::ReadSeqSet, "1", ReadSeqKey(session_id, user_id),
                   std::to_string(read_seq));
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
    const CmdResult r = co_await PushCommand(cur, "GET", HotKey(session_id));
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
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::HotRecall, "1",
                   HotKey(session_id),
                   std::to_string(msg_seq),
                   std::move(recalled_json),
                   std::to_string(hot_max_messages_));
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
    const CmdResult r = co_await PushCommand(cur, RedisArgv("HSET", std::move(params)));
    co_return r.ok;
}

co::Task<bool> RedisStore::AddHiddenCache(SeriesWork* cur, int64_t user_id,
                                          std::string session_id,
                                          int64_t msg_seq) {
    if (user_id <= 0 || session_id.empty() || msg_seq <= 0) co_return false;
    const CmdResult r = co_await PushCommand(cur, "HSET", ReadCacheKey(user_id),
                           "h:" + session_id + ":" + std::to_string(msg_seq),
                           "1");
    co_return r.ok;
}

co::Task<bool> RedisStore::SetAdminFlag(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return false;
    const CmdResult r = co_await PushCommand(cur, "SET", AdminKey(user_id), "1");
    co_return r.ok;
}

co::Task<bool> RedisStore::GetAdminFlag(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return false;
    const CmdResult r = co_await PushCommand(cur, "GET", AdminKey(user_id));
    if (!r.ok || !r.reply.is_string()) co_return false;
    co_return r.reply.data().s == "1";
}


co::Task<std::optional<int64_t>> RedisStore::GetLoginLockRemaining(
    SeriesWork* cur, const std::string& account, const std::string& ip,
    int64_t now_ms) {
    const std::string acct = account.empty() ? "-" : account;
    const std::string ip_key = ip.empty() ? "-" : ip;
    int64_t remaining = 0;
    // 账号与 IP 的 hash tag 不同，拆成两次 GET，禁止跨槽 MGET。
    for (const std::string& key :
         {LoginLockAccountKey(acct), LoginLockIpKey(ip_key)}) {
        const CmdResult r = co_await PushCommand(cur, "GET", key);
        if (!r.ok) co_return std::nullopt;
        if (r.reply.is_nil()) continue;
        int64_t until_ms = 0;
        if (r.reply.is_string()) {
            try {
                until_ms = std::stoll(r.reply.data().s);
            } catch (...) {
                until_ms = 0;
            }
        } else if (r.reply.is_integer()) {
            until_ms = r.reply.integer();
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
    // 账号对与 IP 对各自同 tag，但两个维度 tag 不同：串行两次 Lua。
    const std::vector<std::pair<std::string, std::string>> pairs = {
        {LoginFailAccountKey(acct), LoginLockAccountKey(acct)},
        {LoginFailIpKey(ip_key), LoginLockIpKey(ip_key)}};
    bool ok = true;
    for (const auto& [fail_key, lock_key] : pairs) {
        const CmdResult r = co_await PushEvalSha(cur, LuaScript::LoginFailure, "2",
                       fail_key,
                       lock_key,
                       std::to_string(fail_max),
                       std::to_string(lock_seconds),
                       std::to_string(until_ms));
        if (!r.ok) {
            LOG_WARN("record login failure failed key={}", fail_key);
            ok = false;
        }
    }
    co_return ok;
}

co::Task<bool> RedisStore::ResetLoginFailures(SeriesWork* cur,
                                              const std::string& account,
                                              const std::string& ip) {
    const std::string acct = account.empty() ? "-" : account;
    const std::string ip_key = ip.empty() ? "-" : ip;
    bool ok = true;
    for (const std::string& key :
         {LoginFailAccountKey(acct), LoginFailIpKey(ip_key)}) {
        const CmdResult r = co_await PushCommand(cur, "DEL", key);
        ok = ok && r.ok;
    }
    co_return ok;
}

co::Task<std::optional<RedisStore::RateLimitDecision>>
RedisStore::ConsumeRateLimit(SeriesWork* cur, std::string key, double burst,
                             double rate_per_sec, int64_t idle_ttl_ms) {
    if (key.empty() || burst <= 0.0 || rate_per_sec <= 0.0) {
        co_return RateLimitDecision{true, 0};
    }
    if (idle_ttl_ms <= 0) idle_ttl_ms = 600000;
    const CmdResult r = co_await PushEvalSha(cur, LuaScript::RateLimit, "1",
                   std::move(key),
                   std::to_string(burst),
                   std::to_string(rate_per_sec),
                   std::to_string(idle_ttl_ms));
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
    const CmdResult r = co_await PushCommand(cur, "SET", std::move(key), "1", "NX", "EX",
                          std::to_string(ttl_seconds));
    if (!r.ok) co_return false;
    co_return r.reply.is_string() && r.reply.data().s == "OK";
}


co::Task<RedisStore::IdempClaimResult> RedisStore::ClaimClientMessage(
    SeriesWork* cur, UserId user_id, std::string client_msg_id,
    std::string fingerprint, std::string owner, int pending_ttl_sec) {
    // 第 0 个备选 IdempError：任何参数 / Redis 错误都落到这里。
    if (!user_id.valid() || client_msg_id.empty() || fingerprint.empty() ||
        owner.empty()) {
        co_return IdempClaimResult{};
    }
    if (pending_ttl_sec <= 0) pending_ttl_sec = 30;
    const int64_t uid = user_id.value();
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::IdempClaim, "1", IdempKey(uid, client_msg_id),
        std::move(fingerprint), std::move(owner),
        std::to_string(pending_ttl_sec));
    if (!r.ok || !r.reply.is_array() || r.reply.size() < 1) {
        co_return IdempClaimResult{};
    }
    const int64_t code = r.reply[0].is_integer()
                             ? r.reply[0].integer()
                             : ReplyInt(r.reply[0]);
    auto str_at = [&](size_t i) -> std::string {
        return (i < r.reply.size() && r.reply[i].is_string())
                   ? std::string(r.reply[i].data().s)
                   : std::string();
    };
    switch (code) {
        case 0:  // CLAIMED：{0, owner, ''}
            co_return IdempClaimResult{std::in_place_index<1>};
        case 1:  // 指纹不同
            co_return IdempClaimResult{std::in_place_index<2>};
        case 2:  // 同指纹仍在 CLAIMED
            co_return IdempClaimResult{std::in_place_index<3>};
        case 3:  // PREPARED：{3, owner, packed}
            co_return IdempClaimResult{
                std::in_place_index<4>, str_at(1), str_at(2)};
        case 4:  // DONE：{4, owner, packed}，调用方只取 packed
            co_return IdempClaimResult{std::in_place_index<5>, str_at(2)};
        default:
            co_return IdempClaimResult{};
    }
}

co::Task<bool> RedisStore::PrepareClientMessage(
    SeriesWork* cur, UserId user_id, std::string client_msg_id,
    std::string owner, std::string packed, int pending_ttl_sec) {
    if (!user_id.valid() || client_msg_id.empty() || owner.empty() ||
        packed.empty()) {
        co_return false;
    }
    if (pending_ttl_sec <= 0) pending_ttl_sec = 30;
    const int64_t uid = user_id.value();
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::IdempPrepare, "1", IdempKey(uid, client_msg_id),
        std::move(owner), std::move(packed),
        std::to_string(pending_ttl_sec));
    if (!r.ok) {
        LOG_WARN("idemp prepare failed uid={} cid={}", uid, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

co::Task<bool> RedisStore::CompleteClientMessage(
    SeriesWork* cur, UserId user_id, std::string client_msg_id,
    std::string owner, std::string packed, int done_ttl_sec) {
    if (!user_id.valid() || client_msg_id.empty() || owner.empty() ||
        packed.empty()) {
        co_return false;
    }
    if (done_ttl_sec <= 0) done_ttl_sec = 86400;
    const int64_t uid = user_id.value();
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::IdempComplete, "1", IdempKey(uid, client_msg_id),
        std::move(owner), std::move(packed), std::to_string(done_ttl_sec));
    if (!r.ok) {
        LOG_WARN("idemp complete failed uid={} cid={}", uid, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

co::Task<bool> RedisStore::AbortClientMessage(SeriesWork* cur, UserId user_id,
                                              std::string client_msg_id,
                                              std::string owner) {
    if (!user_id.valid() || client_msg_id.empty() || owner.empty()) {
        co_return false;
    }
    const int64_t uid = user_id.value();
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::IdempAbort, "1", IdempKey(uid, client_msg_id),
        std::move(owner));
    if (!r.ok) {
        LOG_WARN("idemp abort failed uid={} cid={}", uid, client_msg_id);
        co_return false;
    }
    const int64_t ok = r.reply.is_integer() ? r.reply.integer()
                                            : ReplyInt(r.reply);
    co_return ok == 1;
}

// 兼容旧签名：内部转强类型 UserId 后直接走上面的协程接口。
co::Task<RedisStore::IdempClaimResult> RedisStore::ClaimIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string fingerprint, std::string owner, int pending_ttl_sec) {
    co_return co_await ClaimClientMessage(
        cur, UserId{user_id}, std::move(client_msg_id),
        std::move(fingerprint), std::move(owner), pending_ttl_sec);
}

co::Task<bool> RedisStore::PrepareIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string owner, std::string packed, int pending_ttl_sec) {
    co_return co_await PrepareClientMessage(
        cur, UserId{user_id}, std::move(client_msg_id), std::move(owner),
        std::move(packed), pending_ttl_sec);
}

co::Task<bool> RedisStore::CompleteIdempotency(
    SeriesWork* cur, int64_t user_id, std::string client_msg_id,
    std::string owner, std::string packed, int done_ttl_sec) {
    co_return co_await CompleteClientMessage(
        cur, UserId{user_id}, std::move(client_msg_id), std::move(owner),
        std::move(packed), done_ttl_sec);
}

co::Task<bool> RedisStore::AbortIdempotency(SeriesWork* cur, int64_t user_id,
                                            std::string client_msg_id,
                                            std::string owner) {
    co_return co_await AbortClientMessage(
        cur, UserId{user_id}, std::move(client_msg_id), std::move(owner));
}

co::Task<bool> RedisStore::RoomJoinAtomic(SeriesWork* cur, int64_t room_id,
                                           int64_t user_id,
                                           std::string comet_id,
                                           std::string fencing_token,
                                           int64_t expire_at_ms) {
    if (room_id <= 0 || user_id <= 0 || comet_id.empty() ||
        fencing_token.empty()) {
        co_return false;
    }
    if (expire_at_ms <= 0) expire_at_ms = NowMsSystem() + 30000;
    const std::string member =
        comet_id + "|" + fencing_token + "|" + std::to_string(user_id);
    const std::string field = comet_id + "|" + fencing_token;
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::RoomJoin, "3", RoomOnlineKey(room_id),
        RoomNodesKey(room_id), RoomExpiryKey(room_id), member, comet_id, field,
        std::to_string(expire_at_ms));
    if (!r.ok) {
        LOG_WARN("room join atomic failed room={} user={}", room_id, user_id);
        co_return false;
    }
    co_return true;
}

co::Task<bool> RedisStore::RoomLeaveAtomic(SeriesWork* cur, int64_t room_id,
                                           int64_t user_id,
                                           std::string comet_id,
                                           std::string fencing_token) {
    if (room_id <= 0 || user_id <= 0 || comet_id.empty()) {
        co_return false;
    }
    const std::string member =
        comet_id + "|" + fencing_token + "|" + std::to_string(user_id);
    const std::string field = comet_id + "|" + fencing_token;
    const CmdResult r = co_await PushEvalSha(
        cur, LuaScript::RoomLeave, "3", RoomOnlineKey(room_id),
        RoomNodesKey(room_id), RoomExpiryKey(room_id), member, comet_id, field);
    if (!r.ok) {
        LOG_WARN("room leave atomic failed room={} user={}", room_id, user_id);
        co_return false;
    }
    co_return true;
}

co::Task<std::optional<RedisStore::RoomPresenceRead>>
RedisStore::ReadRoomPresenceClean(SeriesWork* cur, int64_t room_id,
                                  int64_t now_ms) {
    RoomPresenceRead out;
    if (room_id <= 0) co_return out;
    const CmdResult raw =
        co_await PushCommand(cur, "SMEMBERS", RoomOnlineKey(room_id));
    if (!raw.ok || !raw.reply.is_array()) co_return std::nullopt;
    std::vector<std::string> comets;
    for (size_t i = 0; i < raw.reply.size(); ++i) {
        if (!raw.reply[i].is_string()) continue;
        const std::string member = raw.reply[i].data().s;
        const size_t bar = member.find('|');
        if (bar == std::string::npos || bar == 0) continue;
        comets.push_back(member.substr(0, bar));
    }
    std::sort(comets.begin(), comets.end());
    comets.erase(std::unique(comets.begin(), comets.end()), comets.end());
    std::vector<std::pair<std::string, std::string>> fences;
    fences.reserve(comets.size());
    for (const auto& comet : comets) {
        const CmdResult fr =
            co_await PushCommand(cur, "GET", FenceKey(comet));
        if (!fr.ok) co_return std::nullopt;
        std::string fence;
        ParseFenceValue(fr.reply, &fence);
        fences.emplace_back(comet, std::move(fence));
    }
    RedisArgv eval;
    eval.cmd = "EVALSHA";
    eval.params.push_back(std::string());
    eval.params.push_back("3");
    eval.params.push_back(RoomOnlineKey(room_id));
    eval.params.push_back(RoomNodesKey(room_id));
    eval.params.push_back(RoomExpiryKey(room_id));
    eval.params.push_back(std::to_string(now_ms));
    eval.params.push_back(std::to_string(fences.size()));
    for (const auto& [comet, fence] : fences) {
        eval.params.push_back(comet);
        eval.params.push_back(fence);
    }
    const CmdResult r =
        co_await EvalSha(cur, LuaScript::RoomReadClean, std::move(eval));
    if (!r.ok || !r.reply.is_array()) co_return std::nullopt;
    if (r.reply.size() >= 1) out.count = ReplyInt(r.reply[0]);
    for (size_t i = 1; i < r.reply.size(); ++i) {
        if (!r.reply[i].is_string()) continue;
        std::string c = r.reply[i].data().s;
        if (!c.empty()) out.comets.push_back(std::move(c));
    }
    std::sort(out.comets.begin(), out.comets.end());
    out.comets.erase(std::unique(out.comets.begin(), out.comets.end()),
                     out.comets.end());
    co_return out;
}

co::Task<std::optional<int64_t>> RedisStore::GetRoomOnlineCount(
    SeriesWork* cur, int64_t room_id) {
    if (room_id <= 0) co_return int64_t{0};
    auto read = co_await ReadRoomPresenceClean(cur, room_id, NowMsSystem());
    if (!read) co_return std::nullopt;
    co_return read->count;
}

co::Task<std::optional<std::vector<std::string>>> RedisStore::GetRoomNodes(
    SeriesWork* cur, int64_t room_id) {
    if (room_id <= 0) co_return std::vector<std::string>{};
    auto read = co_await ReadRoomPresenceClean(cur, room_id, NowMsSystem());
    if (!read) co_return std::nullopt;
    co_return read->comets;
}

co::Task<std::optional<std::string>> RedisStore::GetConnComet(
    SeriesWork* cur, int64_t user_id, std::string conn_id) {
    if (user_id <= 0 || conn_id.empty()) co_return std::string();
    const CmdResult r = co_await PushCommand(cur, "HGET", RouteKey(user_id),
                                             std::move(conn_id));
    if (!r.ok) co_return std::nullopt;
    if (!r.reply.is_string()) co_return std::string();
    co_return ValueComet(r.reply.data().s);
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
    // special:{sid} 与 recall:user:{uid} 的 hash tag 不同：先写 special
    // （单 key Lua），再逐用户串行 SADD（每个 key 槽位不同，不能多键命令）。
    const CmdResult sr = co_await PushEvalSha(cur, LuaScript::RecordRecall, "1", SpecialSeqKey(session_id),
                           std::to_string(target_seq),
                           std::to_string(control_seq));
    bool ok = sr.ok;
    for (int64_t uid : user_ids) {
        if (uid <= 0) continue;
        const CmdResult r = co_await PushCommand(cur, "SADD", RecallUserKey(uid), session_id);
        ok = ok && r.ok;
    }
    if (!ok) {
        LOG_WARN("record recall seqs failed session={} target={} control={}",
                 session_id, target_seq, control_seq);
    }
    co_return ok;
}

co::Task<std::optional<std::vector<std::string>>>
RedisStore::GetRecallSessions(SeriesWork* cur, int64_t user_id) {
    if (user_id <= 0) co_return std::vector<std::string>{};
    const CmdResult r = co_await PushCommand(cur, "SMEMBERS", RecallUserKey(user_id));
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
    const CmdResult r = co_await PushCommand(cur, "ZCOUNT", SpecialSeqKey(session_id),
                   "(" + std::to_string(after_seq < 0 ? 0 : after_seq),
                   "+inf");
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
    const CmdResult r = co_await PushCommand(cur, "HSET", ReadCacheKey(user_id), "_groups", joined,
                           "_groups_loaded", "1");
    co_return r.ok;
}

co::Task<bool> RedisStore::InvalidateUserGroupCache(
    SeriesWork* cur, std::vector<int64_t> user_ids) {
    std::sort(user_ids.begin(), user_ids.end());
    user_ids.erase(std::unique(user_ids.begin(), user_ids.end()),
                   user_ids.end());
    bool ok = true;
    // read:{uid} 的 tag 是用户维度，不能跨槽多键 DEL：逐用户串行删除。
    for (int64_t uid : user_ids) {
        if (uid <= 0) continue;
        const CmdResult r = co_await PushCommand(cur, "DEL", ReadCacheKey(uid));
        ok = ok && r.ok;
    }
    co_return ok;
}

}  // namespace zvcast
