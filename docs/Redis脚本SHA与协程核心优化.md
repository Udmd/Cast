# Redis 脚本 SHA 与协程核心优化

本轮优化聚焦 RedisStore 的 Lua 脚本交付方式与协程执行核心：

1. `ScriptSha` 线程安全不可变快照，启动期预加载全部 Lua 脚本（当前仓库 20 个（含聊天室在线/节点脚本）），热路径全部改走 `EVALSHA`，`NOSCRIPT` 自动重载并原地替换 SHA。
2. 原生 `RedisStore::TaskAwaiter` 与 `Exec` / `EvalSha` 协程核心；Cluster 重定向循环最多 3 跳；RAII `RedisConnSlot` 管理连接配额。
3. 幂等四接口直接协程化并接收强类型 `UserId`；其余接口通过 `PushCommand` / `PushEvalSha` 薄包装复用同一核心。

---

## 1. `ScriptSha` 不可变快照

`logic/redis_store.h/.cpp`：

```cpp
class ScriptSha {
   public:
    using Snapshot = std::shared_ptr<const std::string>;
    Snapshot Get() const;              // 锁内只拷贝智能指针（原子引用计数，零堆分配）
    void Set(std::string sha);         // make_shared<const std::string> 全新快照替换
    void ClearIf(const Snapshot& used);// 按指针相等比较：仅清自己用过的旧快照
   private:
    mutable std::mutex mu_;
    Snapshot snap_;
};
```

- `Get()` 返回快照；并发读不阻塞、不产生堆分配。
- `Set()` 每次构造全新的 `const std::string` 快照，旧快照由持有它的协程帧/局部变量保活。
- `ClearIf(used)` 比较 `snap_.get() == used.get()`，避免多个线程并发 `NOSCRIPT` 时误清其它线程刚加载成功的新快照。

### 启动期预加载

`RedisStore::Init`：

- 单机模式：`PING` 成功后按脚本表顺序逐个 `SCRIPT LOAD`，把返回的 SHA 写入 `script_shas_[i]`；任一加载失败直接启动失败。
- Cluster 模式：对 `CLUSTER SLOTS` 得到的每个主节点逐个 `SCRIPT LOAD` 并记录 SHA。

> 当前仓库实际有 20 个 Lua 脚本（路由 2、号段 3、近期窗口 2、已读 1、幂等 4、热窗口 3、限流 1、登录失败 1、撤回登记 1、聊天室在线/节点 2），`LuaScript` 枚举与 `kScriptSources` 表通过 `static_assert` 固定一一对应，全部预加载。

---

## 2. 原生 `TaskAwaiter` 与 `Exec` / `EvalSha`

### 2.1 `RedisStore::TaskAwaiter`

- 作为协程帧局部变量；回调仅捕获 `[this]`，8 字节可平凡拷贝，`std::function` 小对象内联零分配：

```cpp
auto done = [this](WFRedisTask* t) { ... };
static_assert(std::is_trivially_copyable_v<decltype(done)>);
static_assert(sizeof(done) == sizeof(void*));
```

- 同步失败（空 `series` / 空 URL / `create_redis_task` 失败 / `series_push` 失败）：直接置失败并返回 `false`，不挂起、不等待永不触发的回调。
- 异步回调与 `await_suspend` 通过 `arrived` 原子会合，保证 resume 恰好一次。
- 实现 `set_asking(true)`、收发超时、结果拷贝到 `protocol::RedisValue value`。

### 2.2 `Exec`

```cpp
co::Task<CmdResult> Exec(SeriesWork* cur, const RedisArgv* argv, bool allow_error);
```

- 以 `for (int hop = 0;; ++hop)` 循环处理 Cluster：
  - `MOVED <slot> <host:port>`：刷新 `slot_urls_[slot]` 后重发，`asking=false`；
  - `ASK ...`：不刷槽表，下一跳 `task.asking=true` 带 `ASKING` 直发；
  - 重定向上限 **3 跳**，超过打 ERROR 返回失败。
- `allow_error=true` 时 Redis error 不写 ERROR 日志并保留在 `reply` 中，供 `EvalSha` 判断 `NOSCRIPT`；`false` 时沿用原错误日志。
- RAII `RedisConnSlot` 构造时 `AcquireRedisConn()`，析构时确定性 `ReleaseRedisConn()`；无论正常返回、Cluster 超限、传输失败还是任务 push 失败，任一路径 `co_return` 都归还连接配额。
- 使用 `RedisArgv`（命令名 `cmd` 与参数 `params` 分离）：

```cpp
struct RedisArgv {
    std::string cmd;
    std::vector<std::string> params;
    template <typename... S>
    static RedisArgv Make(std::string command, S&&... args); // Strings(S&&...) 折叠移动构造
};
```

### 2.3 `EvalSha` 与 NOSCRIPT 自动重载

```cpp
co::Task<CmdResult> EvalSha(SeriesWork* cur, LuaScript id, RedisArgv eval);
```

流程：

1. 取 `ScriptSha::Snapshot used = script.Get()`；若尚未加载则 `SCRIPT LOAD` 后 `Set` 并重新取快照。
2. `eval.cmd = "EVALSHA"`，`eval.params[0] = *used`。
3. `Exec(cur, &eval, true)`：
   - 成功直接返回；
   - 非 `NOSCRIPT` 的 Redis error 打日志返回；
   - `NOSCRIPT`：
     - `script.ClearIf(used)` 只清理本次用过的旧快照；
     - 若其它线程已通过 `Set` 装入新快照（指针不同），直接复用其 SHA，不重复 `SCRIPT LOAD`；
     - 否则重新 `SCRIPT LOAD`（Cluster 下加载到每个主节点并校验 SHA 一致），`Set` 快照；
     - **仅原地替换** `eval.params[0]`，不重建参数表；最多重试 5 次。

### 2.4 `PushCommand` / `PushEvalSha` 薄包装

当前仓库公开 Redis 接口均为 `co::Task` 协程风格，因此包装实现为直接返回 `co::Task<CmdResult>` 的协程薄层（无需回调 + `co::Spawn` 桥接，避免额外一次调度与回调生命周期管理）：

```cpp
template <typename... S>
co::Task<CmdResult> PushCommand(SeriesWork* cur, std::string cmd, S&&... args);
template <typename... S>
co::Task<CmdResult> PushEvalSha(SeriesWork* cur, LuaScript id, S&&... args);
```

- `RedisArgv::Make` / `Strings(S&&...)` 全程 `std::forward` + `emplace_back` 移动构造，避开 `std::initializer_list` 强制拷贝。
- 其余 20 余个接口全部从 `EVAL + std::initializer_list` 改为 `PushEvalSha` / `PushCommand`。
- 旧的 `Cmd` 结构体与 `RedisTaskAwaiter` 已删除；`CmdState` / `EvalShaState` 在当前基线本就不存在，无残留。

### 2.5 幂等四接口直接协程化

`logic/redis_store.h/.cpp` 新增（替换上行热路径）：

```cpp
co::Task<IdempClaimResult> ClaimClientMessage(SeriesWork*, UserId user_id,
    std::string client_msg_id, std::string fingerprint, std::string owner,
    int pending_ttl_sec);
co::Task<bool> PrepareClientMessage(SeriesWork*, UserId user_id,
    std::string client_msg_id, std::string owner, std::string packed,
    int pending_ttl_sec);
co::Task<bool> CompleteClientMessage(SeriesWork*, UserId user_id,
    std::string client_msg_id, std::string owner, std::string packed,
    int done_ttl_sec);
co::Task<bool> AbortClientMessage(SeriesWork*, UserId user_id,
    std::string client_msg_id, std::string owner);
```

- 全部按值接收 `UserId`，直接 `co_await PushEvalSha`，没有 `co::Await` 桥接层。
- 原有 `ClaimIdempotency` / `PrepareIdempotency` / `CompleteIdempotency` / `AbortIdempotency` 保留为兼容薄包装（转 `UserId{user_id}` 调用新接口）。
- `logic/message_pipeline.cpp` 的 `ClaimClientMessage` / `PrepareClientMessage` / `CompleteIdempRetry` / `AbortClaim` 已切换到上述强类型接口，`CompleteIdempRetry` 参数改为 `UserId` 按值传递。

---

## 3. 新增测试与脚本

- `tests/test_script_sha.cpp`（加入 `unit_tests`，同时链接 `zvcast_redis`）：
  - `SetGetAndDefaultEmpty`：默认空、Set/Get、再 Set 生成新快照且旧快照内容不变；
  - `ClearIfOnlyClearsSameSnapshot`：旧快照 `ClearIf` 不误清新快照，当前快照可清，空快照不清理；
  - `GetCopiesSharedPointerNotString`：两次 Get 指向同一底层 string；
  - `ConcurrentReadersAndWriterNoDataRace`：4 读者 + 1 写者并发。
- `tests/script_sha_repro.cpp`（独立可执行 `script_sha_repro`）：
  - 默认 `script` 组：`ScriptSha` 并发读写；
  - `raw` 对照组：裸 `std::string` 无锁并发读写，ASan 下应捕获内存错误。
- `scripts/e2e_script_flush.py`：
  - 多连接并发发送单聊消息，同时后台循环 `SCRIPT FLUSH`；
  - 断言零业务错误、ACK 数 = 发送数，并在停止 flush 后再发一条验证自动重载恢复。

---

## 4. 测试结果

### 4.1 单元测试

| 构建 | 命令 | 结果 |
|------|------|------|
| Release `build/` | `./build/tests/unit_tests` | **130/130 通过**（33 套件，含 4 个 `ScriptSha` 测试） |
| ASAN Debug `build-asan/` | `ASAN_OPTIONS=detect_leaks=1 ./build-asan/tests/unit_tests` | **132/132 通过**（34 套件，含 `CoTaskDeathTest`） |

### 4.2 `script_sha_repro`（ASAN 构建）

| 组 | 命令 | 结果 |
|----|------|------|
| `ScriptSha` | `ASAN_OPTIONS=detect_leaks=1 ./build-asan/tests/script_sha_repro script` | exit 0，零 ASAN 报告 |
| 裸 `std::string` 对照 | `ASAN_OPTIONS=detect_leaks=1 ./build-asan/tests/script_sha_repro raw` | 复现两次均立即报 `ERROR: AddressSanitizer: heap-use-after-free` 并 abort（exit 134） |

### 4.3 全链路 e2e（Release）

| 脚本 | 结果 |
|------|------|
| `scripts/e2e_smoke.py --no-web` | **32/32 通过** |
| `scripts/e2e_group.py --no-web` | **28/28 通过** |
| `scripts/e2e_sync.py --no-web` | **13/13 通过** |
| `scripts/e2e_recall.py --no-web` | **19/19 通过** |
| `scripts/e2e_script_flush.py --no-web` | **4/4 通过**：100 条发送全部 ACK，0 业务错误，期间 `SCRIPT FLUSH` 188 次，flush 后探针成功 |

### 4.4 ASAN 运行期（`ENABLE_ASAN=ON` 构建服务）

- 启动：`BUILD_DIR=$PWD/build-asan CONF_DIR=$HOME/zvcast-conf ./scripts/start_all.sh`，`ASAN_OPTIONS=detect_leaks=1:halt_on_error=0:abort_on_error=0`。
- `python3 scripts/e2e_smoke.py --no-web`：**32/32 通过**。
- `python3 scripts/e2e_script_flush.py --no-web`：**4/4 通过**：100 条发送全部 ACK，0 业务错误，期间 `SCRIPT FLUSH` 222 次，flush 后探针成功，脚本自动重载恢复正常。
- 运行期间 `logs/logic_server.out` 为空：**零 ASAN/LSAN 报告**；停止服务后 `./scripts/leak_check.sh` 返回 **exit 0**，零项目代码泄漏、零悬垂栈引用（仅 job 进程存在第三方 OpenSSL/libcrypto 一次性 904 字节分配，按既有口径忽略）。
