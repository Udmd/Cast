# 发送管线与强类型 ID 优化

本轮改动分两部分：

1. **上行发送管线重构**：新建 `logic/message_pipeline.h/.cpp`，把单聊/群聊消息发送抽成 `UpstreamSendFlow`，供 WS `SendUpstreamMessage` 与 HTTP `POST /api/message/send` 共用，并补齐 `persist_only` / `push_only` 拆分记录与房间广播辅助。
2. **类型与状态机收敛**：入口边界统一强类型 `UserId` / `RoomId`；幂等 Claim 返回 `std::variant` 六态并 `std::visit` 穷尽处理；会话 ID / 正整数解析统一使用零分配 `std::from_chars`。

---

## 1. 上行发送管线（`UpstreamSendFlow`）

### 1.1 两条 series 的职责

| series | 承载内容 |
|--------|----------|
| `request_series` | 父请求 series：Kafka `ProduceBatch`、最终并行收尾（热窗口/recent/幂等 DONE）、回包 |
| `seq_series` | 发号分支 series，默认等于 `request_series`；并行拉路由时切到分支 1 的 branch series，汇合后切回 |

### 1.2 五个核心协程

- `Run(Self self, RouteFetch fetch_routes, bool routes_ready)`
  - `routes_ready=true`（路由缓存命中 / 房间扩散模式）：直接 `co_await PrepareMessage(self)`。
  - 否则 `co_await co::Await<>` 包装 `series_fanout(request_series, 2, ...)`：
    - 分支 0：`FetchRoutesOnBranch(branch)` 拉 Redis 路由（默认 `GetUserRoutesBatch`，也支持自定义 `RouteFetch`）；
    - 分支 1：`co::Spawn(PrepareOnBranch(self, &next))` 并行执行 `Claim → INCR → Prepare`。
    - 汇合后仅当 `next == Next::kProduce` 才 `co_await ProduceAndAck(self)`。
- `PrepareMessage(Self self)`：按代码顺序串起 `ClaimClientMessage` → 限流 → `AllocateMessageSeq`（失败则 `co_await AbortClaim(self)`）→ `FillNewMessage` → `PrepareClientMessage`。
- `ProduceAndAck(Self self)`：构造 Kafka 记录（1 条 `persist_only` + N 条推送/扩散记录）→ `co_await ProduceBatch` → 成功后 `ParallelThen` 并行分叉 `CacheRecentOn`（热窗口 + recent）与 `CompleteIdempRetry`（3 次 `for` 循环按值重试）→ 触发 `on_kafka_ok`。
- `PrepareOnBranch(Self self, std::atomic<Next>* next)`：串行 `PrepareMessage` 后把 `next_` release 写回。
- `CompleteIdempRetry(...)`：参数全部按值拷贝进协程帧；完成幂等状态 DONE。

### 1.3 生命周期

- `Start()` 入口先判空 `request_series`：空 series 上任务会被 dismiss、`co::Await` 回调永不到来，协程会永久挂起并泄漏 `shared_from_this()` 引用。判空失败同步回调错误并返回 `false`。
- 正常路径 `co::Spawn(Run(shared_from_this(), ...))`，把 `shared_from_this()` **按值传入根协程 `Run` 的协程帧**；异步回调里只拿裸指针/值，不再层层捕获 `self`，协程结束帧销毁时 `flow` 自然析构。

### 1.4 Kafka 记录拆分与协议扩展

`proto/zvcast.proto` 的 `PushToCometRequest` 只增不改，新增两个字段：

| 字段 | 含义 |
|------|------|
| `bool persist_only = 16` | 仅 Persist 组落盘（写 MySQL），Push 组跳过 |
| `bool push_only = 17` | 仅 Push 组推送，Persist 组跳过；`comet_id` 非空时定向到该 Comet |

发送管线每次发送产出的 batch：

1. 1 条 `persist_only`：清空 targets，只带完整 `ChatMessage`；
2. N 条 `push_only`：
   - 路由已就绪：按 `comet_id` 聚合 targets，每台目标 Comet 一条定向记录；
   - 房间扩散模式（`diffusion_mode`）：1 条 `comet_id` 为空的扩散记录；
   - 路由预取失败：降级 1 条 `comet_id` 为空、带全量 targets 的记录，由 Job Push 再查路由。

Job 侧配套：

- `job/push_handler.cpp`：跳过 `persist_only`；`push_only && comet_id 非空` 直接 `SendWithRetry` 到目标 Comet，不再二次查路由。
- `job/persist_handler.cpp`：跳过 `push_only`。旧记录两标记均为 false，保持 Push/Persist 两组都处理，向后兼容。

### 1.5 HTTP 发消息入口与房间广播

- 新增 `POST /api/message/send`，与 WS 共用 `UpstreamSendFlow`；`from_user_id` 取鉴权 token 对应用户，`to_user_id`/`group_id` 走与 WS 相同的校验口径。
  - 兼容基础版 e2e 断言：无目标的空请求（`{}`）返回 404，不新增发消息路径。
- 记录拆分辅助函数全部接收强类型 `UserId` / `RoomId`：
  - `AppendPersistOnlyRecord(out, base, session_key)`
  - `AppendCometPushRecord(out, base, session_key, comet_id)`
  - `AppendRoomFanoutRecord(out, base, RoomId room)`
  - `ProduceRoomBroadcast(SeriesWork*, KafkaProducer*, base_record, RoomId, target_comets)`：`co::Task<void>`，产 1 条 persist_only + N 条定向/扩散记录。

### 1.6 内存泄漏检查脚本

新增：

- `scripts/leak_check.sh`：扫描 `logs/*.out` 中的 ASAN/LSAN 报告、double-free、use-after-return/scope 等；分配栈出现项目源码路径即判失败，第三方未插桩库（OpenSSL/libcrypto）的一次性全局分配按 CMake 口径忽略。
- `scripts/lsan.supp`：LSAN 抑制文件（OpenSSL 进程级一次性分配）。

---

## 2. 强类型 ID 边界收敛

### 2.1 入口解析

`logic/message_pipeline.h` 新增：

```cpp
struct UpstreamTarget {
    UserId from;
    UserId to;        // 单聊对端；群聊为 UserId{}
    RoomId room;      // 聊天室；当前消息发送为 RoomId{}
    Scene scene;
    int64_t group_id;
    std::string session_id;
    std::string client_msg_id;
    std::string content_json;
    std::string comet_id;
    std::string conn_id;
};

Result<UpstreamTarget> ParseUpstreamTarget(const UpstreamMessageRequest& req);
```

- `LogicHandler::SendUpstream` 在分发单聊/群聊前一次性调用 `ParseUpstreamTarget(*req)`，完成正整数校验并把裸 `int64_t` 转成 `UserId` / `RoomId`；失败按 `Error.code` 回包。
- `SendChat` / `SendGroupChat` 签名改为接收 `const UpstreamTarget&`，内部不再触碰 `req->from_user_id()` 等裸字段。
- `UpstreamSendFlow::Request` 的 `from/to/peer` 改为 `UserId`、`room` 改为 `RoomId`；`Target.user_id` 改为 `Target.user`（`UserId`）。
- `logic/model.h` 新增 `MakeRoomSessionId(RoomId)`。
- `common/strong_id.h` 的 `static_assert` 补全双向检查：
  - `sizeof(UserId) == sizeof(int64_t)`、`is_trivially_copyable_v<UserId>`；
  - 禁止裸整数隐式转换、禁止 `UserId`/`RoomId` 互相隐式转换与构造；
  - `UserId{int64_t}` 显式构造可用，字面量 `0` 必须写 `UserId{}` / `RoomId{}`。

---

## 3. `std::variant` 幂等状态机

`logic/redis_store.h`：

```cpp
struct IdempError {};
struct IdempAcquired {};
struct IdempConflict {};
struct IdempInFlight {};
struct IdempPrepared { std::string owner; std::string packed; };
struct IdempDone { std::string packed; };

using IdempClaimResult =
    std::variant<IdempError, IdempAcquired, IdempConflict, IdempInFlight,
                 IdempPrepared, IdempDone>;
```

- 第 0 个备选固定为 `IdempError`，默认构造安全（参数/Redis 错误都落到这里）。
- 仅 `IdempPrepared` 拥有 `{owner, packed}`、仅 `IdempDone` 拥有 `{packed}`，其他状态无冗余字段。
- `RedisStore::ClaimIdempotency` 改为用 `std::in_place_index` 构造对应状态。
- `UpstreamSendFlow::ClaimClientMessage` 使用 `std::visit(Overloaded{...}, claim)` 穷尽处理 6 种状态；漏写任一分支直接编译失败。需要 `co_await` 的 DONE 热窗口补写放到 visit 之后，仅当 visit 分类出 `kDone` 时执行。

---

## 4. `std::from_chars` 零分配严格解析

`logic/model.h` 的 `ParsePositiveId` / `ParseSingleSessionPeers` 使用 `std::from_chars`：

- 整段必须完全匹配正整数：要求 `ec == errc{}` 且 `ptr == end`；
- 拒绝尾随垃圾（`single:1:2x`）、前导空格、`0`、负数、超出 `int64_t` 的溢出；
- 无 `substr` 堆分配、无 `try/catch`；Logic 鉴权与 Job 落盘共用同一套实现。

---

## 5. 测试与验证结果

### 5.1 单元测试

| 构建 | 命令 | 结果 |
|------|------|------|
| Release `build/` | `./build/tests/unit_tests` | **126/126 通过** |
| ASAN Debug `build-asan/` | `./build-asan/tests/unit_tests` | **128/128 通过**（Debug 额外包含 2 个 `CoTaskDeathTest`） |

`tests/test_co_task.cpp`（Release `build/`）：

- 6 个测试全部通过；Debug/ASAN 下额外包含 2 个 `CoTaskDeathTest`：
  - `DroppedCallbackAbortsInDebug`
  - `DoubleCallbackAbortsInDebug`
  - 以及 `SeriesEndsOnlyAfterCoroutineFinishes`。

`tests/test_strong_id.cpp` 扩展覆盖：

- 编译期断言：`UserId` / `RoomId` 不可隐式转换、不可互相构造、`MakeSingleSessionId` / `MakeRoomSessionId` 参数类型约束；
- `operator<=>` 比较、`std::hash`、`fmt::format`；
- `ParsePositiveId` 严格解析（接受 `1` 与 `INT64_MAX`；拒绝空串/`0`/负数/前导空格/尾随垃圾/溢出）；
- `ParseSingleSessionPeers` 拒绝 `single:1:2x`、`single:1x:2`、前导空格、`0`、负数、`9223372036854775808` 溢出、多分隔符 `single:1:2:3`。

### 5.2 全链路 e2e（Release 构建）

| 脚本 | 结果 |
|------|------|
| `scripts/e2e_smoke.py --no-web` | **32/32 通过** |
| `scripts/e2e_group.py --no-web` | **28/28 通过** |
| `scripts/e2e_sync.py --no-web` | **13/13 通过** |
| `scripts/e2e_recall.py --no-web` | **19/19 通过** |
| `scripts/e2e_typing_receipt.py --no-web` | **12/12 通过** |
| HTTP `POST /api/message/send` 发送 + 相同 `client_msg_id` 回放 | 通过：两次返回相同 `msg_id` / `msg_seq` |

### 5.3 ASAN / LSAN 验收（`ENABLE_ASAN=ON`）

- 构建：`cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DENABLE_ASAN=ON`。
- 用 `BUILD_DIR=$PWD/build-asan CONF_DIR=$HOME/zvcast-conf ./scripts/start_all.sh` 启动 ASAN 版 logic / comet / job。
- `python3 scripts/e2e_smoke.py --no-web`：**32/32 通过**。
- 停止服务后执行 `./scripts/leak_check.sh`：**exit 0**，零项目代码泄漏、零悬垂栈引用；仅忽略 OpenSSL/libcrypto 第三方一次性 904 字节全局分配。

### 5.4 已知基线问题（与本轮改动无关）

- `scripts/e2e_rate_limit.py` 结果为 **14/15**：`burst send gets some ACKs and some 1007 errors` 失败（120 条突发全部 ACK）。原实现使用每用户 + 每会话两个独立令牌桶，当前速率下突发不会触发 1007；属于改动前既有行为，本轮未修改限流语义。

### 5.5 范围说明

- `ProduceGlobalBroadcast` 未实现：全站广播属于 v0.5 能力，当前没有 `/api/admin/broadcast` 入口与对应 Job 消费链路，未添加空壳代码。
