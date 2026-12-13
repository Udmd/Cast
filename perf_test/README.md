## 压测工具说明

一键按建议顺序跑压测（冒烟 → 握手风暴 → ACK 预热 → ACK 正式）：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
./scripts/start_all.sh
./scripts/perf_bench.sh
```

`scripts/start_all.sh` 使用 `build/` 里的二进制，所以正式报数请把 Release 编进 `build/`，不要拿 Debug 容器报 QPS。`./scripts/perf_bench.sh --quick` 缩小规模；`--room-fanout` 测房间扇出与 Kafka/Job/MySQL 是否跟得上；`--full` 追加房间扇出 / HTTP / 业务流程；`--heavy` 才用 README 第四节里「100 连接 × 1 万条尽快发送」的规模（单机容易打满 Kafka/RPC，出现业务错误则结果作废）。

**SLA 口径只有 `async_ws_bench` 的完成 ACK QPS**（四条件全 0）。`load_tester --mode ws_send`、`http_bench`、`biz_flow` **不报 SLA**。新压测账号须先 `--messages 1 --pipeline 1` 预热 Redis seq，再打正式组。`perf_bench.sh` 环境变量：`HS_CONNS`、`ACK_*`、`ROOM_*`。

本目录提供多种 C++ 测试/压测客户端：

| 工具 | 用途 | 能否报 QPS |
|-----|------|-----------|
| `async_ws_bench` | epoll WebSocket 完整 ACK 链路 | **唯一 SLA**：完成 ACK QPS |
| `http_bench` | HTTP API 压测（epoll） | 否。只按 Content-Length 切分，不支持 chunked；body 里 `from_user_id` 服务端忽略 |
| `ws_client_cli` | 功能验证命令行客户端 | 否 |
| `load_tester` | `ws_send` / `http_history` / `biz_flow` | 否。`biz_flow` 建房需 **admin** token |

### 一、编译方式

在工程根目录下执行：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
```

`scripts/start_all.sh` 启动的是 `build/` 中的服务。若只编压测客户端、不启动本仓库脚本，也可以用独立目录（例如 `build-release`）并自行指定二进制路径。

主要可执行文件路径：

- `build/perf_test/ws_client_cli`
- `build/perf_test/load_tester`
- `build/perf_test/async_ws_bench`
- `build/perf_test/http_bench`
- `scripts/perf_bench.sh`

### 二、ws_client_cli：功能验证 WebSocket 客户端

#### 2.1 参数说明

```bash
./build/perf_test/ws_client_cli \
  --account <账号> \
  --password <密码> \
  [--logic-host 127.0.0.1] \
  [--logic-port 9101] \
  [--comet-host 127.0.0.1] \
  [--comet-port 9200] \
  [--to-user <uid>] | [--room-id <room_id>]
```

- `--account/--password`：登录账号、密码（与 HTTP `/api/login` 保持一致）。
- `--logic-host/--logic-port`：logic HTTP 地址（默认 `127.0.0.1:9101`）。
- `--comet-host/--comet-port`：comet WebSocket 地址（默认 `127.0.0.1:9200`）。
- `--to-user`：单聊目标用户 ID，进入单聊模式。
- `--room-id`：聊天室 `room_id`，进入聊天室模式。

#### 2.2 使用流程

1. 客户端通过 HTTP 调用 `/api/login` 获取 `user_id/token`。
2. 用 Bearer token 调用 `POST /api/ws_ticket` 换短票；失败时回退 `token=`（`ws_ticket_required=false`）。
3. 使用 `ticket` 建立 `ws://comet_host:comet_port/ws?ticket=...` 连接。
3. 终端中逐行输入文本，每行会被包装为：
   - 单聊：`{"type":"single_chat","to_user_id":...,"content":{"text":...}}`
   - 聊天室：`{"type":"chatroom","room_id":room_id,"content":{"text":...}}`
4. 收到服务器下行消息会在终端打印 `"[RECV] ..."`。

示例：

```bash
./build/perf_test/ws_client_cli \
  --account user1 --password 123456 \
  --to-user 2
```

聊天室示例：

```bash
./build/perf_test/ws_client_cli \
  --account user1 --password 123456 \
  --room-id 1001
```

### 三、load_tester：压测客户端

`load_tester` 通过 `--mode` 切换不同压测场景，核心公共参数如下：

```bash
./build/perf_test/load_tester \
  --mode <ws_send|http_history|biz_flow> \
  --connections N \
  --io-threads M \
  --messages-per-conn K \
  --interval-ms T \
  [功能相关参数...]
```

- `--connections N`：总连接数 / 虚拟用户数量（默认 10）。
- `--io-threads M`：工作线程数（默认 4）。
- `--messages-per-conn K`：
  - `ws_send`：每连接发送的消息条数。
  - `http_history`：每线程执行的请求次数。
  - `biz_flow`：每个虚拟用户执行完整业务脚本的次数。
- `--interval-ms T`：两次消息/请求之间的睡眠时间（默认 10ms）。

程序结束时会输出：

- `sent`：成功请求/消息总数。
- `failed`：失败次数。
- `duration`：总耗时（秒）。
- `approx QPS`：近似 QPS（`sent / duration`）。

#### 3.1 WebSocket 发消息压测（mode=ws_send）

用途：压测 comet 的 WebSocket 收发性能（单聊/聊天室）。

额外参数（与 `ws_client_cli` 相同风格）：

- `--logic-host/--logic-port`：logic HTTP，用于登录。
- `--comet-host/--comet-port`：comet WebSocket。
- `--account/--password`：账号、密码（所有连接可以共用或配合前缀策略）。
- `--to-user`：单聊目标用户 ID（单聊模式）。
- `--room-id`：聊天室 ID（聊天室模式）。

示例：100 条连接压单聊

```bash
./build/perf_test/load_tester \
  --mode ws_send \
  --logic-host 127.0.0.1 --logic-port 9101 \
  --comet-host 127.0.0.1 --comet-port 9200 \
  --account user --password 123456 \
  --to-user 2 \
  --connections 100 --io-threads 4 \
  --messages-per-conn 100 --interval-ms 10
```

示例：聊天室消息压测

```bash
./build/perf_test/load_tester \
  --mode ws_send \
  --logic-host 127.0.0.1 --logic-port 9101 \
  --comet-host 127.0.0.1 --comet-port 9200 \
  --account user --password 123456 \
  --room-id 1001 \
  --connections 100 --io-threads 4 \
  --messages-per-conn 100 --interval-ms 10
```

#### 3.2 HTTP 历史接口压测（mode=http_history）

用途：压测 logic 的历史消息拉取能力 `/api/session/history`。

额外参数：

- `--account/--password`：登录账号与密码；工具会先登录一次并复用 token。
- `--history-session-id SID`：会话 ID（必填），如 `single:1:2` 或 `room:1001`。
- `--history-anchor N`：`anchor_seq`（默认 0）。
- `--history-limit N`：每次返回条数（默认 20）。

接口有鉴权和会话归属校验：单聊账号必须是会话双方之一，房间账号必须已加入目标房间。登录失败或无权访问时不能把结果当成有效压测数据。

示例：

```bash
./build/perf_test/load_tester \
  --mode http_history \
  --logic-host 127.0.0.1 --logic-port 9101 \
  --account alice --password e10adc3949ba59abbe56e057f20f883e \
  --history-session-id single:1:2 \
  --history-anchor 0 \
  --history-limit 50 \
  --io-threads 4 \
  --messages-per-conn 1000 \
  --interval-ms 5
```

#### 3.3 业务流程压测（mode=biz_flow）

用途：压测完整业务链路（注册 → 登录 → 创建聊天室 → 加入聊天室），主要看 MySQL/Redis/logic 的综合能力。

额外参数：

- `--account <前缀>`：账号前缀，例如 `user_`。
- `--password <密码>`：注册/登录密码。

说明：

- 对第 `i` 个虚拟用户，实际账号为：`<前缀><i>`（例如 `user_0`, `user_1`, ...）。
- 每个虚拟用户每轮脚本包含：
  1. `POST /api/register`（账号已存在会收到 409，视为“注册已完成”）。
  2. `POST /api/login`。
  3. `POST /api/admin/chatroom/create` 创建聊天室（`RequireAdmin`，默认 `admin_user_id=900000000000`）。普通 `user_*` **必 403**。
  4. `POST /api/chatroom/join` 加入刚创建的聊天室。
- 每个步骤成功一次都会被统计为一次 `sent`。要用 admin 登录（`admin` / `admin123`），或改测非 admin 接口。见 [9](../docs/9-单机压测报告.md) T6。

示例：

```bash
./build/perf_test/load_tester \
  --mode biz_flow \
  --logic-host 127.0.0.1 --logic-port 9101 \
  --account user_ --password 123456 \
  --connections 50 \
  --io-threads 4 \
  --messages-per-conn 5 \
  --interval-ms 100
```

### 四、async_ws_bench：完整 ACK 链路压测

`async_ws_bench` 使用非阻塞 socket、epoll 和批量发送产生高并发 WebSocket 流量，适合测量 Comet→Logic（srpc）完整 ACK 链路。默认握手走 HMAC 短票（`?ticket=`），握手 CPU 校验，不在 WS 线程同步打 Logic。与 `load_tester --mode ws_send` 不同，它不会把客户端 `send()` 成功直接当作业务完成，而是等待 Comet 返回携带 `client_msg_id` 的 ACK。

完整测量链路为：

```text
压测客户端 → WebSocket → Comet → srpc → Logic → Redis/Kafka
           ← ACK       ←       ← Logic 响应
```

#### 4.1 当前测试生命周期

1. 逐个注册或复用 `<account-prefix><index>` 账号，并登录获得 token。HTTP 登录按响应 `Content-Length` 读取完整 JSON，不依赖服务端关闭 keep-alive 连接。
2. 启动 worker，建立全部 WebSocket 连接。
3. 等待所有连接收到 `101 Switching Protocols`；建连时间不计入消息吞吐。
4. 同时启用所有 worker 发送业务消息。
5. 所有消息发送完成后保持连接，继续等待 ACK/error 排空。
6. 所有请求完成或超过 `--drain-timeout` 后停止 worker并输出结果。

Comet 的业务 ACK 包含原请求 ID：

```json
{"type":"ack","client_msg_id":"12-9381","msg_id":"single:1:2-12345"}
```

客户端按 JSON `type` 分类：

- `ack`：Logic 成功完成上行处理；
- `error`：业务处理失败；
- 其他文本帧：统计为其他下行帧，不计入 ACK；
- ACK 中的 `client_msg_id` 在当前连接找不到：统计为无法匹配 ACK。

房间模式登录后先 HTTP `POST /api/chatroom/join` 取得订阅，再建连并为每条连接发送一次 `chatroom_join`。该加入帧不计入“业务消息发送”和完成 ACK QPS；其不带 `client_msg_id` 的 ACK 会被忽略。

#### 4.2 参数

```bash
./build/perf_test/async_ws_bench \
  [--logic-host 127.0.0.1] \
  [--logic-port 9101] \
  [--comet-host 127.0.0.1] \
  [--comet-port 9200] \
  [--connections 100] \
  [--workers 4] \
  [--messages 1000] \
  [--connect-timeout 30] \
  [--drain-timeout 30] \
  [--to-user 1 | --room-id ROOM_ID] \
  [--account bench_] \
  [--password bench123]
  [--auth ticket|token]
  [--handshake-only]
  [--join-wait-ms MS]
  [--catchup-timeout SEC]
  [--pipeline 32]
```

- `--connections`：WebSocket 连接数，也是准备的压测账号数。
- `--workers`：epoll worker 线程数。
- `--messages`：每条成功登录并建连的连接发送的业务消息数；预期总数为 `成功取得 token 的连接数 × messages`。
- `--connect-timeout`：等待全部 WebSocket 握手完成的秒数，默认 30。
- `--drain-timeout`：停止发送后等待 ACK/error 排空的秒数，默认 30。
- `--to-user`：单聊目标用户 ID；未指定房间时默认单聊。
- `--room-id`：大于 0 时切换为聊天室模式。
- `--account`：压测账号前缀。连接 `i` 使用 `<前缀><i>`，工具会先尝试注册再登录。
- `--password`：注册和登录密码。
- `--auth`：`ticket`（默认）登录后调 `/api/ws_ticket`；`token` 走旧 query 便于对照握手是否打满 I/O。
- `--handshake-only`：只测握手建连 QPS，不发业务消息。短票路径下握手风暴不应打满 Comet 事件线程。
- `--join-wait-ms`：房间模式在全部 WebSocket 握手完成后、发业务消息前等待的毫秒数（默认 500），给 `chatroom_join` → Redis `GetRoomComets` 留时间。过短会走 `persist_only`，实时扇出为 0。
- `--catchup-timeout`：ACK 排空后仍保持连接、等待房间下行帧的秒数（默认 0）。**单机 1 Comet** 时扇出来自源机本机 `PushToRoom`，不必等 Job，`--catchup-timeout 0` 仍可能收齐。多 Comet 才要等 Job push。工具在每条连接 ACK 完成后**不会立刻断开**，直到主线程 `Stop()`。
- `--pipeline`：每连接未完成 ACK 上限，默认 32，与 Comet `ws_upstream_inflight` 对齐。`0` 不限制（会打出 `too many in-flight messages`，除非也把 Comet 配成 0）。

单聊示例：

```bash
./build/perf_test/async_ws_bench \
  --logic-host 127.0.0.1 --logic-port 9101 \
  --comet-host 127.0.0.1 --comet-port 9200 \
  --connections 100 --workers 4 --messages 10000 \
  --to-user 999999 \
  --account bench_ --password bench123 \
  --connect-timeout 30 --drain-timeout 60
```

聊天室示例（有效规模；100×10000 单机容易打满）：

```bash
./build/perf_test/async_ws_bench \
  --connections 10 --workers 4 --messages 20 \
  --room-id 91001 \
  --account rben_ --password bench123 \
  --join-wait-ms 1000 --catchup-timeout 30 \
  --connect-timeout 30 --drain-timeout 60
```

或一键（含 Kafka lag / MySQL 增量判定）：

```bash
./scripts/perf_bench.sh --room-fanout
```

#### 4.3 输出指标和判读

结果包含：

- `业务消息发送`：已加入发送队列的业务消息数，不包含房间加入帧；
- `ACK`：成功关联到 `client_msg_id` 的业务 ACK；
- `业务错误`：成功关联到请求的 error 响应；
- `未完成`：`发送 - ACK - 业务错误`；
- `其他下行帧`：消息推送等 `type` 不是 `ack/error` 的文本帧；不带 `client_msg_id` 的房间加入 ACK 会被忽略，不进入该计数。房间模式下期望 ≈ **连接数 × 业务发送数**；
- `期望扇出帧` / `扇出阶段`：仅房间模式。ACK 排空后等待 Job 推送到齐的耗时；
- `无法匹配ACK`：ACK/error 带有 ID，但当前连接中没有对应 pending 请求；
- `重复msg_id`：同一 `msg_id`（`session_id-seq`）出现两次，表示序号重复，退出码为 2；
- `发送QPS`：`业务消息发送 / 发送阶段耗时`，主要反映客户端注入速度；
- `完成ACK QPS`：`ACK / 完整链路总耗时`，完整业务链路吞吐；
- `ACK延迟 P50/P95/P99`：从消息加入客户端发送批次到收到对应 ACK 的耗时；
- `排空阶段`：停止发送后处理积压请求所需时间。

有效测试应满足：

```text
业务错误 = 0
未完成 = 0
无法匹配ACK = 0
重复msg_id = 0
业务消息发送 = 成功取得握手凭据的连接数 × messages
```

房间模式额外要求：

```text
其他下行帧 ≈ 连接数 × 业务消息发送
MySQL message 中 session_id='room:<id>' 的增量 ≈ 业务消息发送（不是 N²）
Kafka zvcast_group_push / zvcast_group_persist LAG → 0
```

若下行帧≈0 而 MySQL 仍有增量，说明 Redis 房间路由为空，走了 `persist_only`，没有实时扇出。

工具在全部已发送消息成功 ACK、无业务错误、无重复 `msg_id` 且发送数达到预期时退出码为 0；存在业务错误、未完成请求、序号重复或发送数不足时退出码为 2；建连失败或超时退出码为 1。当前 `无法匹配ACK` 只作为诊断指标，不单独改变退出码，但有效 A/B 测试仍应要求它为 0。不要只比较“发送QPS”，应优先比较完成 ACK QPS、P95/P99、排空时间和 CPU。

#### 4.4 握手风暴与 ticket / token 对照

生产默认握手是本地验 HMAC 短票。对照命令：

```bash
# 短票：升级回调不打 Logic RPC
./build/perf_test/async_ws_bench \
  --connections 1000 --workers 4 --handshake-only --auth ticket \
  --account hs_ --password bench123 --connect-timeout 30

# 旧 token 路径：升级后异步 VerifyToken，仅开发回退
./build/perf_test/async_ws_bench \
  --connections 1000 --workers 4 --handshake-only --auth token \
  --account hs_ --password bench123 --connect-timeout 30
```

有效握手测试：`连接成功 == connections`，ticket 路径下 Comet WS 线程不应出现同步 RPC 等待。序号正确性由业务压测的 `重复msg_id=0` 覆盖。

完整 ACK 压测仍用同一份 Release 二进制，先小规模确认 `未完成=0`、`业务错误=0`、`重复msg_id=0`，再加大 `--messages`。不要用 Debug 构建报 QPS。

```bash
# 预热
./build/perf_test/async_ws_bench \
  --connections 100 --workers 4 --messages 1000 \
  --to-user 999999 --account bench_ --password bench123 \
  --drain-timeout 60

# 正式
./build/perf_test/async_ws_bench \
  --connections 100 --workers 4 --messages 10000 \
  --to-user 999999 --account bench_ --password bench123 \
  --drain-timeout 60
```

当前工具是“固定消息总量 + 尽快发送”模型，延迟包含客户端发送队列等待，适合对照，不能替代独立的服务端处理耗时指标。

### 五、建议的使用顺序

0. 或直接 `./scripts/perf_bench.sh`（Release `build/` + 全链路已启动）。默认到 T3；`--quick` 缩小规模；`--room-fanout` / `--http-only` / `--full` 另加。`--heavy`（100×10000）单机常作废，见 [9](../docs/9-单机压测报告.md)。
1. 使用 `ws_client_cli` 手动验证登录、单聊、聊天室功能是否正常。
2. 用 `load_tester --mode ws_send` 做小规模发送功能验证；其 QPS 是客户端 `send()` 口径，**不报 SLA**。
3. 新账号先 `async_ws_bench --messages 1 --pipeline 1` 预热 seq；再用 `--handshake-only --auth ticket` 确认握手；正式组看完成 ACK QPS、P99、四条件全 0。有效规模以 10×200 / 20×500 为准，不要用 100×10000 报 SLA。
4. 用 `load_tester --mode http_history` 压 `/api/session/history`，观察读路径；**不报 SLA**。
5. `http_bench` / `biz_flow` **不报 SLA**（chunked / admin 鉴权，见上表与报告 T6）。
6. 在压测过程中结合 Logic/Comet/Job 输出、Kafka lag、MySQL 行数、Redis 状态和 CPU 指标一起分析瓶颈。ACK 与 LAG/MySQL 分开报。 


