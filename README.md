# ZVCast 基础版 v0.1

C++20 实时消息推送系统的**最小基础版**：只有单聊，但保留了完整的三层骨架（Comet / Logic / Kafka / Job）和 Redis 会话发号。学员从这里 fork，按版本路线一件件把能力加回来。

```
浏览器 ──WS ?token=──► Comet（多 uWS loop）──srpc 一元──► Logic ──► Kafka push_to_comet（key=session_id）
   ▲                                                                 │
   │                                                                 ├─ zvcast_group_push ──srpc PushToComet──► 对端所在 Comet
   └─────────────────────────────────────────────────────────────────┴─ zvcast_group_persist ──► MySQL
浏览器 ──HTTP──► Logic :9101（注册 / 登录 / 会话 / 历史 / 已读）
```

一条单聊：浏览器 WS 上行 → Comet 转 `SendUpstreamMessage` → Logic `INCR session:<sid>:seq` 发号 → produce 一条 Kafka 记录（`acks=all`）→ 回 ACK。Job 两个消费组读同一条记录：Push 组查 `route:<uid>` 找对端所在 Comet 推下去，Persist 组事务写 MySQL。

## 进程

| 进程 | 职责 | 端口 |
|------|------|------|
| `logic_server` | 鉴权、发号、Kafka 生产、HTTP API | RPC `9100` / HTTP `9101` |
| `comet_server` | WebSocket 接入、本机连接索引、下行推送 | WS `9200` / Push RPC `9205` |
| `job_server` | `push_to_comet` 上的 Push / Persist 两个消费组 | 无 |
| `web_demo_server` | 托管 Web 客户端 `web/dist` | `9001` |

每种进程一个实例，地址全写在 `conf/` 里，没有 etcd。Redis 单机，Kafka 只有一个 topic。

## 文档

| 文档 | 内容 |
|------|------|
| [docs/0-项目整体约束.md](docs/0-项目整体约束.md) | 章程：问题、ACK 口径、四把尺子 |
| [docs/1.0-环境安装.md](docs/1.0-环境安装.md) | 依赖安装、库表初始化、脚本启停 |
| [docs/1.1-基础版架构与部署.md](docs/1.1-基础版架构与部署.md) | 三层架构、线程模型与不变量、一条消息的旅程、故意留下的缺口 |
| [docs/基础版协议.md](docs/基础版协议.md) | **唯一契约参考**：HTTP、WS 帧、RPC、Kafka、Redis key、表结构 |
| [web/README.md](web/README.md) | Web 客户端 |

完整参考实现（幂等、热窗口、聊天室、广播、etcd、fencing、DLQ、Redis Cluster、Kafka 合批、分段指标……）和它的全部设计文档在 `cpp20-coroutine` 分支上。卡住时去那里读参考答案。

## 仓库结构

```
comet/          WebSocket 接入与下行推送
logic/          鉴权、发号、HTTP、Kafka 生产
job/            推送消费与 MySQL 落盘
common/         配置、日志、Kafka、MySQL、协程（co_task.h）等公共库
proto/          Protobuf 契约（LogicService / CometService）
conf/           logic.conf / comet.conf / job.conf
sql/schema.sql  4 张表与演示账号
web/            Web 客户端（Vite + React + antd）
web_demo/       托管 web/dist 的静态文件服务器
perf_test/      async_ws_bench（性能线主口径：完成 ACK QPS）
tests/          单元测试
scripts/        启停、e2e_smoke.py、gaps/（缺口复现脚本）
docs/           见上表
```

## 编译与运行

依赖与安装见 [docs/1.0-环境安装.md](docs/1.0-环境安装.md)（基础版不需要 etcd）。

```bash
mysql -uroot -p123456 < sql/schema.sql        # 会先 DROP DATABASE zvcast
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
(cd web && pnpm install && pnpm build)        # 可选：Web 客户端

./scripts/start_all.sh     # MySQL 检查 → Redis → Kafka（建 topic）→ Logic → Comet → Job → Web
./scripts/status.sh
./scripts/stop_all.sh [--all|--clean]
```

浏览器打开 `http://<host>:9001/`，两个窗口分别登录 `alice` / `bob`（密码 `123456`）互发消息。

## 测试

```bash
./build/tests/unit_tests                   # 单元测试
python3 scripts/e2e_smoke.py               # 全链路：注册登录、WS 单聊 ACK 与推送、历史、未读
(cd web && pnpm test && pnpm test:e2e)     # Web 单元测试 / Playwright 单聊用例
./scripts/gaps/run_all.sh                  # G1–G8 缺口复现，基础版应全部为 GAP
```

## 故意留下的缺口

基础版**故意**不做下面这些。每一项在 `scripts/gaps/` 都有一个复现脚本：它断言「修好之后应有的行为」，在基础版上失败（exit 1），做完对应版本后应该通过（exit 0）。它就是那个版本的第一个失败用例。

| # | 缺口 | 脚本 | 由哪个版本解决 |
|---|------|------|----------------|
| G1 | 网络抖动重发后，对端看到两条相同消息 | `g1_duplicate_resend.py` | v0.2 |
| G2 | 断线期间收到的消息丢失，重连后不出现 | `g2_reconnect_no_catchup.py` | v0.2 |
| G3 | Redis 丢了序号后从 1 重发，与库内主键冲突 | `g3_seq_reset.py` | v0.2 |
| G4 | ACK 后立刻刷新，历史里找不到刚发的消息 | `g4_history_lag.py` | v0.3 |
| G5 | Comet 被 `kill -9` 后路由残留 | `g5_stale_route.py` | v0.7 |
| G6 | 密码用 MD5 传输，token 直接放在 WS URL 里 | `g6_credentials.py` | v0.6 |
| G7 | 同机对端也要绕 Kafka 和 Job 一圈 | `g7_same_comet_via_job.py` | v0.9 |
| G8 | 会话列表按会话逐个请求未读（N+1） | `g8_unread_n_plus_1.py` | v0.9 |

G4 / G7 会用 `SIGSTOP` 暂时冻住 `job_server`，G5 会 `kill -9` Comet 再按 `$BUILD_DIR` 拉起，请只在开发环境跑。

## 演进规则

- 协议字段只增不改；删掉的 proto 字段编号用 `reserved` 占住。
- 下行帧新增 `type` 时，旧客户端必须能忽略。
- 改 Redis key 格式必须停服并清空 Redis，不允许新旧 key 双写。
- 不能为了吞吐破坏 Comet 的四条不变量（见 [1.1](docs/1.1-基础版架构与部署.md) §3）。
