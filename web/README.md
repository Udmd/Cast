# 零声消息 Web 客户端

ZVCast 的浏览器客户端。当前是**基础版（v0.1）**：只做单聊——注册 / 登录、单聊会话列表与未读数、
实时收发（ACK 确认、失败重试）、历史消息向上翻页。聊天室、广播、管理后台、调试台、断线补拉均不在基础版范围内。
工程结构与同 workspace 下的 zvtc/web 一致，视觉风格参考零声会议（meet.0voice.com）：浅灰画布、白色卡片、`#0A64E8` 主色、毛玻璃顶栏。

## 技术栈

| 层         | 选型                                                           |
| ---------- | -------------------------------------------------------------- |
| 构建       | Vite 7 + TypeScript 5（strict）                                |
| UI         | React 19 + antd 5 + lucide-react 图标                          |
| 服务端状态 | @tanstack/react-query（历史消息向上翻页用 `useInfiniteQuery`） |
| 客户端状态 | zustand（会话、实时消息、连接状态）                            |
| HTTP       | axios（统一信封解包、错误映射与中文化、Bearer 鉴权）           |
| 实时       | 原生 WebSocket，封装为与 UI 无关的 `CometSocket`               |
| 测试       | vitest + jsdom（单元），Playwright（对接真实后端的端到端）     |
| 规范       | ESLint 9（typescript-eslint + react-hooks）+ Prettier 3        |

## 常用脚本

```bash
pnpm install          # Node 22，见 .nvmrc
pnpm dev              # http://127.0.0.1:5173，/api /health /ws 代理到本机 Logic 9101 / Comet 9200
pnpm lint             # ESLint，零警告
pnpm format           # Prettier（format:check 仅检查）
pnpm typecheck        # tsc -b
pnpm test             # vitest 单元测试
pnpm build            # 类型检查 + 生产构建，输出 dist/
pnpm test:e2e         # Playwright 端到端（需先 ./scripts/start_all.sh）
```

代理目标可用 `ZVCAST_LOGIC`、`ZVCAST_COMET` 环境变量覆盖（如前端在本机、后端在虚拟机）。

端到端用例 `tests/e2e/im.spec.ts` 不 mock 任何接口：注册两个随机新用户 → A 发起私聊并发送（ACK 后显示序号）
→ B 实时收到提醒、列表未读数为 1 → B 打开会话（未读清零）并回复，A 实时收到 → 刷新后从历史恢复
→ 退出登录 → token 失效跳登录页。默认经 5173 开发服务器（已在运行则复用），
`E2E_BASE_URL=http://127.0.0.1:9001 pnpm test:e2e` 可直接验证 `web_demo_server` 上的生产构建。

无 root 的 Linux 上可把 Chromium 与依赖库解压到用户目录，再指定：

```bash
PLAYWRIGHT_BROWSERS_PATH=~/tcres/pw-browsers \
LD_LIBRARY_PATH=~/tcres/pwlibs/root/usr/lib/x86_64-linux-gnu pnpm test:e2e
```

## 后端地址

| 变量                  | 未设置（生产默认）         | 空串（开发默认）          | 其他                        |
| --------------------- | -------------------------- | ------------------------- | --------------------------- |
| `VITE_LOGIC_BASE_URL` | `当前主机:9101`            | 同源（Vite / nginx 代理） | 完整地址，如 `https://api…` |
| `VITE_COMET_WS_URL`   | `ws(s)://当前主机:9200/ws` | 同源 `/ws`                | `/path` 或完整 `ws(s)://…`  |
| `VITE_APP_NAME`       | `零声消息`                 |                           | 顶栏、登录页与 `<title>`    |

生产默认与旧版演示页一致，因此 `./scripts/start_all.sh` 启动的 `web_demo_server`（9001，托管 `dist/`，带 SPA 回退）
无需任何配置即可直连 Logic 与 Comet（Logic 已开 CORS）。同源反代见 [`nginx.conf.example`](./nginx.conf.example)。

## 路由

| 路径                  | 页面        | 说明                                                                                    |
| --------------------- | ----------- | --------------------------------------------------------------------------------------- |
| `/login`、`/register` | 登录 / 注册 | 演示账号一键填入；支持 `?redirect=`（仅站内路径）；注册即登录                           |
| `/chat`               | 消息        | 左侧单聊会话列表（有新消息的置顶、未读数），右侧显示选中会话；右上角按对方 UID 发起私聊 |
| `/chat/user/:uid`     | 消息        | 选中某个会话后的地址：刷新保持、通知跳转使用，无需手动输入                              |

## 后端契约（基础版）

| 通道 | 接口                                                                                                                    |
| ---- | ----------------------------------------------------------------------------------------------------------------------- |
| HTTP | `POST /api/register`、`/api/login`（`{account, password}`，password 为明文 MD5）→ `{user_id, token, name}`              |
| HTTP | `POST /api/session/list_single`、`/api/session/history`、`/api/session/mark_read`、`/api/session/unread`；`GET /health` |
| WS   | `/ws?token=<登录 token>`；上行只有 `{"type":"single_chat","to_user_id":N,"content":"…","client_msg_id":"…"}`            |
| WS   | 下行 `ack`（`client_msg_id`、`msg_id`）、`error`、单聊推送（`msg_id`、`msg_seq`、`create_time`、`from_user_id`）        |

除登录 / 注册外的 HTTP 请求带 `Authorization: Bearer <token>`。

## 目录结构

```
src/
  api/          # client（axios + 信封解包 + 401 处理）、errors（错误码、服务端提示中文化）、
                # types、auth（MD5 密码、登录 / 注册）、sessions（会话列表、历史、已读、未读）
  app/          # providers、router、query-client（含 queryKeys）、session（401 跳转）、sign-out
  realtime/     # socket（CometSocket）、frames（上下行帧类型与解析）、messages（会话 ID、正文提取、时间线合并）、
                # RealtimeProvider（唯一连接 + 下行分发 + 提醒）、hooks（会话时间线、已读、发送）
  features/chat # SingleConversation、StartChatDialog、conversations（列表排序）、
                # MessageList、Composer、ChatHeader、ConnectionBadge、paths、chat.css
  components/   # Logo、Avatar、LoadState
  layouts/      # AppLayout：顶栏（连接状态）+ 侧栏 + 移动端抽屉
  pages/        # Auth / Messages / NotFound
  stores/       # auth-store（localStorage 持久化）、chat-store（实时消息、连接状态、当前会话）
  styles/       # theme.ts（设计令牌唯一来源）、tokens.css、global.css
tests/e2e/      # Playwright 真实后端用例
```

## 关键实现

- **鉴权**：`POST /api/login` / `register` 的 `password` 字段为明文 MD5（与旧版一致）。token 存 localStorage（`zvcast-session`）。
  带当前会话 token 的请求返回 401 时清空会话与缓存并跳转 `/login?redirect=<当前地址>`；登录接口的 401（密码错误）不会触发跳转。
- **连接**（`realtime/socket.ts`）：直接用登录 token 握手（`/ws?token=`，没有换票步骤）；
  掉线后 1s、2s、4s… 最长 16s 指数退避重连，顶栏显示倒计时，点击可立即重连，浏览器恢复联网时也会立即重连；
  从未建连成功或收到 4001 时先用 HTTP 复核 token，失效则停止重连并跳转登录。
- **重连不补拉（基础版的已知缺口）**：重连成功后不拉取断线期间的消息，也不跟踪最大 `msg_seq` 做追赶；
  断线期间的消息要重新打开会话或刷新页面，才能从历史接口看到。v0.2 补上。
- **发送**：本端先插入"发送中"条目（`client_msg_id` 随机生成），按 `client_msg_id` 关联 ACK / error，10s 超时；
  失败条目可重试，重试复用同一 `client_msg_id`，服务端幂等返回原序号，不会重复入库。
- **时间线**：打开会话时取最新一页历史（`/api/session/history`，按 `anchor_seq` 向上翻页，滚动到顶部自动加载并保持视口），
  与实时条目合并：历史按 `msg_seq` 升序，实时条目保持到达顺序，已出现在历史中的去重。停在底部时自动跟随新消息，否则提示"n 条新消息"。
- **已读 / 未读**：查看会话且页面可见时，把 `mark_read` 推进到时间线最大序号；其他会话的未读数来自 `/api/session/unread`，
  收到该会话的新消息时刷新，并在右上角弹出提醒（点击进入会话）。

## 设计令牌

与 zvtc 共用同一套令牌：`src/styles/theme.ts` 是唯一来源，同时导出 antd 主题；`tokens.css` 中的 CSS 变量与之一一对应，由
`theme.test.ts` 校验。`.immersive` 深色变量与 zvtc 保持一致，基础版页面暂未使用。
