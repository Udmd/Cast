#!/usr/bin/env python3
"""G8：会话列表按会话逐个请求未读（N+1）。→ v0.9 批量未读

复现：一个账号造 N 个单聊会话（默认 200；对端 uid 不必真实存在），
像客户端一样「拉列表 + 拿到每个会话的未读」，数请求次数。
正确行为：会话列表直接带 unread，或者有批量接口（POST /api/session/unread
传 session_ids，返回 {"unreads": {sid: n}}）；总请求数与 N 无关。
"""
import time

import gaplib
from zvclient import Ws, bearer, register_or_login, send_text_msg

p = gaplib.parser(__doc__)
p.add_argument("--sessions", type=int, default=200)
args = p.parse_args()
http = gaplib.http_of(args)
u = register_or_login(http, "gap_g8_u")
if not u:
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")
H = bearer(u["token"])


def list_sessions():
    _, body = http.post("/api/session/list_single", {}, headers=H)
    return ((body or {}).get("data") or {}).get("sessions") or []


if len(list_sessions()) < args.sessions:
    ws = Ws(args.comet_host, args.comet_port, u["token"])
    time.sleep(0.5)
    for i in range(args.sessions):
        send_text_msg(ws, 90_000_000 + i, "g8", f"g8-{i}-{time.time()}")
        ws.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ws.close()
    if not gaplib.wait_until(lambda: len(list_sessions()) >= args.sessions, 30, step=1.0):
        gaplib.env_fail("会话没有全部落盘")

t0 = time.time()
requests = 1
sessions = list_sessions()
if not (sessions and all("unread" in s for s in sessions)):
    _, body = http.post("/api/session/unread",
                        {"session_ids": [s["session_id"] for s in sessions]}, headers=H)
    requests += 1
    if not isinstance(((body or {}).get("data") or {}).get("unreads"), dict):
        requests -= 1  # 批量接口不存在，这次不算
        for s in sessions:  # 只能逐个问
            http.post("/api/session/unread", {"session_id": s["session_id"]}, headers=H)
            requests += 1
elapsed = (time.time() - t0) * 1000
gaplib.verdict("G8", requests <= 2,
               f"{len(sessions)} 个会话拿全未读用了 {requests} 次请求，{elapsed:.0f} ms")
