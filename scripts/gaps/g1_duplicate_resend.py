#!/usr/bin/env python3
"""G1：网络抖动重发后，对端看到两条相同消息。→ v0.2 幂等

复现：同一个 client_msg_id 连发两次。
正确行为：两次 ACK 的 msg_id 相同，对端只收到一条推送，库里只有一行。
"""
import json
import time

import gaplib
from zvclient import Ws, history, register_or_login, send_text_msg, single_session_id

args = gaplib.parser(__doc__).parse_args()
http = gaplib.http_of(args)
a = register_or_login(http, "gap_g1_a")
b = register_or_login(http, "gap_g1_b")
if not (a and b):
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")

wa = Ws(args.comet_host, args.comet_port, a["token"])
wb = Ws(args.comet_host, args.comet_port, b["token"])
time.sleep(0.5)
cid = f"g1-{int(time.time() * 1000)}"
acks = []
for _ in range(2):
    send_text_msg(wa, b["user_id"], "g1-resend", cid)
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    acks += [o.get("msg_id") for o in msgs if isinstance(o, dict) and o.get("type") == "ack"]
if len(acks) != 2:
    gaplib.env_fail(f"没拿到两个 ACK：{acks}")

msgs, _ = wb.recv_until(lambda o: False, timeout=3)
pushes = [o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid]
sid = single_session_id(a["user_id"], b["user_id"])
gaplib.wait_until(lambda: len([m for m in history(http, b["token"], sid)
                               if m.get("client_msg_id") == cid]) >= len(set(acks)),
                  args.persist_wait)
rows = [m for m in history(http, b["token"], sid) if m.get("client_msg_id") == cid]
gaplib.verdict("G1", acks[0] == acks[1] and len(pushes) == 1 and len(rows) == 1,
               f"ack msg_id={acks} 对端收到 {len(pushes)} 条，库里 {len(rows)} 行")
