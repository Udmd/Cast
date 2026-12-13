#!/usr/bin/env python3
"""G2：断线期间收到的消息丢失，重连后不出现。→ v0.2 补拉

复现：断开 bob，alice 发消息，bob 重连。
正确行为：bob 重连后能拿回断线期间的消息——要么服务端重连后推给他，
要么客户端按已收到的最大 msg_seq 补拉：history 支持 after_seq，只返回
msg_seq > after_seq 的消息（v0.2 可以换成自己设计的接口，同时改这个脚本）。
"""
import json
import time

import gaplib
from zvclient import Ws, bearer, register_or_login, send_text_msg, single_session_id

args = gaplib.parser(__doc__).parse_args()
http = gaplib.http_of(args)
a = register_or_login(http, "gap_g2_a")
b = register_or_login(http, "gap_g2_b")
if not (a and b):
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")

wa = Ws(args.comet_host, args.comet_port, a["token"])
wb = Ws(args.comet_host, args.comet_port, b["token"])
time.sleep(0.5)
send_text_msg(wa, b["user_id"], "g2-online", f"g2-on-{time.time()}")
msgs, _ = wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_seq"))
seen = max([o.get("msg_seq", 0) for o in msgs if isinstance(o, dict)] or [0])
if seen <= 0:
    gaplib.env_fail("在线消息都没收到")
wb.close()
time.sleep(0.5)

text = f"g2-offline-{int(time.time() * 1000)}"
send_text_msg(wa, b["user_id"], text, f"g2-off-{time.time()}")
wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") == "ack")
time.sleep(1.0)

wb = Ws(args.comet_host, args.comet_port, b["token"])
msgs, _ = wb.recv_until(lambda o: isinstance(o, dict) and text in json.dumps(o), timeout=3)
pushed = any(text in json.dumps(o) for o in msgs)

sid = single_session_id(a["user_id"], b["user_id"])
pulled = False
def try_pull() -> bool:
    _, body = http.post("/api/session/history",
                        {"session_id": sid, "after_seq": seen, "limit": 50},
                        headers=bearer(b["token"]))
    ms = ((body or {}).get("data") or {}).get("messages") or []
    return bool(ms) and all(m.get("msg_seq", 0) > seen for m in ms) and \
        any(text in json.dumps(m) for m in ms)
pulled = gaplib.wait_until(try_pull, args.persist_wait)
gaplib.verdict("G2", pushed or pulled,
               f"重连后推送={'有' if pushed else '无'}，按 after_seq={seen} 补拉={'可用' if pulled else '不可用'}")
