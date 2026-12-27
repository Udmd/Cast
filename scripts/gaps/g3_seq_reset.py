#!/usr/bin/env python3
"""G3：Redis 重启后，序号从 1 重发，与库内主键冲突。→ v0.2 冷启动门禁

复现：清空 session:{<sid>}:seq（模拟 Redis 丢数据）后继续发。
正确行为：要么拒绝发号（转运维恢复），要么新号严格大于库里已有的号；
绝不能复用已落盘的号——那会让新消息在落盘时被主键冲突吞掉。
只删本脚本自己测试会话的 key。
"""
import json
import time

import gaplib
from zvclient import Ws, history, redis_cmd, register_or_login, send_text_msg, single_session_id

args = gaplib.parser(__doc__).parse_args()
http = gaplib.http_of(args)
a = register_or_login(http, "gap_g3_a")
b = register_or_login(http, "gap_g3_b")
if not (a and b):
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")
sid = single_session_id(a["user_id"], b["user_id"])

wa = Ws(args.comet_host, args.comet_port, a["token"])
time.sleep(0.5)
def send(text: str) -> dict:
    send_text_msg(wa, b["user_id"], text, f"{text}-{time.time()}")
    msgs, _ = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    return next((o for o in msgs if isinstance(o, dict) and o.get("type") in ("ack", "error")), {})

first = send("g3-before")
if first.get("type") != "ack":
    gaplib.env_fail(f"第一条就没 ACK：{first}")
before_seq = int(first["msg_id"].rsplit("-", 1)[-1])
if not gaplib.wait_until(lambda: any(m.get("msg_seq") == before_seq for m in history(http, a["token"], sid)),
                         args.persist_wait):
    gaplib.env_fail("第一条没落盘，Job 在跑吗？")

redis_cmd(args.redis_host, args.redis_port, args.redis_db, "DEL", f"session:{{{sid}}}:seq")
text = f"g3-after-{int(time.time() * 1000)}"
second = send(text)
if second.get("type") == "error":
    gaplib.verdict("G3", True, f"序号缺失时拒绝发号：{second.get('message')}")
after_seq = int(second["msg_id"].rsplit("-", 1)[-1])
time.sleep(min(args.persist_wait, 3))
stored = any(text in json.dumps(m) for m in history(http, a["token"], sid))
gaplib.verdict("G3", after_seq > before_seq and stored,
               f"清 key 前 seq={before_seq}，之后发出 seq={after_seq}，新消息{'已' if stored else '没有'}落盘")
