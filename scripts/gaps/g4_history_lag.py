#!/usr/bin/env python3
"""G4：ACK 后立刻刷新，历史里找不到刚发的消息。→ v0.3 热窗口

复现：停 Job（这里用 SIGSTOP 冻住 job_server，结束时 SIGCONT 恢复），发消息，拉历史。
正确行为：拿到 ACK 的消息立刻能在历史里读到，不依赖 Persist 是否跟上。
"""
import json
import time

import gaplib
from zvclient import Ws, history, register_or_login, send_text_msg, single_session_id

args = gaplib.parser(__doc__).parse_args()
http = gaplib.http_of(args)
a = register_or_login(http, "gap_g4_a")
b = register_or_login(http, "gap_g4_b")
if not (a and b):
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")

wa = Ws(args.comet_host, args.comet_port, a["token"])
time.sleep(0.5)
if not gaplib.signal_proc("job_server", "STOP"):
    gaplib.env_fail("找不到 job_server 进程")
try:
    text = f"g4-{int(time.time() * 1000)}"
    send_text_msg(wa, b["user_id"], text, f"g4-{time.time()}")
    msgs, _ = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    if not any(isinstance(o, dict) and o.get("type") == "ack" for o in msgs):
        gaplib.env_fail(f"没拿到 ACK：{msgs}")
    sid = single_session_id(a["user_id"], b["user_id"])
    visible = any(text in json.dumps(m, ensure_ascii=False) for m in history(http, b["token"], sid))
finally:
    gaplib.signal_proc("job_server", "CONT")
gaplib.verdict("G4", visible, f"Job 暂停时 ACK 过的消息在历史里{'可见' if visible else '不可见'}")
