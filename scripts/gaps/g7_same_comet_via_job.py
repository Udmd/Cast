#!/usr/bin/env python3
"""G7：同机对端也要绕 Kafka 和 Job 一圈。→ v0.9 源 Comet 本机扇出

复现：alice、bob 连同一台 Comet，冻住 job_server（SIGSTOP，结束时恢复），alice 发消息。
正确行为：同机对端不经过 Job，Job 停了 bob 照样实时收到。
另外打印 Job 正常时「ACK → 对端收到」的延迟，供 v0.9 前后对比。
"""
import json
import statistics
import time

import gaplib
from zvclient import Ws, register_or_login, send_text_msg

args = gaplib.parser(__doc__).parse_args()
http = gaplib.http_of(args)
a = register_or_login(http, "gap_g7_a")
b = register_or_login(http, "gap_g7_b")
if not (a and b):
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")
wa = Ws(args.comet_host, args.comet_port, a["token"])
wb = Ws(args.comet_host, args.comet_port, b["token"])
time.sleep(0.5)


def has(text):
    return lambda o: isinstance(o, dict) and text in json.dumps(o, ensure_ascii=False)


lat_ms = []
for i in range(10):
    text = f"g7-lat-{i}-{time.time()}"
    send_text_msg(wa, b["user_id"], text, text)
    wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") == "ack")
    t_ack = time.time()
    _, err = wb.recv_until(has(text))
    if err is None:
        lat_ms.append((time.time() - t_ack) * 1000)
if lat_ms:
    print(f"info: ACK→对端收到 中位数 {statistics.median(lat_ms):.2f} ms（{len(lat_ms)} 次）")

if not gaplib.signal_proc("job_server", "STOP"):
    gaplib.env_fail("找不到 job_server 进程")
try:
    text = f"g7-nojob-{int(time.time() * 1000)}"
    send_text_msg(wa, b["user_id"], text, text)
    wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") == "ack")
    _, err = wb.recv_until(has(text), timeout=3)
    got = err is None
finally:
    gaplib.signal_proc("job_server", "CONT")
wb.recv_until(lambda o: False, timeout=1)  # Job 恢复后补推的那条吃掉
gaplib.verdict("G7", got, f"Job 暂停时同机对端{'仍然' if got else '没有'}收到推送")
