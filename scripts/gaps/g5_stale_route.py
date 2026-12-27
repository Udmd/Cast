#!/usr/bin/env python3
"""G5：Comet 被 kill -9 后路由残留，推送打向已死节点。→ v0.7 presence 租约

复现：bob 连上 Comet，kill -9 comet_server，看 route:<bob> 会不会自己消失。
正确行为：租约窗口内路由自愈（默认等 35 秒，对应 v0.7 的 30 秒租约）。
结束时按 $BUILD_DIR/comet/comet_server + conf/comet.conf 重新拉起 Comet。
注意：会断开这台 Comet 上的所有连接。
"""
import os
import subprocess
import time

import gaplib
from zvclient import Ws, redis_cmd, register_or_login

p = gaplib.parser(__doc__)
p.add_argument("--wait", type=float, default=35.0, help="等路由自愈的秒数")
args = p.parse_args()
http = gaplib.http_of(args)
b = register_or_login(http, "gap_g5_b")
if not b:
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")
key = f"route:{{{b['user_id']}}}:conns"


def redis(*cmd):
    return redis_cmd(args.redis_host, args.redis_port, args.redis_db, *cmd)


redis("DEL", key)
wb = Ws(args.comet_host, args.comet_port, b["token"])
if not gaplib.wait_until(lambda: redis("HLEN", key) > 0, 3):
    gaplib.env_fail("连上之后没写路由")
if not gaplib.signal_proc("comet_server", "9"):
    gaplib.env_fail("找不到 comet_server 进程")
wb.close()
healed = gaplib.wait_until(lambda: redis("HLEN", key) == 0, args.wait, step=1.0)
left = redis("HGETALL", key)

binary = os.path.join(gaplib.BUILD_DIR, "comet", "comet_server")
conf = os.path.join(gaplib.PROJECT_ROOT, "conf", "comet.conf")
log = open(os.path.join(gaplib.PROJECT_ROOT, "logs", "comet_server.out"), "ab")
subprocess.Popen([binary, "--config", conf], cwd=gaplib.PROJECT_ROOT, stdout=log,
                 stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
time.sleep(1.5)
redis("DEL", key)  # 别把脏路由留给下一个脚本
gaplib.verdict("G5", healed,
               "路由已自愈" if healed else f"kill -9 之后 {args.wait:.0f}s，route 仍是 {left}")
