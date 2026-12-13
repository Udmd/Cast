#!/usr/bin/env python3
"""G6：密码用 MD5 传输，token 直接放在 WS URL 里。→ v0.6 安全

复现（不用抓包）：
  1. 拿登录 token 直接拼进 WS URL 握手，能连上——长期 token 会进日志 / 代理记录；
  2. 库里存的 password_hash 就是前端发来的 MD5——拿到库就能直接登录。
正确行为：WS 只认短票（长期 token 握手被拒），库里存的是加盐慢哈希。
第 2 项要读 MySQL：用 --mysql 指定命令行（默认 mysql -uroot -p123456 zvcast）。
"""
import shlex
import subprocess

import gaplib
from zvclient import MD5_123456, Ws, register_or_login

p = gaplib.parser(__doc__)
p.add_argument("--mysql", default="mysql -uroot -p123456 zvcast")
args = p.parse_args()
http = gaplib.http_of(args)
u = register_or_login(http, "gap_g6_u")
if not u:
    gaplib.env_fail("注册 / 登录测试账号失败，服务起了吗？")

ws = Ws(args.comet_host, args.comet_port, u["token"])
_, err = ws.recv_until(lambda o: False, timeout=1.5)
token_in_url_ok = "101" in ws.status and not (err or "").startswith("close")
ws.close()

sql = "SELECT password_hash FROM user WHERE account='gap_g6_u'"
out = subprocess.run(shlex.split(args.mysql) + ["-N", "-e", sql],
                     capture_output=True, text=True)
if out.returncode != 0:
    gaplib.env_fail(f"读 MySQL 失败：{out.stderr.strip()}")
pass_the_hash = out.stdout.strip() == MD5_123456

problems = []
if token_in_url_ok:
    problems.append("长期 token 放在 ?token= 里能完成 WS 握手")
if pass_the_hash:
    problems.append("库里 password_hash 等于前端发来的 MD5")
gaplib.verdict("G6", not problems, "；".join(problems) or "ok")
