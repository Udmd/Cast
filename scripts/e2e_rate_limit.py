#!/usr/bin/env python3
"""限流与防刷端到端验证（仅标准库）。

覆盖：
  1. HTTP 中间件按 IP 令牌桶：单 IP 打 /api/login 超出返回 429/1007 + Retry-After；
     其它源 IP 不受影响；未命中 trusted_proxies 时伪造 X-Forwarded-For 无法绕过；
  2. 登录防爆破：同账号连续 5 次错密后锁定，第 6 次正确密码也被拒（429/1007 +
     Retry-After）；同 IP 连续失败也单独锁定；锁定期间压测登录计算线程 CPU ≈ 0；
  3. 发送限速：超速消息返回 WS error code=1007，且被拒消息不占 session seq；
  4. Comet 握手每 IP 新建连接速率限制：超出返回 HTTP 429 + Retry-After。

用法：
  python3 scripts/e2e_rate_limit.py --no-web
"""
from __future__ import annotations

import argparse
import base64
import glob
import json
import os
import random
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from zvclient import (
    Check,
    Http,
    Ws,
    bearer,
    decode_frames,
    MD5_123456,
    redis_cmd,
    single_session_id,
)


def clear_login_guards(args: argparse.Namespace) -> None:
    try:
        keys = redis_cmd(
            args.redis_host, args.redis_port, args.redis_db, "KEYS", "login:*"
        )
    except Exception:
        return
    for key in keys or []:
        try:
            redis_cmd(args.redis_host, args.redis_port, args.redis_db, "DEL", key)
        except Exception:
            pass


def http_post_bound(
    local_ip: str,
    host: str,
    port: int,
    path: str,
    body: dict | None = None,
    extra_headers: dict | None = None,
    timeout: float = 5.0,
):
    """从指定源 IP 发起 POST，返回 (status, headers_lower, body_json)。"""
    data = json.dumps(body).encode() if body is not None else b""
    headers = {
        "Content-Type": "application/json",
        "Content-Length": str(len(data)),
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)
    head = (
        f"POST {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        + "".join(f"{k}: {v}\r\n" for k, v in headers.items())
        + "\r\n"
    ).encode()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.bind((local_ip, 0))
        sock.connect((host, port))
        sock.sendall(head + data)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        header_bytes, _, rest = buf.partition(b"\r\n\r\n")
        lines = header_bytes.decode(errors="replace").split("\r\n")
        status = 0
        if lines and len(lines[0].split()) >= 2:
            try:
                status = int(lines[0].split()[1])
            except ValueError:
                status = 0
        resp_headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()
        clen = resp_headers.get("content-length")
        if clen is not None:
            want = int(clen)
            while len(rest) < want:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                rest += chunk
            rest = rest[:want]
        parsed = None
        if rest:
            try:
                parsed = json.loads(rest.decode(errors="replace"))
            except json.JSONDecodeError:
                parsed = None
        return status, resp_headers, parsed
    finally:
        sock.close()


def read_responses(ws: Ws, total: int, timeout: float = 10.0) -> list[dict]:
    """批量读取 WS 帧，按 ack/error 计数直到收满 total 或超时。"""
    results: list[dict] = []
    deadline = time.time() + timeout
    while len(results) < total and time.time() < deadline:
        frames, ws.buf = decode_frames(ws.buf)
        for op, payload in frames:
            if op != 1:
                continue
            try:
                obj = json.loads(payload.decode())
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and obj.get("type") in ("ack", "error"):
                results.append(obj)
        if len(results) >= total:
            break
        try:
            ws.s.settimeout(max(0.05, min(0.5, deadline - time.time())))
            chunk = ws.s.recv(65536)
            if not chunk:
                break
            ws.buf += chunk
        except socket.timeout:
            continue
    return results


def logic_cpu_seconds() -> float:
    clk = os.sysconf("SC_CLK_TCK")
    try:
        pids = (
            subprocess.check_output(["pgrep", "-x", "logic_server"])
            .decode()
            .split()
        )
    except Exception:
        return 0.0
    total_ticks = 0
    for pid in pids:
        for stat_path in glob.glob(f"/proc/{pid}/task/*/stat"):
            try:
                with open(stat_path, "r", encoding="utf-8") as f:
                    raw = f.read()
                rest = raw.rsplit(")", 1)[1].split()
                utime = int(rest[11])
                stime = int(rest[12])
                total_ticks += utime + stime
            except Exception:
                continue
    return total_ticks / float(clk)


def raw_ws_handshake(host: str, port: int, token: str, timeout: float = 3.0):
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        f"GET /ws?token={token} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    ).encode()
    sock = socket.create_connection((host, port), timeout=timeout)
    try:
        sock.sendall(req)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        lines = buf.split(b"\r\n", 1)[0].decode(errors="replace").split()
        status = int(lines[1]) if len(lines) >= 2 and lines[1].isdigit() else 0
        headers: dict[str, str] = {}
        for line in buf.decode(errors="replace").split("\r\n")[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        return status, headers
    finally:
        sock.close()


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--timeout", type=float, default=8.0)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    clear_login_guards(args)

    # ---- 1. 登录 HTTP 中间件：单 IP 限流、其它 IP 不受影响、伪造 XFF 无法绕过 ----
    # 用空 body 触发 400 而不记录登录失败，避免锁定干扰令牌桶测试。
    def login_probe():
        st, _ = http.post("/api/login", {})
        return st

    with ThreadPoolExecutor(max_workers=20) as pool:
        statuses = list(pool.map(lambda _: login_probe(), range(60)))
    ok_400 = statuses.count(400)
    limited_429 = statuses.count(429)
    check.ok(
        "single IP login burst: excess requests -> 429",
        ok_400 > 0 and limited_429 > 0,
        (ok_400, limited_429),
    )
    # 429 响应头 + 业务码 1007：连续探测直到桶为空拿到 429
    st, hdrs, body = 0, {}, None
    for _ in range(40):
        st, hdrs, body = http_post_bound(
            "127.0.0.1", args.logic_host, args.logic_port, "/api/login", {}
        )
        if st == 429:
            break
    check.ok(
        "rate limited response has 429 + code 1007 + Retry-After",
        st == 429
        and (body or {}).get("code") == 1007
        and "retry-after" in hdrs
        and int(hdrs.get("retry-after", "0")) >= 1,
        (st, hdrs, body),
    )

    # 另一源 IP 不受影响
    st2, hdrs2, body2 = http_post_bound(
        "127.0.0.2", args.logic_host, args.logic_port, "/api/login", {}
    )
    check.ok(
        "other source IP is not affected by first IP limit",
        st2 == 400 and (body2 or {}).get("code") == 400,
        (st2, hdrs2, body2),
    )

    # 伪造 X-Forwarded-For：peer 127.0.0.1 不在 trusted_proxies，XFF 被忽略
    spoof_statuses = []
    for i in range(5):
        sts, _h, _b = http_post_bound(
            "127.0.0.1",
            args.logic_host,
            args.logic_port,
            "/api/login",
            {},
            {"X-Forwarded-For": f"8.8.{i}.1"},
        )
        spoof_statuses.append(sts)
    check.ok(
        "spoofed X-Forwarded-For cannot bypass untrusted peer limit",
        spoof_statuses.count(429) >= 1,
        spoof_statuses,
    )

    # ---- 2. 登录防爆破：5 次错密锁定 + 第 6 次正确密码被拒 + 锁定期间不做哈希 ----
    clear_login_guards(args)
    lock_account = f"rl_lock_{suffix}"
    st, reg = http.post(
        "/api/register",
        {"account": lock_account, "password": MD5_123456, "name": "Lock"},
    )
    check.ok("create lock test account", st == 200 and (reg or {}).get("code") == 0, reg)

    bad_statuses = []
    for _ in range(5):
        st, _h, body = http_post_bound(
            "127.0.0.3",
            args.logic_host,
            args.logic_port,
            "/api/login",
            {"account": lock_account, "password": "0" * 32},
        )
        bad_statuses.append((st, (body or {}).get("code")))
    check.ok(
        "first 5 wrong password attempts -> 401",
        len(bad_statuses) == 5 and all(s == 401 for s, _ in bad_statuses),
        bad_statuses,
    )

    # 同 IP 另行计数：同 IP 尝试另一个正常账号也会被 IP 锁定
    st_ip, _h_ip, body_ip = http_post_bound(
        "127.0.0.3",
        args.logic_host,
        args.logic_port,
        "/api/login",
        {"account": "alice", "password": MD5_123456},
    )
    check.ok(
        "same IP failure counter locks IP separately",
        st_ip == 429 and (body_ip or {}).get("code") == 1007,
        (st_ip, body_ip),
    )

    # 换一个干净源 IP：账号本身仍锁定，第 6 次正确密码被拒
    st6, hdrs6, body6 = http_post_bound(
        "127.0.0.4",
        args.logic_host,
        args.logic_port,
        "/api/login",
        {"account": lock_account, "password": MD5_123456},
    )
    check.ok(
        "6th correct password still rejected while account locked (429/1007/Retry-After)",
        st6 == 429
        and (body6 or {}).get("code") == 1007
        and int(hdrs6.get("retry-after", "0")) >= 1,
        (st6, hdrs6, body6),
    )

    # 锁定期间压测登录：多个源 IP 并发打已锁账号，计算线程 CPU 应接近 0
    cpu_before = logic_cpu_seconds()

    def locked_probe(i: int):
        src = f"127.0.0.{20 + (i % 10)}"
        st, _h, body = http_post_bound(
            src,
            args.logic_host,
            args.logic_port,
            "/api/login",
            {"account": lock_account, "password": MD5_123456},
        )
        return st, (body or {}).get("code")

    start = time.time()
    with ThreadPoolExecutor(max_workers=20) as pool:
        locked_results = list(pool.map(locked_probe, range(100)))
    elapsed = time.time() - start
    cpu_delta = logic_cpu_seconds() - cpu_before
    all_locked = all(st == 429 and code == 1007 for st, code in locked_results)
    print(
        f"LOCKED_LOAD n=100 wall={elapsed:.2f}s logic_cpu_delta={cpu_delta:.3f}s "
        f"all_429_1007={all_locked}"
    )
    check.ok(
        "locked account load returns 429/1007 for all requests",
        all_locked,
        locked_results[:5],
    )
    check.ok(
        "locked login does not run PBKDF2 (compute CPU delta < 1s for 100 reqs)",
        cpu_delta < 1.0,
        f"cpu_delta={cpu_delta:.3f}s wall={elapsed:.2f}s",
    )
    clear_login_guards(args)

    # ---- 3. 发送限流：超速消息不占序号，返回 WS error code=1007 ----
    su = f"rl_s_{suffix}"
    ru = f"rl_r_{suffix}"
    st1, u1 = http.post(
        "/api/register", {"account": su, "password": MD5_123456, "name": "Sender"}
    )
    st2, u2 = http.post(
        "/api/register", {"account": ru, "password": MD5_123456, "name": "Recv"}
    )
    ok_users = (
        st1 == 200
        and st2 == 200
        and (u1 or {}).get("code") == 0
        and (u2 or {}).get("code") == 0
    )
    check.ok("create sender/receiver accounts", ok_users, (u1, u2))
    if ok_users:
        d1 = u1["data"]
        d2 = u2["data"]
        sid = single_session_id(d1["user_id"], d2["user_id"])
        seq_key = f"session:{{{sid}}}:seq"
        before = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
        before_seq = int(before) if before not in (None, "") else 0

        ws = Ws(args.comet_host, args.comet_port, d1["token"])
        time.sleep(0.4)
        total = 120
        for i in range(total):
            ws.send_text(
                {
                    "type": "single_chat",
                    "to_user_id": int(d2["user_id"]),
                    "client_msg_id": f"rl-{suffix}-{i}",
                    "content": {"text": f"burst-{i}"},
                }
            )
        responses = read_responses(ws, total, timeout=12.0)
        acks = [r for r in responses if r.get("type") == "ack"]
        errors = [r for r in responses if r.get("type") == "error"]
        rejected = [r for r in errors if int(r.get("code", 0)) == 1007]
        other_errors = [r for r in errors if int(r.get("code", 0)) != 1007]
        check.ok(
            "burst send gets some ACKs and some 1007 errors",
            len(acks) > 0 and len(rejected) > 0,
            (len(acks), len(rejected), len(other_errors)),
        )
        check.ok(
            "all rejected sends use error code 1007",
            len(rejected) == len(errors),
            other_errors[:3],
        )
        time.sleep(0.3)
        after = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
        after_seq = int(after) if after not in (None, "") else 0
        check.ok(
            "rejected messages do not consume session seq",
            after_seq - before_seq == len(acks),
            (before_seq, after_seq, len(acks), len(rejected)),
        )
        ws.close()

    # ---- 4. 握手限速：同 IP 快速新建大量 WS 连接，部分返回 429 + Retry-After ----
    hs_429 = 0
    hs_101 = 0
    hs_429_headers_ok = True
    for i in range(40):
        st_h, hdrs_h = raw_ws_handshake(
            args.comet_host, args.comet_port, f"bad-token-{suffix}-{i}"
        )
        if st_h == 429:
            hs_429 += 1
            if "retry-after" not in hdrs_h:
                hs_429_headers_ok = False
        elif st_h == 101:
            hs_101 += 1
    check.ok(
        "WS handshake per-IP limit rejects burst with 429 + Retry-After",
        hs_429 > 0 and hs_101 > 0 and hs_429_headers_ok,
        (hs_101, hs_429, hs_429_headers_ok),
    )

    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
