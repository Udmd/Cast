#!/usr/bin/env python3
"""Lua 脚本 SHA 快照与 NOSCRIPT 自动重载端到端压测（仅标准库）。

用法：
  python3 scripts/e2e_script_flush.py --no-web

行为：
  1. 多连接并发发送单聊消息（每连接等待 ACK）；
  2. 后台线程循环执行 Redis `SCRIPT FLUSH` 清空脚本缓存；
  3. 发送完成后停止 flush，再发一条消息确认脚本已自动重载恢复；
  4. 断言零业务错误（无 error 帧/超时）、ACK 数等于发送数。
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from typing import Any

from zvclient import (
    Check,
    Http,
    Ws,
    is_type,
    login,
    redis_cmd,
    send_text_msg,
)


def sender_worker(
    args: argparse.Namespace,
    http: Http,
    sender: dict,
    receiver_id: int,
    count: int,
    results: list[dict],
    lock: threading.Lock,
) -> None:
    ws = Ws(args.comet_host, args.comet_port, sender["token"])
    time.sleep(0.3)
    suffix = f"{sender['user_id']}-{int(time.time() * 1000)}"
    ok = 0
    errors: list[Any] = []
    for i in range(count):
        cid = f"flush-{suffix}-{i}"
        try:
            send_text_msg(ws, receiver_id, f"flush-stress-{i}", cid)
            msgs, err = ws.recv_until(
                lambda o: isinstance(o, dict)
                and o.get("client_msg_id") == cid
                and o.get("type") in ("ack", "error"),
                timeout=args.timeout,
            )
            ack = next(
                (o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid),
                None,
            )
            if err is None and ack and ack.get("type") == "ack":
                ok += 1
            else:
                errors.append({"cid": cid, "err": err, "reply": ack})
        except Exception as e:  # noqa: BLE001
            errors.append({"cid": cid, "exception": repr(e)})
    ws.close()
    with lock:
        results.append({"ok": ok, "errors": errors})


def post_flush_probe(args: argparse.Namespace, http: Http, sender: dict,
                     receiver_id: int) -> bool:
    ws = Ws(args.comet_host, args.comet_port, sender["token"])
    time.sleep(0.3)
    cid = f"flush-probe-{int(time.time() * 1000)}"
    send_text_msg(ws, receiver_id, "flush-probe", cid)
    msgs, err = ws.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("client_msg_id") == cid
        and o.get("type") in ("ack", "error"),
        timeout=args.timeout,
    )
    ws.close()
    ack = next(
        (o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid), None
    )
    return err is None and bool(ack and ack.get("type") == "ack")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--connections", type=int, default=4)
    p.add_argument("--messages", type=int, default=25)
    p.add_argument("--flush-interval-ms", type=int, default=20)
    p.add_argument("--timeout", type=float, default=8.0)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    st, health = http.get("/health")
    if not (st == 200 and health and health.get("status") == "ok"):
        print("Logic HTTP 不可用", file=sys.stderr)
        return 1

    pairs = [("alice", "bob"), ("carol", "dave"), ("alice", "carol"), ("carol", "bob")]
    accounts: dict[str, dict | None] = {}
    for sender_name, receiver_name in pairs[: args.connections]:
        for name in (sender_name, receiver_name):
            if name not in accounts:
                accounts[name] = login(http, name)
    if any(v is None for v in accounts.values()):
        check.ok("accounts ready", False, accounts)
        return check.summary()
    check.ok("accounts ready", True)

    stop_flush = threading.Event()
    flush_count = 0

    def flusher() -> None:
        nonlocal flush_count
        while not stop_flush.is_set():
            try:
                redis_cmd(
                    args.redis_host, args.redis_port, args.redis_db,
                    "SCRIPT", "FLUSH",
                )
                flush_count += 1
            except Exception:  # noqa: BLE001
                pass
            time.sleep(args.flush_interval_ms / 1000.0)

    results: list[dict] = []
    lock = threading.Lock()
    threads: list[threading.Thread] = []
    flush_thread = threading.Thread(target=flusher, daemon=True)
    flush_thread.start()
    for idx, (sender_name, receiver_name) in enumerate(pairs[: args.connections]):
        sender = accounts[sender_name]
        receiver = accounts[receiver_name]
        assert sender and receiver
        t = threading.Thread(
            target=sender_worker,
            args=(args, http, sender, receiver["user_id"], args.messages, results, lock),
        )
        threads.append(t)
        t.start()
    for t in threads:
        t.join()
    stop_flush.set()
    flush_thread.join(timeout=2)

    acks = sum(r["ok"] for r in results)
    errors = [e for r in results for e in r["errors"]]
    total = args.connections * args.messages
    check.ok("script flushes happened during stress", flush_count > 0, flush_count)
    check.ok("all sends acked with zero business errors",
             acks == total and len(errors) == 0,
             {"acks": acks, "total": total, "errors": errors[:5]})
    check.ok("scripts auto-reloaded after final flush",
             post_flush_probe(args, http, accounts[pairs[0][0]], accounts[pairs[0][1]]["user_id"]))
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
