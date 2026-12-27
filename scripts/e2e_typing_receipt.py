#!/usr/bin/env python3
"""已读回执与正在输入（typing）端到端验证（仅标准库）。"""
from __future__ import annotations

import argparse
import json
import sys
import time

from zvclient import (
    Check,
    Http,
    Ws,
    bearer,
    is_type,
    redis_cmd,
    register_or_login,
    send_text_msg,
    single_session_id,
)


def get_seq(redis_host: str, redis_port: int, redis_db: int, sid: str) -> int:
    v = redis_cmd(redis_host, redis_port, redis_db, "GET", f"session:{{{sid}}}:seq")
    return int(v) if v is not None else 0


def unread(http: Http, token: str, sid: str) -> int:
    _, body = http.post("/api/session/unread", {"session_id": sid}, headers=bearer(token))
    return (((body or {}).get("data") or {}).get("unread", -1)) if isinstance(body, dict) else -1


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--typing-count", type=int, default=100)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    alice = register_or_login(http, f"tr_a_{suffix}")
    bob = register_or_login(http, f"tr_b_{suffix}")
    if not check.ok("accounts ready", bool(alice and bob), (alice, bob)):
        return check.summary()
    sid = single_session_id(alice["user_id"], bob["user_id"])

    wa = Ws(args.comet_host, args.comet_port, alice["token"])
    wb = Ws(args.comet_host, args.comet_port, bob["token"])
    time.sleep(0.5)

    text = f"receipt-msg-{suffix}"
    send_text_msg(wa, bob["user_id"], text, f"tr-msg-{suffix}")
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ack = next((o for o in msgs if isinstance(o, dict) and o.get("type") == "ack"), None)
    check.ok("send ack", bool(ack), (err, msgs))
    seq = int(ack["msg_id"].rsplit("-", 1)[-1]) if ack and ack.get("msg_id") else 0
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack or {}).get("msg_id"))

    seq_before = get_seq(args.redis_host, args.redis_port, args.redis_db, sid)
    # unread 口径只认已落盘水位，先等这条消息被 Persist 追上再比较前后不变。
    alice_unread_before = unread(http, alice["token"], sid)
    deadline = time.time() + 5
    while alice_unread_before < 1 and time.time() < deadline:
        time.sleep(0.1)
        alice_unread_before = unread(http, alice["token"], sid)
    # bob 将消息标为已读到 seq
    st, mr = http.post(
        "/api/session/mark_read",
        {"session_id": sid, "read_seq": seq},
        headers=bearer(bob["token"]),
    )
    check.ok("bob mark_read ok", st == 200 and bool(mr and mr.get("code") == 0), mr)

    msgs, err = wa.recv_until(is_type("read_receipt"), timeout=3)
    receipt = next(
        (o for o in msgs if is_type("read_receipt")(o) and o.get("session_id") == sid),
        None,
    )
    check.ok(
        "alice receives read_receipt from bob",
        err is None
        and receipt is not None
        and int(receipt.get("reader", 0)) == bob["user_id"]
        and int(receipt.get("read_seq", 0)) == seq,
        (err, msgs),
    )
    seq_after_receipt = get_seq(args.redis_host, args.redis_port, args.redis_db, sid)
    check.ok(
        "read_receipt does not change session seq",
        seq_after_receipt == seq_before == seq,
        (seq_before, seq_after_receipt, seq),
    )
    alice_unread_after = unread(http, alice["token"], sid)
    check.ok(
        "read_receipt does not change peer unread",
        alice_unread_after == alice_unread_before,
        (alice_unread_before, alice_unread_after),
    )
    check.ok(
        "bob unread cleared by mark_read",
        unread(http, bob["token"], sid) == 0,
    )

    # ---- typing：连续很多次，服务端 3 秒节流 ----
    wa.recv_until(lambda o: False, timeout=0.15)  # 清掉旧帧
    wb.recv_until(lambda o: False, timeout=0.15)
    for _ in range(args.typing_count):
        wa.send_text({"type": "typing", "session_id": sid})

    typing_msgs, err = wb.recv_until(lambda o: False, timeout=3.0)
    typos = [
        o
        for o in typing_msgs
        if isinstance(o, dict)
        and o.get("type") == "typing"
        and o.get("session_id") == sid
        and int(o.get("from_user_id", 0)) == alice["user_id"]
    ]
    check.ok(
        f"{args.typing_count} typing frames -> peer receives 1..2 in 3s",
        1 <= len(typos) <= 2,
        f"received={len(typos)} err={err}",
    )
    seq_after_typing = get_seq(args.redis_host, args.redis_port, args.redis_db, sid)
    check.ok(
        "typing does not change session seq",
        seq_after_typing == seq_before == seq,
        (seq_before, seq_after_typing, seq),
    )
    _, body_un = http.post("/api/session/unread", {"session_id": sid}, headers=bearer(bob["token"]))
    check.ok(
        "typing does not change unread",
        ((body_un or {}).get("data") or {}).get("unread") == 0,
        body_un,
    )
    # typing 不落盘 / 不产生历史消息
    _, hist = http.post(
        "/api/session/history",
        {"session_id": sid, "anchor_seq": 0, "limit": 100},
        headers=bearer(bob["token"]),
    )
    hm = (((hist or {}).get("data") or {}).get("messages") or []) if isinstance(hist, dict) else []
    check.ok(
        "typing not persisted in history",
        len(hm) == 1 and hm[0].get("msg_seq") == seq,
        [m.get("msg_seq") for m in hm],
    )
    _, sync = http.post("/api/sync", {}, headers=bearer(bob["token"]))
    ss = (((sync or {}).get("data") or {}).get("sessions") or []) if isinstance(sync, dict) else []
    entry = next((s for s in ss if s.get("session_id") == sid), {})
    check.ok(
        "typing not visible in /api/sync",
        int(entry.get("latest_seq", 0)) == seq
        and len(entry.get("messages") or []) == 1,
        entry.get("latest_seq"),
    )

    for ws in (wa, wb):
        ws.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
