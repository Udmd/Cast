#!/usr/bin/env python3
"""多端在线与 /api/sync 增量补拉端到端验证（仅标准库）。

覆盖：
  1. bob 断线期间跨会话收到 50 条消息，重连一次 /api/sync 拿全、按 msg_seq 有序且无重复；
  2. 再次 sync 只返回新增增量；has_more 行为（可选 N）；
  3. alice 两端在线：A 端发送，B 端实时收到 from_self=true 回显，A 端自己不多收；
  4. A 端 mark_read 后，B 端收到 read_sync 且未读清零。

用法：
  python3 scripts/e2e_sync.py --no-web
"""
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
    register_or_login,
    send_text_msg,
    single_session_id,
)


def post_sync(http: Http, token: str, cursors: dict | None = None, raw_body=None):
    body = raw_body if raw_body is not None else (cursors or {})
    st, resp = http.post("/api/sync", body, headers=bearer(token))
    data = ((resp or {}).get("data") or {}) if isinstance(resp, dict) else {}
    return st, resp, data.get("sessions") or []


def send_and_ack(ws: Ws, to_uid: int, text: str, cid: str) -> dict | None:
    send_text_msg(ws, to_uid, text, cid)
    msgs, _ = ws.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error")
    )
    return next(
        (o for o in msgs if isinstance(o, dict) and o.get("type") in ("ack", "error")),
        None,
    )


def run(args: argparse.Namespace) -> int:
    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    alice = register_or_login(http, f"sync_a_{suffix}")
    bob = register_or_login(http, f"sync_b_{suffix}")
    carol = register_or_login(http, f"sync_c_{suffix}")
    if not check.ok("accounts ready", bool(alice and bob and carol), (alice, bob, carol)):
        return check.summary()

    # ---- 1. 断线补拉：bob 离线，alice 30 条 + carol 20 条（跨两个会话）----
    wa = Ws(args.comet_host, args.comet_port, alice["token"])
    wc = Ws(args.comet_host, args.comet_port, carol["token"])
    time.sleep(0.5)

    sent_a = []
    for i in range(30):
        text = f"sync-a-{i}"
        ack = send_and_ack(wa, bob["user_id"], text, f"sa-{suffix}-{i}")
        if ack and ack.get("type") == "ack":
            sent_a.append(int(ack["msg_id"].rsplit("-", 1)[-1]))
    sent_c = []
    for i in range(20):
        text = f"sync-c-{i}"
        ack = send_and_ack(wc, bob["user_id"], text, f"sc-{suffix}-{i}")
        if ack and ack.get("type") == "ack":
            sent_c.append(int(ack["msg_id"].rsplit("-", 1)[-1]))
    check.ok("sent 50 offline messages", len(sent_a) == 30 and len(sent_c) == 20, (len(sent_a), len(sent_c)))

    sid_ab = single_session_id(alice["user_id"], bob["user_id"])
    sid_cb = single_session_id(carol["user_id"], bob["user_id"])
    st, resp, sessions = post_sync(http, bob["token"], {})
    by_sid = {s.get("session_id"): s for s in sessions}

    def seqs_ok(entry, expected_count):
        msgs = entry.get("messages") or []
        seqs = [int(m.get("msg_seq", 0)) for m in msgs]
        return (
            len(msgs) == expected_count
            and len(set(seqs)) == len(seqs)
            and seqs == sorted(seqs)
            and all(x > 0 for x in seqs)
        )

    check.ok(
        "sync returns both sessions",
        st == 200 and sid_ab in by_sid and sid_cb in by_sid,
        sorted(by_sid),
    )
    if sid_ab in by_sid:
        e = by_sid[sid_ab]
        check.ok(
            "sync session alice-bob: 30 ordered unique msgs",
            seqs_ok(e, 30)
            and all(s in sent_a for s in [m["msg_seq"] for m in e["messages"]])
            and e.get("latest_seq", 0) >= max(sent_a)
            and e.get("unread", 0) >= 30
            and e.get("has_more") is False,
            {k: e.get(k) for k in ("latest_seq", "read_seq", "unread", "has_more")},
        )
    if sid_cb in by_sid:
        e = by_sid[sid_cb]
        check.ok(
            "sync session carol-bob: 20 ordered unique msgs",
            seqs_ok(e, 20)
            and all(s in sent_c for s in [m["msg_seq"] for m in e["messages"]]),
            {k: e.get(k) for k in ("latest_seq", "read_seq", "unread", "has_more")},
        )

    # 再次 sync（带本地 cursor）应无增量
    cursors = {s["session_id"]: int(s["latest_seq"]) for s in sessions}
    st2, _, s2 = post_sync(http, bob["token"], cursors)
    check.ok("second sync with latest cursors is empty", st2 == 200 and len(s2) == 0, s2)

    # 再来一条，只返回 1 条
    ack = send_and_ack(wa, bob["user_id"], "sync-one-more", f"sa-more-{suffix}")
    extra_seq = int(ack["msg_id"].rsplit("-", 1)[-1]) if ack and ack.get("type") == "ack" else 0
    st3, _, s3 = post_sync(http, bob["token"], cursors)
    e3 = next((s for s in s3 if s.get("session_id") == sid_ab), {})
    msgs3 = e3.get("messages") or []
    check.ok(
        "incremental sync returns only new message",
        st3 == 200 and len(msgs3) == 1 and int(msgs3[0].get("msg_seq", 0)) == extra_seq,
        msgs3,
    )

    # ---- 2. 多端在线：from_self 回显 + read_sync ----
    wa2 = Ws(args.comet_host, args.comet_port, alice["token"])
    time.sleep(0.5)
    # 清掉旧帧（上面 ack 等）
    wa.recv_until(lambda o: False, timeout=0.2)
    wa2.recv_until(lambda o: False, timeout=0.2)

    ack2 = send_and_ack(wa, bob["user_id"], "multi-device-hi", f"sa-dev-{suffix}")
    dev_msg_id = ack2.get("msg_id") if ack2 else ""
    dev_seq = int(dev_msg_id.rsplit("-", 1)[-1]) if dev_msg_id else 0
    msgs_b, err_b = wa2.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") == "single_chat" and o.get("msg_id") == dev_msg_id
    )
    echo = next((o for o in msgs_b if isinstance(o, dict) and o.get("msg_id") == dev_msg_id), {})
    check.ok(
        "alice other device receives realtime from_self=true",
        err_b is None and echo.get("from_self") is True and echo.get("from_user_id") == alice["user_id"],
        (err_b, echo),
    )
    msgs_a, _ = wa.recv_until(lambda o: False, timeout=0.4)
    self_echo_on_sender = any(
        isinstance(o, dict) and o.get("type") == "single_chat" and o.get("msg_id") == dev_msg_id
        for o in msgs_a
    )
    check.ok("sending connection itself does not get self echo", not self_echo_on_sender, msgs_a)

    # A 端 mark_read -> 本人其它端 B 收 read_sync
    st_mr, mr = http.post(
        "/api/session/mark_read",
        {"session_id": sid_ab, "read_seq": dev_seq},
        headers=bearer(alice["token"]),
    )
    check.ok("mark_read ok", st_mr == 200 and bool(mr and mr.get("code") == 0), mr)
    msgs_rs, err_rs = wa2.recv_until(is_type("read_sync"), timeout=3)
    rs = next((o for o in msgs_rs if is_type("read_sync")(o) and o.get("session_id") == sid_ab), {})
    check.ok(
        "other device receives read_sync with unread cleared",
        err_rs is None
        and rs.get("read_seq") == dev_seq
        and rs.get("unread") == 0,
        (err_rs, msgs_rs),
    )

    # 服务端读游标/未读也一致
    st_un, un = http.post("/api/session/unread", {"session_id": sid_ab}, headers=bearer(alice["token"]))
    check.ok(
        "alice unread is 0 after mark_read",
        st_un == 200 and ((un or {}).get("data") or {}).get("unread") == 0,
        un,
    )

    # sync 返回 read_seq 与 unread 同步清零
    st4, _, s4 = post_sync(http, alice["token"], {})
    ea = next((s for s in s4 if s.get("session_id") == sid_ab), {})
    check.ok(
        "sync reflects read_seq and cleared unread for alice",
        st4 == 200 and ea.get("read_seq", 0) >= dev_seq and ea.get("unread") == 0,
        {k: ea.get(k) for k in ("latest_seq", "read_seq", "unread", "has_more")},
    )

    for ws in (wa, wa2, wc):
        ws.close()
    return check.summary()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--no-web", action="store_true")
    return p.parse_args()


if __name__ == "__main__":
    sys.exit(run(parse_args()))
