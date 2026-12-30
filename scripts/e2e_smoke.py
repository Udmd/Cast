#!/usr/bin/env python3
"""ZVCast 基础版全链路功能验证（仅标准库）。

覆盖：健康检查、注册 / 登录、HTTP 鉴权、WS 握手鉴权、WS 单聊 ACK 与实时推送、
同一用户多连接、落盘后的历史 / 会话列表 / 未读 / 已读、会话越权。

用法：
  ./scripts/start_all.sh
  python3 scripts/e2e_smoke.py            # 不检查 Web 静态页加 --no-web
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request

from zvclient import (
    MD5_123456,
    Check,
    Http,
    Ws,
    bearer,
    history,
    is_type,
    login,
    send_text_msg,
    single_session_id,
)


def run(args: argparse.Namespace) -> int:
    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)

    st, health = http.get("/health")
    if not check.ok("health", st == 200 and health and health.get("status") == "ok", health):
        print("Logic HTTP 不可用，请先执行 ./scripts/start_all.sh", file=sys.stderr)
        return check.summary()

    if not args.no_web:
        try:
            url = f"http://{args.demo_host}:{args.demo_port}/index.html"
            with urllib.request.urlopen(url, timeout=args.timeout) as resp:
                page = resp.read()
            check.ok("web demo index", resp.status == 200 and len(page) > 100, len(page))
        except Exception as e:  # noqa: BLE001 — 静态页失败不阻断后续 API
            check.ok("web demo index", False, e)

    # ---- 注册 / 登录 ----
    alice = login(http, "alice")
    bob = login(http, "bob")
    carol = login(http, "carol")
    check.ok("login alice", bool(alice))
    check.ok("login bob", bool(bob))
    check.ok("login carol", bool(carol))
    if not (alice and bob and carol):
        return check.summary()

    _, reg = http.post(
        "/api/register",
        {"account": args.register_account, "password": MD5_123456, "name": "E2E"},
    )
    check.ok("register (new or 409)", bool(reg and reg.get("code") in (0, 409)), reg)
    _, dup = http.post("/api/register", {"account": "alice", "password": MD5_123456})
    check.ok("register duplicate -> 409", bool(dup and dup.get("code") == 409), dup)
    st_bad, bad_body = http.post(
        "/api/login", {"account": "alice", "password": "bad"}
    )
    st_unknown, unknown_body = http.post(
        "/api/login", {"account": "nobody_e2e_x", "password": MD5_123456}
    )
    check.ok(
        "login wrong password / unknown account -> same 401 + message",
        st_bad == 401
        and st_unknown == 401
        and (bad_body or {}).get("code") == (unknown_body or {}).get("code")
        and (bad_body or {}).get("message") == (unknown_body or {}).get("message"),
        (st_bad, bad_body, st_unknown, unknown_body),
    )
    st, _ = http.post("/api/session/list_single", {})
    check.ok("no token -> 401", st == 401, st)
    st, _ = http.post("/api/session/list_single", {}, headers=bearer("deadbeef"))
    check.ok("bad token -> 401", st == 401, st)
    st, _ = http.post("/api/message/send", {}, headers=bearer(alice["token"]))
    check.ok("HTTP send invalid body -> 400", st == 400, st)

    # ---- WS 握手 ----
    bad = Ws(args.comet_host, args.comet_port, "")
    check.ok("ws no token -> 401", "401" in bad.status, bad.status)
    bad.close()
    bad = Ws(args.comet_host, args.comet_port, "deadbeef")
    _, err = bad.recv_until(lambda o: False, timeout=3)
    check.ok("ws bad token closed 4001", bool(err and "4001" in err), err)
    bad.close()

    wa = Ws(args.comet_host, args.comet_port, alice["token"])
    wb = Ws(args.comet_host, args.comet_port, bob["token"])
    wb2 = Ws(args.comet_host, args.comet_port, bob["token"])  # bob 第二个标签页
    check.ok("ws alice 101", "101" in wa.status, wa.status)
    check.ok("ws bob 101", "101" in wb.status, wb.status)
    time.sleep(0.5)  # 等 VerifyToken 写完路由

    # ---- 单聊：ACK + 实时推送 ----
    sid = single_session_id(alice["user_id"], bob["user_id"])
    text = f"e2e-hello-{int(time.time() * 1000)}"
    cid = f"e2e-{int(time.time() * 1000)}"
    send_text_msg(wa, bob["user_id"], text, cid)
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ack = next((o for o in msgs if is_type("ack")(o)), None)
    check.ok(
        "ws single ack",
        err is None and ack is not None and ack.get("client_msg_id") == cid,
        (err, msgs),
    )
    msg_id = (ack or {}).get("msg_id", "")
    check.ok("ack msg_id is session-seq", msg_id.startswith(sid + "-"), msg_id)

    for name, ws in (("bob", wb), ("bob tab2", wb2)):
        msgs, err = ws.recv_until(lambda o: isinstance(o, dict) and text in json.dumps(o))
        push = next((o for o in msgs if isinstance(o, dict) and text in json.dumps(o)), {})
        check.ok(
            f"push to {name}",
            err is None
            and push.get("msg_id") == msg_id
            and push.get("msg_seq", 0) > 0
            and push.get("create_time", 0) > 0
            and push.get("from_user_id") == alice["user_id"],
            (err, msgs),
        )

    wa.send_text({"type": "chatroom", "room_id": 1, "client_msg_id": "x"})
    msgs, err = wa.recv_until(is_type("error"))
    check.ok("unsupported type -> error", err is None, (err, msgs))

    # ---- 落盘后：历史 / 会话列表 / 未读 / 已读 ----
    seq = int(msg_id.rsplit("-", 1)[-1]) if msg_id else 0
    found = False
    deadline = time.time() + args.persist_wait
    while time.time() < deadline and not found:
        found = any(
            m.get("msg_seq") == seq and text in json.dumps(m, ensure_ascii=False)
            for m in history(http, bob["token"], sid)
        )
        if not found:
            time.sleep(0.2)
    check.ok("history has message (with content) after persist", found, seq)

    _, lst = http.post("/api/session/list_single", {}, headers=bearer(bob["token"]))
    sessions = ((lst or {}).get("data") or {}).get("sessions") or []
    row = next((s for s in sessions if s.get("session_id") == sid), None)
    check.ok(
        "session list has peer",
        bool(row and row.get("peer_user_id") == alice["user_id"] and row.get("last_msg_seq", 0) >= seq),
        sessions,
    )

    _, unread = http.post("/api/session/unread", {"session_id": sid}, headers=bearer(bob["token"]))
    n = ((unread or {}).get("data") or {}).get("unread", -1)
    check.ok("unread >= 1", n >= 1, unread)
    _, mr = http.post(
        "/api/session/mark_read", {"session_id": sid, "read_seq": seq}, headers=bearer(bob["token"])
    )
    check.ok("mark_read", bool(mr and mr.get("code") == 0), mr)
    _, unread = http.post("/api/session/unread", {"session_id": sid}, headers=bearer(bob["token"]))
    check.ok("unread == 0 after mark_read", ((unread or {}).get("data") or {}).get("unread") == 0, unread)

    st, _ = http.post(
        "/api/session/history", {"session_id": sid, "anchor_seq": 0, "limit": 5},
        headers=bearer(carol["token"]),
    )
    check.ok("history of others -> 403", st == 403, st)

    # ---- 多端在线：from_self 回显 / read_sync / /api/sync ----
    wa2 = Ws(args.comet_host, args.comet_port, alice["token"])
    time.sleep(0.4)
    cid2 = f"e2e-dev-{int(time.time() * 1000)}"
    send_text_msg(wa, bob["user_id"], "e2e-device-echo", cid2)
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ack2 = next((o for o in msgs if is_type("ack")(o)), None)
    mid2 = (ack2 or {}).get("msg_id", "")
    seq2 = int(mid2.rsplit("-", 1)[-1]) if mid2 else 0
    msgs, err = wa2.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") == "single_chat" and o.get("msg_id") == mid2
    )
    echo = next((o for o in msgs if isinstance(o, dict) and o.get("msg_id") == mid2), {})
    check.ok("other alice connection receives from_self=true", err is None and echo.get("from_self") is True, (err, msgs))

    st, _ = http.post(
        "/api/session/mark_read", {"session_id": sid, "read_seq": seq2},
        headers=bearer(alice["token"]),
    )
    msgs, err = wa2.recv_until(is_type("read_sync"), timeout=3)
    rs = next((o for o in msgs if is_type("read_sync")(o) and o.get("session_id") == sid), None)
    check.ok(
        "other alice connection receives read_sync",
        st == 200 and err is None and rs is not None and rs.get("read_seq") == seq2 and rs.get("unread") == 0,
        (err, msgs),
    )

    st, sync = http.post("/api/sync", {}, headers=bearer(bob["token"]))
    sync_sessions = (((sync or {}).get("data") or {}).get("sessions") or []) if isinstance(sync, dict) else []
    sync_entry = next((x for x in sync_sessions if x.get("session_id") == sid), {})
    sync_msgs = sync_entry.get("messages") or []
    check.ok(
        "/api/sync returns session with ordered unique messages",
        st == 200
        and sync_entry.get("latest_seq", 0) >= seq2
        and any(m.get("msg_seq") == seq2 for m in sync_msgs)
        and all(sync_msgs[i]["msg_seq"] > sync_msgs[i - 1]["msg_seq"] for i in range(1, len(sync_msgs))),
        {k: sync_entry.get(k) for k in ("latest_seq", "read_seq", "unread", "has_more")},
    )

    # ---- 撤回 / 仅自己删除 ----
    secret = f"e2e-recall-secret-{int(time.time() * 1000)}"
    cid3 = f"e2e-rc-{int(time.time() * 1000)}"
    send_text_msg(wa, bob["user_id"], secret, cid3)
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ack3 = next((o for o in msgs if is_type("ack")(o)), None)
    mid3 = (ack3 or {}).get("msg_id", "")
    seq3 = int(mid3.rsplit("-", 1)[-1]) if mid3 else 0
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == mid3)
    wa.send_text(
        {"type": "recall", "session_id": sid, "msg_seq": seq3,
         "client_msg_id": f"e2e-rcall-{int(time.time() * 1000)}"}
    )
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    check.ok("ws recall ack", err is None and any(is_type("ack")(o) for o in msgs), (err, msgs))
    msgs, err = wb.recv_until(is_type("recall"), timeout=3)
    check.ok(
        "bob receives recall",
        err is None and any(is_type("recall")(o) and o.get("recall_msg_seq") == seq3 for o in msgs),
        (err, msgs),
    )
    hm = history(http, bob["token"], sid, limit=100)
    check.ok(
        "recalled original text hidden in history",
        secret not in json.dumps(hm, ensure_ascii=False),
    )

    del_text = f"e2e-del-self-{int(time.time() * 1000)}"
    cid4 = f"e2e-del-{int(time.time() * 1000)}"
    send_text_msg(wa, bob["user_id"], del_text, cid4)
    msgs, err = wa.recv_until(lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error"))
    ack4 = next((o for o in msgs if is_type("ack")(o)), None)
    mid4 = (ack4 or {}).get("msg_id", "")
    seq4 = int(mid4.rsplit("-", 1)[-1]) if mid4 else 0
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == mid4)
    st, body_del = http.post(
        "/api/session/message_delete", {"session_id": sid, "msg_seq": seq4},
        headers=bearer(bob["token"]),
    )
    hm_bob = history(http, bob["token"], sid, limit=100)
    hm_alice = history(http, alice["token"], sid, limit=100)
    check.ok(
        "delete-self hides only for self",
        st == 200
        and not any(m.get("msg_seq") == seq4 for m in hm_bob)
        and any(m.get("msg_seq") == seq4 for m in hm_alice),
        body_del,
    )

    for ws in (wa, wb, wb2, wa2):
        ws.close()
    return check.summary()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ZVCast 基础版全链路功能验证")
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--demo-host", default="127.0.0.1")
    p.add_argument("--demo-port", type=int, default=9001)
    p.add_argument("--no-web", action="store_true", help="不检查 Web 静态页")
    p.add_argument("--timeout", type=float, default=5.0, help="HTTP 超时秒数")
    p.add_argument("--persist-wait", type=float, default=5.0, help="等待 Job 落盘的最长秒数")
    p.add_argument("--register-account", default="e2e_smoke", help="注册探测用账号")
    return p.parse_args()


if __name__ == "__main__":
    sys.exit(run(parse_args()))
