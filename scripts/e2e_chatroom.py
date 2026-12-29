#!/usr/bin/env python3
"""聊天室端到端验证（订阅 / chatroom_join 乐观 ACK + 资格校验 / 房间扇出 / 在线人数）。

用法：
  python3 scripts/e2e_chatroom.py --no-web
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
    history,
    is_type,
    login,
    MD5_123456,
    register_or_login,
)


ROOM_ID = 1001


def ws_join(ws: Ws, room_id: int, timeout: float = 3.0):
    ws.send_text({"type": "chatroom_join", "room_id": room_id})
    return ws.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("type") in ("ack", "error")
        and (o.get("op") == "chatroom_join" or o.get("client_msg_id") == ""),
        timeout=timeout,
    )


def ws_join_expect_reject(ws: Ws, room_id: int, timeout: float = 3.0):
    """未订阅 join：先读 ACK，再读紧跟的 not a room subscriber error 帧。"""
    ws.send_text({"type": "chatroom_join", "room_id": room_id})
    all_msgs = []
    msgs, err = ws.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") == "ack"
        and o.get("op") == "chatroom_join",
        timeout=timeout,
    )
    all_msgs.extend(msgs)
    if err is not None:
        return all_msgs, err
    msgs2, err2 = ws.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") == "error"
        and o.get("op") == "chatroom_join",
        timeout=timeout,
    )
    all_msgs.extend(msgs2)
    return all_msgs, err2


def online_count(http: Http, token: str, room_id: int) -> int:
    st, body = http.post(
        "/api/chatroom/online_count", {"room_id": room_id}, headers=bearer(token)
    )
    data = ((body or {}).get("data") or {}) if isinstance(body, dict) else {}
    return int(data.get("online_count", -1)) if st == 200 else -1


def wait_online(http: Http, token: str, room_id: int, want: int, timeout: float = 5.0) -> int:
    deadline = time.time() + timeout
    last = -2
    while time.time() < deadline:
        last = online_count(http, token, room_id)
        if last == want:
            return last
        time.sleep(0.1)
    return last


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--room-id", type=int, default=ROOM_ID)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    st, health = http.get("/health")
    if not (st == 200 and health and health.get("status") == "ok"):
        print("Logic HTTP 不可用", file=sys.stderr)
        return 1

    users = {}
    for name in ("alice", "bob", "carol", "dave"):
        users[name] = login(http, name)
    check.ok("login users", all(users.values()), {k: bool(v) for k, v in users.items()})

    # 订阅：alice 是演示房间 owner 已存在，bob/carol 主动 join，dave 保持未订阅。
    for name in ("bob", "carol"):
        st, body = http.post(
            "/api/chatroom/join",
            {"room_id": args.room_id},
            headers=bearer(users[name]["token"]),
        )
        check.ok(f"HTTP join {name}", st == 200 and (body or {}).get("code") == 0, body)
    st, body = http.post(
        "/api/chatroom/join",
        {"room_id": 99999999},
        headers=bearer(users["bob"]["token"]),
    )
    check.ok("HTTP join unknown room -> 404", st == 404, (st, body))

    st, body = http.post(
        "/api/chatroom/list", {}, headers=bearer(users["alice"]["token"])
    )
    rooms = (((body or {}).get("data") or {}).get("rooms") or []) if isinstance(body, dict) else []
    row = next((r for r in rooms if r.get("room_id") == args.room_id), None)
    check.ok("HTTP room list contains subscribed room",
             st == 200 and row is not None, (st, rooms))
    before_seq = int((row or {}).get("last_msg_seq", 0) or 0)

    # 建立 WS 并 join。
    ws_alice = Ws(args.comet_host, args.comet_port, users["alice"]["token"])
    ws_bob = Ws(args.comet_host, args.comet_port, users["bob"]["token"])
    ws_carol = Ws(args.comet_host, args.comet_port, users["carol"]["token"])
    time.sleep(0.4)
    for name, ws in (("alice", ws_alice), ("bob", ws_bob), ("carol", ws_carol)):
        msgs, err = ws_join(ws, args.room_id)
        check.ok(f"ws chatroom_join ack {name}",
                 err is None and any(
                     isinstance(o, dict) and o.get("type") == "ack"
                     and o.get("op") == "chatroom_join" for o in msgs),
                 (err, msgs))
    n = wait_online(http, users["alice"]["token"], args.room_id, 3)
    check.ok("online_count == 3 after 3 users join", n == 3, n)

    # 房间消息广播：3 个在线成员各收恰好 1 条推送。
    text = f"room-hello-{int(time.time() * 1000)}"
    cid = f"room-msg-{int(time.time() * 1000)}"
    ws_alice.send_text(
        {"type": "chatroom", "room_id": args.room_id, "client_msg_id": cid,
         "content": {"text": text}}
    )
    msgs, err = ws_alice.recv_until(
        lambda o: isinstance(o, dict) and o.get("client_msg_id") == cid
        and o.get("type") in ("ack", "error"), timeout=args.timeout,
    )
    ack = next((o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid), None)
    check.ok("chatroom send ack", err is None and bool(ack and ack.get("type") == "ack"), (err, msgs))
    msg_id = (ack or {}).get("msg_id", "")
    check.ok("chatroom msg_id is room-session-seq", msg_id.startswith(f"room:{args.room_id}-"), msg_id)
    for name, ws in (("alice", ws_alice), ("bob", ws_bob), ("carol", ws_carol)):
        recv_msgs, rerr = ws.recv_until(
            lambda o: isinstance(o, dict) and text in json.dumps(o, ensure_ascii=False),
            timeout=args.timeout,
        )
        hits = [o for o in recv_msgs if isinstance(o, dict) and text in json.dumps(o, ensure_ascii=False)]
        check.ok(f"push to {name} exactly once", rerr is None and len(hits) == 1, (rerr, hits))

    # 历史 / 未读 / 房间列表 last_msg_seq。
    deadline = time.time() + args.timeout
    found = False
    seq = 0
    while time.time() < deadline and not found:
        hm = history(http, users["bob"]["token"], f"room:{args.room_id}", limit=20)
        for m in hm:
            if text in json.dumps(m, ensure_ascii=False):
                found = True
                seq = int(m.get("msg_seq", 0))
                break
        if not found:
            time.sleep(0.15)
    check.ok("room history contains message", found, seq)
    deadline = time.time() + args.timeout
    unread = -1
    while time.time() < deadline:
        st, body = http.post(
            "/api/session/unread", {"session_id": f"room:{args.room_id}"},
            headers=bearer(users["bob"]["token"]),
        )
        unread = (((body or {}).get("data") or {}).get("unread", -1)) if isinstance(body, dict) else -1
        if unread > 0:
            break
        time.sleep(0.15)
    check.ok("room unread > 0 for bob", unread > 0, unread)
    st, body = http.post(
        "/api/session/history", {"session_id": f"room:{args.room_id}"},
        headers=bearer(users["dave"]["token"]),
    )
    check.ok("unsubscribed history -> 403", st == 403, (st, body))

    st, body = http.post("/api/chatroom/list", {}, headers=bearer(users["alice"]["token"]))
    rooms = (((body or {}).get("data") or {}).get("rooms") or []) if isinstance(body, dict) else []
    row = next((r for r in rooms if r.get("room_id") == args.room_id), {})
    check.ok("room list last_msg_seq advanced",
             int(row.get("last_msg_seq", 0) or 0) >= before_seq and int(row.get("last_msg_seq", 0) or 0) >= seq,
             (before_seq, seq, row))

    # 未订阅用户 dave：先 join ACK，再 not a room subscriber，随后发言本机 not in room。
    ws_dave = Ws(args.comet_host, args.comet_port, users["dave"]["token"])
    time.sleep(0.4)
    dave_msgs, derr = ws_join_expect_reject(ws_dave, args.room_id)
    check.ok("unsubscribed join gets ack then error",
             derr is None
             and any(isinstance(o, dict) and o.get("type") == "ack" and o.get("op") == "chatroom_join" for o in dave_msgs)
             and any(isinstance(o, dict) and o.get("type") == "error"
                     and "not a room subscriber" in str(o.get("message", ""))
                     and o.get("op") == "chatroom_join" for o in dave_msgs),
             (derr, dave_msgs))
    dave_cid = f"dave-room-{int(time.time() * 1000)}"
    ws_dave.send_text(
        {"type": "chatroom", "room_id": args.room_id, "client_msg_id": dave_cid,
         "content": {"text": "dave-should-fail"}}
    )
    dm, de = ws_dave.recv_until(
        lambda o: isinstance(o, dict) and o.get("client_msg_id") == dave_cid
        and o.get("type") in ("ack", "error"), timeout=args.timeout)
    check.ok("unsubscribed send rejected locally not in room",
             de is None and any(isinstance(o, dict) and o.get("type") == "error"
                                and o.get("message") == "not in room" for o in dm),
             (de, dm))
    check.ok("online_count still 3 after rejected dave join",
             wait_online(http, users["alice"]["token"], args.room_id, 3) == 3)

    # HTTP unsubscribe carol：当前连接仍可收发。
    st, body = http.post("/api/chatroom/unsubscribe", {"room_id": args.room_id},
                         headers=bearer(users["carol"]["token"]))
    check.ok("HTTP unsubscribe carol", st == 200 and (body or {}).get("code") == 0, body)
    carol_text = f"carol-still-works-{int(time.time() * 1000)}"
    carol_cid = f"carol-cid-{int(time.time() * 1000)}"
    ws_carol.send_text({"type": "chatroom", "room_id": args.room_id,
                        "client_msg_id": carol_cid,
                        "content": {"text": carol_text}})
    cm, ce = ws_carol.recv_until(
        lambda o: isinstance(o, dict) and o.get("client_msg_id") == carol_cid
        and o.get("type") in ("ack", "error"), timeout=args.timeout)
    check.ok("unsubscribed online connection can still send",
             ce is None and any(isinstance(o, dict) and o.get("type") == "ack" for o in cm), (ce, cm))
    bm, be = ws_bob.recv_until(
        lambda o: isinstance(o, dict) and carol_text in json.dumps(o, ensure_ascii=False),
        timeout=args.timeout)
    check.ok("unsubscribed online connection push still works",
             be is None and any(isinstance(o, dict) and carol_text in json.dumps(o, ensure_ascii=False) for o in bm),
             (be, bm))

    # carol 断开连接 -> online_count 回落 2；重连 Join 被拒。
    ws_carol.close()
    n = wait_online(http, users["alice"]["token"], args.room_id, 2)
    check.ok("online_count drops to 2 after carol disconnect", n == 2, n)
    ws_carol2 = Ws(args.comet_host, args.comet_port, users["carol"]["token"])
    time.sleep(0.4)
    c2m, c2e = ws_join_expect_reject(ws_carol2, args.room_id)
    check.ok("carol reconnect join rejected after unsubscribe",
             c2e is None and any(isinstance(o, dict) and o.get("type") == "error"
                                 and "not a room subscriber" in str(o.get("message", ""))
                                 for o in c2m), (c2e, c2m))

    for ws in (ws_alice, ws_bob, ws_dave, ws_carol2):
        ws.close()
    n = wait_online(http, users["alice"]["token"], args.room_id, 0)
    check.ok("online_count returns to 0 after all disconnect", n == 0, n)
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
