#!/usr/bin/env python3
"""邀请成员入群通告端到端验证（仅标准库）。

覆盖：
  1. 邀请新成员入群：实时推送 group_system（event=member_join）给群内所有成员，
     包括新成员本人；
  2. 离线新成员 /api/sync 能补拉入群系统消息，join_seq 前的历史仍不可见，且不计未读；
  3. 重复邀请已在群成员不产生重复通告、不占序号。

用法：
  python3 scripts/e2e_group_invite.py --no-web
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import time

from zvclient import (
    Check,
    Http,
    Ws,
    bearer,
    decode_frames,
    is_type,
    MD5_123456,
    redis_cmd,
    register_or_login,
)


def register_named(http: Http, account: str, name: str) -> dict:
    _, body = http.post(
        "/api/register",
        {"account": account, "password": MD5_123456, "name": name},
    )
    if body and body.get("code") == 0:
        return body["data"]
    data = register_or_login(http, account)
    assert data
    return data


def send_group(ws: Ws, gid: int, text: str, cid: str):
    ws.send_text(
        {
            "type": "group_chat",
            "group_id": gid,
            "client_msg_id": cid,
            "content": {"text": text},
        }
    )
    msgs, _ = ws.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("type") in ("ack", "error")
        and o.get("client_msg_id") == cid
    )
    return next(
        (o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid),
        None,
    )


def sync_entry(http: Http, token: str, sid: str):
    _, body = http.post("/api/sync", {}, headers=bearer(token))
    sessions = (
        ((body or {}).get("data") or {}).get("sessions") or []
        if isinstance(body, dict)
        else []
    )
    return next((s for s in sessions if s.get("session_id") == sid), None)



def recv_group_systems(ws: Ws, count: int, timeout: float = 4.0) -> list[dict]:
    """批量读取 group_system 帧，保留同一 TCP 包里尚未处理的后续帧。"""
    results: list[dict] = []
    deadline = time.time() + timeout
    while len(results) < count and time.time() < deadline:
        frames, ws.buf = decode_frames(ws.buf)
        for op, payload in frames:
            if op != 1:
                continue
            try:
                obj = json.loads(payload.decode())
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and obj.get("type") == "group_system":
                results.append(obj)
        if len(results) >= count:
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
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    owner = register_named(http, f"gi_o_{suffix}", f"群主{suffix % 1000}")
    existing = register_named(http, f"gi_e_{suffix}", f"老成员{suffix % 1000}")
    online_new = register_named(http, f"gi_n_{suffix}", f"新成员{suffix % 1000}")
    offline_new = register_named(http, f"gi_f_{suffix}", f"离线新成员{suffix % 1000}")
    if not check.ok(
        "accounts ready",
        bool(owner and existing and online_new and offline_new),
        (owner, existing, online_new, offline_new),
    ):
        return check.summary()

    st, body = http.post(
        "/api/group/create",
        {"name": "入群通告群", "member_ids": [existing["user_id"]]},
        headers=bearer(owner["token"]),
    )
    gid = int(((body or {}).get("data") or {}).get("group_id", 0) or 0)
    sid = f"group:{gid}"
    check.ok("create group", st == 200 and gid > 0, body)
    if gid <= 0:
        return check.summary()

    wo = Ws(args.comet_host, args.comet_port, owner["token"])
    we = Ws(args.comet_host, args.comet_port, existing["token"])
    wn = Ws(args.comet_host, args.comet_port, online_new["token"])
    time.sleep(0.4)

    # 入群前发一条群消息（用于验证新成员看不到 join_seq 之前历史）
    pre = send_group(wo, gid, "before-invite", f"gi-pre-{suffix}")
    for ws in (we,):
        ws.recv_until(lambda o: isinstance(o, dict) and "before-invite" in json.dumps(o))

    st, inv = http.post(
        "/api/group/invite",
        {"group_id": gid, "user_ids": [online_new["user_id"], offline_new["user_id"]]},
        headers=bearer(owner["token"]),
    )
    inv_data = ((inv or {}).get("data") or {}) if isinstance(inv, dict) else {}
    join_seq = int(inv_data.get("join_seq", 0) or 0)
    check.ok("invite two new members", st == 200 and (inv or {}).get("code") == 0, inv)

    # 群内所有在线成员（含新成员本人）都应收到两条 member_join 通告
    for name, ws in (("owner", wo), ("existing", we), ("new-online", wn)):
        seen = [
            m
            for m in recv_group_systems(ws, 2)
            if m.get("event") == "member_join"
        ]
        names = sorted(str(m.get("user_name", "")) for m in seen)
        check.ok(
            f"{name} receives member_join notices for both new members",
            len(seen) == 2
            and all(int(m.get("group_id", 0)) == gid for m in seen)
            and all(int(m.get("msg_seq", 0)) > join_seq for m in seen)
            and all("加入了群聊" in str(m.get("text", "")) for m in seen)
            and names == sorted([online_new["name"], offline_new["name"]]),
            (seen, names),
        )

    # 离线新成员 sync 补拉入群通告；入群前历史不可见；未读为 0
    entry = sync_entry(http, offline_new["token"], sid)
    sm = (entry or {}).get("messages") or []
    sys_msgs = [m for m in sm if m.get("msg_type") == "system"]
    check.ok(
        "offline new member sync gets join notices",
        entry is not None
        and len(sys_msgs) == 2
        and all("加入了群聊" in json.dumps(m, ensure_ascii=False) for m in sys_msgs)
        and "before-invite" not in json.dumps(entry, ensure_ascii=False),
        entry,
    )
    check.ok(
        "join notices do not increase unread",
        (entry or {}).get("unread") == 0,
        (entry or {}).get("unread"),
    )

    # 重复邀请已在群成员：不产生新通告、不占序号
    seq_key = f"session:{{{sid}}}:seq"
    before_raw = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
    before_seq = int(before_raw) if before_raw not in (None, "") else 0
    st, dup = http.post(
        "/api/group/invite",
        {"group_id": gid, "user_ids": [online_new["user_id"]]},
        headers=bearer(owner["token"]),
    )
    check.ok("re-invite existing member ok", st == 200 and (dup or {}).get("code") == 0, dup)
    msgs, _err = wo.recv_until(is_type("group_system"), timeout=0.7)
    check.ok(
        "re-invite existing member emits no join notice",
        not any(is_type("group_system")(m) for m in msgs),
        msgs,
    )
    after_raw = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
    after_seq = int(after_raw) if after_raw not in (None, "") else 0
    check.ok(
        "re-invite existing member consumes no seq",
        after_seq == before_seq,
        (before_seq, after_seq),
    )

    wo.close()
    we.close()
    wn.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
