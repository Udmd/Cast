#!/usr/bin/env python3
"""主动加入群聊接口 /api/group/join 端到端验证（仅标准库）。"""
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


def recv_group_system(ws: Ws, timeout: float = 4.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        frames, ws.buf = decode_frames(ws.buf)
        for op, payload in frames:
            if op != 1:
                continue
            try:
                obj = json.loads(payload.decode())
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and obj.get("type") == "group_system":
                return obj
        try:
            ws.s.settimeout(max(0.05, min(0.5, deadline - time.time())))
            chunk = ws.s.recv(65536)
            if not chunk:
                break
            ws.buf += chunk
        except socket.timeout:
            continue
    return None


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, 5.0)
    suffix = int(time.time() * 1000)
    owner = register_named(http, f"gj_o_{suffix}", f"群主{suffix % 1000}")
    joiner = register_named(http, f"gj_j_{suffix}", f"加入者{suffix % 1000}")
    check.ok("accounts ready", bool(owner and joiner), (owner, joiner))

    st, body = http.post(
        "/api/group/create",
        {"name": "主动加群测试", "member_ids": []},
        headers=bearer(owner["token"]),
    )
    gid = int(((body or {}).get("data") or {}).get("group_id", 0) or 0)
    sid = f"group:{gid}"
    check.ok("create group", st == 200 and gid > 0, body)
    if gid <= 0:
        return check.summary()

    wo = Ws(args.comet_host, args.comet_port, owner["token"])
    wj = Ws(args.comet_host, args.comet_port, joiner["token"])
    time.sleep(0.4)

    st, join = http.post(
        "/api/group/join", {"group_id": gid}, headers=bearer(joiner["token"])
    )
    jd = ((join or {}).get("data") or {}) if isinstance(join, dict) else {}
    join_seq = int(jd.get("join_seq", -1))
    check.ok(
        "join group ok with join_seq",
        st == 200
        and (join or {}).get("code") == 0
        and jd.get("already_member") is False
        and join_seq >= 0,
        join,
    )
    for who, ws in (("owner", wo), ("joiner", wj)):
        frame = recv_group_system(ws)
        check.ok(
            f"{who} receives member_join notice",
            frame is not None
            and frame.get("event") == "member_join"
            and int(frame.get("user_id", 0)) == int(joiner["user_id"])
            and "加入了群聊" in str(frame.get("text", ""))
            and int(frame.get("msg_seq", 0)) > join_seq,
            frame,
        )

    # 历史/成员列表
    _, hist = http.post(
        "/api/session/history",
        {"session_id": sid, "anchor_seq": 0, "limit": 20},
        headers=bearer(joiner["token"]),
    )
    msgs = ((hist or {}).get("data") or {}).get("messages") or []
    check.ok(
        "joiner history contains join notice",
        any(m.get("msg_type") == "system" for m in msgs),
        msgs,
    )
    _, mem = http.post(
        "/api/group/members",
        {"group_id": gid, "cursor": 0, "limit": 100},
        headers=bearer(owner["token"]),
    )
    ids = [
        int(m.get("user_id", 0))
        for m in ((((mem or {}).get("data") or {}).get("members")) or [])
    ]
    check.ok(
        "member list contains joiner",
        int(joiner["user_id"]) in ids and int(owner["user_id"]) in ids,
        ids,
    )

    # 重复加入：already_member true，不占序号、不再广播
    seq_key = f"session:{{{sid}}}:seq"
    before = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
    before_seq = int(before) if before not in (None, "") else 0
    st2, join2 = http.post(
        "/api/group/join", {"group_id": gid}, headers=bearer(joiner["token"])
    )
    jd2 = ((join2 or {}).get("data") or {}) if isinstance(join2, dict) else {}
    check.ok(
        "join again returns already_member without new notice",
        st2 == 200
        and (join2 or {}).get("code") == 0
        and jd2.get("already_member") is True,
        join2,
    )
    check.ok(
        "repeated join emits no group_system frame",
        recv_group_system(wo, timeout=0.6) is None,
    )
    after = redis_cmd(args.redis_host, args.redis_port, args.redis_db, "GET", seq_key)
    after_seq = int(after) if after not in (None, "") else 0
    check.ok("repeated join consumes no seq", after_seq == before_seq, (before_seq, after_seq))

    # 不存在的群
    st3, join3 = http.post(
        "/api/group/join", {"group_id": 999999999}, headers=bearer(joiner["token"])
    )
    check.ok("join missing group -> 404", st3 == 404, (st3, join3))

    wo.close()
    wj.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
