#!/usr/bin/env python3
"""群成员退出通告 vs 群主踢人无通告 端到端验证（仅标准库）。

覆盖：
  1. 成员主动退群 /api/group/leave：剩余在线成员实时收到 group_system 帧，
     内容包含退出者姓名与“退出了群聊”；离线成员 /api/sync 也能补拉到该消息；
  2. 系统消息写入历史，且不计入未读；
  3. 群主踢人 /api/group/remove_member：不产生系统消息、不推通告、不占群序号。

用法：
  python3 scripts/e2e_group_leave.py --no-web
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


def history(http: Http, token: str, sid: str, limit: int = 100):
    _, body = http.post(
        "/api/session/history",
        {"session_id": sid, "anchor_seq": 0, "limit": limit},
        headers=bearer(token),
    )
    return ((body or {}).get("data") or {}).get("messages") or []


def sync_entry(http: Http, token: str, sid: str):
    _, body = http.post("/api/sync", {}, headers=bearer(token))
    sessions = (
        ((body or {}).get("data") or {}).get("sessions") or []
        if isinstance(body, dict)
        else []
    )
    return next((s for s in sessions if s.get("session_id") == sid), None)


def member_ids(http: Http, token: str, gid: int) -> list[int]:
    _, body = http.post(
        "/api/group/members",
        {"group_id": gid, "cursor": 0, "limit": 100},
        headers=bearer(token),
    )
    members = (((body or {}).get("data") or {}).get("members") or [])
    return [int(m.get("user_id", 0)) for m in members]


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
    owner = register_named(http, f"gl_o_{suffix}", f"群主{suffix % 1000}")
    leaver = register_named(http, f"gl_l_{suffix}", f"退出者{suffix % 1000}")
    kickee = register_named(http, f"gl_k_{suffix}", f"被踢者{suffix % 1000}")
    offline = register_named(http, f"gl_f_{suffix}", f"离线者{suffix % 1000}")
    if not check.ok(
        "accounts ready",
        bool(owner and leaver and kickee and offline),
        (owner, leaver, kickee, offline),
    ):
        return check.summary()

    st, body = http.post(
        "/api/group/create",
        {
            "name": "退群通告群",
            "member_ids": [
                leaver["user_id"],
                kickee["user_id"],
                offline["user_id"],
            ],
        },
        headers=bearer(owner["token"]),
    )
    gid = int(((body or {}).get("data") or {}).get("group_id", 0) or 0)
    sid = f"group:{gid}"
    check.ok("create 4-member group", st == 200 and gid > 0, body)
    if gid <= 0:
        return check.summary()

    wo = Ws(args.comet_host, args.comet_port, owner["token"])
    wk = Ws(args.comet_host, args.comet_port, kickee["token"])
    time.sleep(0.4)

    # ---- 1. 成员主动退群 -> 剩余在线成员收到 group_system，离线成员 sync 补拉 ----
    st, leave = http.post(
        "/api/group/leave", {"group_id": gid}, headers=bearer(leaver["token"])
    )
    check.ok("member leaves group", st == 200 and (leave or {}).get("code") == 0, leave)

    for who, ws in (("owner", wo), ("kickee", wk)):
        msgs, err = ws.recv_until(is_type("group_system"), timeout=3)
        frame = next((m for m in msgs if is_type("group_system")(m)), None)
        check.ok(
            f"{who} receives member-leave group_system frame",
            err is None
            and frame is not None
            and frame.get("session_id") == sid
            and frame.get("group_id") == gid
            and frame.get("event") == "member_leave"
            and int(frame.get("user_id", 0)) == int(leaver["user_id"])
            and "退出了群聊" in str(frame.get("text", ""))
            and int(frame.get("msg_seq", 0)) > 0,
            (err, frame),
        )

    # 离线成员 sync 补拉 + 特殊序号不计未读
    entry = sync_entry(http, offline["token"], sid)
    sm = (entry or {}).get("messages") or []
    sys_msg = next((m for m in sm if m.get("msg_type") == "system"), None)
    check.ok(
        "offline member sync gets leave system message",
        entry is not None
        and sys_msg is not None
        and "退出了群聊" in json.dumps(sys_msg, ensure_ascii=False),
        entry,
    )
    check.ok(
        "leave system message does not increase unread",
        (entry or {}).get("unread") == 0,
        (entry or {}).get("unread"),
    )

    # 历史里有 system 消息，成员列表已不含退群者
    hm = history(http, owner["token"], sid)
    check.ok(
        "history contains leave system message",
        any(
            m.get("msg_type") == "system"
            and "退出了群聊" in json.dumps(m.get("content"), ensure_ascii=False)
            for m in hm
        ),
        hm,
    )
    ids_after_leave = member_ids(http, owner["token"], gid)
    check.ok(
        "member list refreshed without leaver",
        int(leaver["user_id"]) not in ids_after_leave and len(ids_after_leave) == 3,
        ids_after_leave,
    )

    # ---- 2. 群主踢人：不通告、不占序号、历史无系统消息 ----
    # 先清掉可能残留的旧推送帧（owner 只有刚才的 leave 帧已读走；kickee 也读走）
    seq_key = f"session:{{{sid}}}:seq"
    before_seq = redis_cmd(
        args.redis_host, args.redis_port, args.redis_db, "GET", seq_key
    )
    before_seq = int(before_seq) if before_seq not in (None, "") else 0

    st, rm = http.post(
        "/api/group/remove_member",
        {"group_id": gid, "user_id": kickee["user_id"]},
        headers=bearer(owner["token"]),
    )
    check.ok("owner removes member", st == 200 and (rm or {}).get("code") == 0, rm)

    msgs, err = wo.recv_until(is_type("group_system"), timeout=0.8)
    check.ok(
        "no system notice pushed when owner removes member",
        not any(is_type("group_system")(m) for m in msgs),
        (err, msgs),
    )
    msgs, err = wk.recv_until(is_type("group_system"), timeout=0.5)
    check.ok(
        "removed member gets no kick notice push",
        not any(is_type("group_system")(m) for m in msgs),
        (err, msgs),
    )

    after_seq_raw = redis_cmd(
        args.redis_host, args.redis_port, args.redis_db, "GET", seq_key
    )
    after_seq = int(after_seq_raw) if after_seq_raw not in (None, "") else 0
    check.ok(
        "kick does not consume group session seq",
        after_seq == before_seq,
        (before_seq, after_seq),
    )
    hm2 = history(http, owner["token"], sid)
    check.ok(
        "history has no system message for kicked member",
        not any(
            m.get("msg_type") == "system"
            and str(kickee["name"]) in json.dumps(m, ensure_ascii=False)
            for m in hm2
        ),
        hm2,
    )
    ids_after_kick = member_ids(http, owner["token"], gid)
    check.ok(
        "member list reflects kick (when opened/refreshed)",
        int(kickee["user_id"]) not in ids_after_kick and len(ids_after_kick) == 2,
        ids_after_kick,
    )

    wo.close()
    wk.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
