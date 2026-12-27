#!/usr/bin/env python3
"""群聊（持久成员、离线补拉、权限/join_seq/成员管理）端到端验证（仅标准库）。"""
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
    register_or_login,
)


def register_named(http: Http, account: str, name: str) -> dict:
    st, body = http.post(
        "/api/register",
        {"account": account, "password": MD5_123456, "name": name},
    )
    if body and body.get("code") == 0:
        return body["data"]
    data = register_or_login(http, account)
    assert data
    return data


def send_group(ws: Ws, gid: int, text: str, cid: str) -> dict | None:
    ws.send_text(
        {
            "type": "group_chat",
            "group_id": gid,
            "client_msg_id": cid,
            "content": {"text": text},
        }
    )
    msgs, err = ws.recv_until(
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
    sessions = (((body or {}).get("data") or {}).get("sessions") or []) if isinstance(body, dict) else []
    return next((s for s in sessions if s.get("session_id") == sid), None)


def unread_of(http: Http, token: str, sid: str) -> int:
    _, body = http.post("/api/session/unread", {"session_id": sid}, headers=bearer(token))
    return (((body or {}).get("data") or {}).get("unread", -1)) if isinstance(body, dict) else -1


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--messages", type=int, default=100)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    users = [
        register_named(http, f"grp_{i}_{suffix}", f"群友{i}") for i in range(6)
    ]
    owner = users[0]
    member_ids = [u["user_id"] for u in users[1:5]]

    # ---- 1. 建群 / 群资料 / 成员列表游标分页 ----
    st, body = http.post(
        "/api/group/create",
        {"name": "五人群", "member_ids": member_ids},
        headers=bearer(owner["token"]),
    )
    created = (body or {}).get("data") or {}
    gid = int(created.get("group_id", 0))
    sid = created.get("session_id", "")
    check.ok(
        "create 5-member group",
        st == 200 and gid > 0 and sid == f"group:{gid}" and created.get("member_count") == 5,
        body,
    )
    st, info = http.post("/api/group/info", {"group_id": gid}, headers=bearer(owner["token"]))
    info_data = (info or {}).get("data") or {}
    check.ok(
        "group info",
        st == 200 and info_data.get("name") == "五人群" and info_data.get("member_count") == 5,
        info,
    )
    seen_ids = []
    cursor = 0
    pages = 0
    while True:
        st, page = http.post(
            "/api/group/members",
            {"group_id": gid, "cursor": cursor, "limit": 2},
            headers=bearer(owner["token"]),
        )
        pdata = (page or {}).get("data") or {}
        arr = pdata.get("members") or []
        seen_ids += [m["user_id"] for m in arr]
        pages += 1
        if not pdata.get("has_more"):
            break
        cursor = int(pdata.get("next_cursor", 0))
        if pages > 10:
            break
    check.ok(
        "member list cursor pagination",
        sorted(seen_ids) == sorted([owner["user_id"]] + member_ids) and pages == 3,
        (seen_ids, pages),
    )

    # ---- 2. 5 人群，2 人离线期间 100 条消息 ----
    online = [Ws(args.comet_host, args.comet_port, users[i]["token"]) for i in range(3)]
    time.sleep(0.5)
    seqs = []
    t0 = time.time()
    for i in range(args.messages):
        text = f"group-msg-{i}"
        ack = send_group(online[0], gid, text, f"g-{suffix}-{i}")
        if not ack or ack.get("type") != "ack":
            check.ok(f"send group message {i}", False, ack)
            break
        seqs.append(int(ack["msg_id"].rsplit("-", 1)[-1]))
    check.ok(
        f"send {args.messages} group messages",
        len(seqs) == args.messages and seqs == list(range(1, args.messages + 1)),
        (len(seqs), round(time.time() - t0, 2)),
    )
    # 在线成员收到最后一条实时推送
    last_text = f"group-msg-{args.messages - 1}"
    for idx in (1, 2):
        msgs, err = online[idx].recv_until(
            lambda o: isinstance(o, dict) and last_text in json.dumps(o)
        )
        check.ok(
            f"online member {idx} gets group push",
            err is None and any(last_text in json.dumps(o) for o in msgs),
            (err, msgs[-1:] if msgs else msgs),
        )

    # 两个离线成员：unread = 100，补拉完整有序
    for idx in (3, 4):
        entry = sync_entry(http, users[idx]["token"], sid)
        msgs = (entry or {}).get("messages") or []
        got_seqs = [int(m.get("msg_seq", 0)) for m in msgs]
        check.ok(
            f"offline member {idx} sync unread=100 ordered complete",
            entry is not None
            and entry.get("unread") == args.messages
            and entry.get("latest_seq") == args.messages
            and got_seqs == list(range(1, args.messages + 1)),
            {k: (entry or {}).get(k) for k in ("latest_seq", "read_seq", "unread", "has_more")},
        )
        # unread 只认已落盘水位，等 Persist 追上这批消息。
        deadline = time.time() + 5
        off_unread = unread_of(http, users[idx]["token"], sid)
        while off_unread != args.messages and time.time() < deadline:
            time.sleep(0.1)
            off_unread = unread_of(http, users[idx]["token"], sid)
        check.ok(
            f"offline member {idx} /api/session/unread = 100",
            off_unread == args.messages,
        )
        _, lst = http.post("/api/session/list_single", {}, headers=bearer(users[idx]["token"]))
        lst_sessions = ((lst or {}).get("data") or {}).get("sessions") or []
        row = next((x for x in lst_sessions if x.get("session_id") == sid), None)
        check.ok(
            f"offline member {idx} session list contains group",
            bool(row and row.get("peer_name") == "五人群" and row.get("group_id") == gid),
            row,
        )

    # ---- 3. join_seq：入群前历史不可见 ----
    newbie = users[5]
    st, inv = http.post(
        "/api/group/invite",
        {"group_id": gid, "user_ids": [newbie["user_id"]]},
        headers=bearer(owner["token"]),
    )
    check.ok("invite new member with join_seq", st == 200 and (inv or {}).get("code") == 0, inv)
    join_seq = int(((inv or {}).get("data") or {}).get("join_seq", 0) or 0)
    st, hist = http.post(
        "/api/session/history", {"session_id": sid, "limit": 50},
        headers=bearer(newbie["token"]),
    )
    hist_msgs = ((hist or {}).get("data") or {}).get("messages") or []
    join_notice = next((m for m in hist_msgs if m.get("msg_type") == "system"), None)
    join_notice_seq = int((join_notice or {}).get("msg_seq", 0) or 0)
    check.ok(
        "join_seq hides pre-join history, join system notice visible",
        st == 200
        and "group-msg-" not in json.dumps(hist_msgs, ensure_ascii=False)
        and join_notice is not None
        and join_notice_seq > join_seq
        and "加入了群聊" in json.dumps(join_notice, ensure_ascii=False),
        hist,
    )
    check.ok("join_seq gives 0 unread before new messages", unread_of(http, newbie["token"], sid) == 0)
    ack = send_group(online[0], gid, "after-join", f"g-aj-{suffix}")
    new_seq = int(ack["msg_id"].rsplit("-", 1)[-1]) if ack and ack.get("msg_id") else 0
    entry = sync_entry(http, newbie["token"], sid)
    new_msgs = (entry or {}).get("messages") or []
    check.ok(
        "new member only sees messages after join_seq",
        [m.get("msg_seq") for m in new_msgs] == [join_notice_seq, new_seq]
        and (entry or {}).get("unread") == 1,
        (entry or {}).get("messages"),
    )

    # ---- 4. 被移除成员立即无法发言（5xxx）且收不到后续推送 ----
    removed = users[1]
    st, rm = http.post(
        "/api/group/remove_member",
        {"group_id": gid, "user_id": removed["user_id"]},
        headers=bearer(owner["token"]),
    )
    check.ok("owner removes member", st == 200 and (rm or {}).get("code") == 0, rm)
    err_ack = send_group(online[1], gid, "should-not-send", f"g-rm-{suffix}")
    check.ok(
        "removed member send returns 5xxx",
        bool(err_ack and err_ack.get("type") == "error" and int(err_ack.get("code", 0)) // 1000 == 5),
        err_ack,
    )
    online[1].recv_until(lambda o: False, timeout=0.2)  # 清掉旧帧
    ack = send_group(online[0], gid, "after-remove", f"g-ar-{suffix}")
    check.ok("owner still can send after remove", bool(ack and ack.get("type") == "ack"), ack)
    msgs, err = online[2].recv_until(lambda o: isinstance(o, dict) and "after-remove" in json.dumps(o))
    check.ok("remaining member receives push", err is None, (err, msgs))
    msgs, err = online[1].recv_until(lambda o: False, timeout=0.8)
    check.ok(
        "removed member receives no further push",
        not any(isinstance(o, dict) and "after-remove" in json.dumps(o) for o in msgs),
        msgs,
    )
    st, _ = http.post("/api/session/history", {"session_id": sid, "limit": 5}, headers=bearer(removed["token"]))
    check.ok("removed member history -> 403", st == 403, st)
    check.ok("removed member sync no longer returns group", sync_entry(http, removed["token"], sid) is None)
    st_unread, _ = http.post(
        "/api/session/unread", {"session_id": sid}, headers=bearer(removed["token"])
    )
    check.ok("removed member unread -> 403", st_unread == 403, st_unread)

    # ---- 5. 群规模上限（默认 500，501 人建群应失败）----
    big_ids = [900_000_000 + i for i in range(501)]
    st, big = http.post(
        "/api/group/create",
        {"name": "超大群", "member_ids": big_ids},
        headers=bearer(owner["token"]),
    )
    check.ok("group_max_members rejects >500", st == 400 and not (big or {}).get("code") == 0, big)

    # ---- 6. 退群 / 解散 ----
    st, leave = http.post("/api/group/leave", {"group_id": gid}, headers=bearer(users[2]["token"]))
    check.ok("member leave group", st == 200 and (leave or {}).get("code") == 0, leave)
    st, dis = http.post("/api/group/disband", {"group_id": gid}, headers=bearer(owner["token"]))
    check.ok("owner disband group", st == 200 and (dis or {}).get("code") == 0, dis)
    st, info = http.post("/api/group/info", {"group_id": gid}, headers=bearer(owner["token"]))
    check.ok("disbanded group inaccessible", st in (403, 404), (st, info))

    for ws in online:
        ws.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
