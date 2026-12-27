#!/usr/bin/env python3
"""群聊消息撤回端到端验证（仅标准库）。

覆盖：
  1. 群主发送群消息，在线成员实时收到；
  2. 群主撤回自己的群消息：成员实时收到 recall 帧（带新控制序号）；
  3. 所有成员（含离线）历史 / sync 中原文不可见，并出现 recall 控制消息；
  4. 群未读数不因撤回控制消息增加（原消息未读 -1，不变成 +2）；
  5. 非作者撤回返回 3002；被移出群成员撤回返回 5001。

用法：
  python3 scripts/e2e_group_recall.py --no-web
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from zvclient import Check, Http, Ws, bearer, is_type, register_or_login


def send_group(ws: Ws, gid: int, text: str, cid: str):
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


def send_recall(ws: Ws, session_id: str, target_seq: int, cid: str):
    ws.send_text(
        {
            "type": "recall",
            "session_id": session_id,
            "msg_seq": target_seq,
            "client_msg_id": cid,
        }
    )
    msgs, err = ws.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("type") in ("ack", "error")
        and o.get("client_msg_id") == cid
    )
    return msgs, err, next(
        (o for o in msgs if isinstance(o, dict) and o.get("client_msg_id") == cid),
        None,
    )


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


def unread(http: Http, token: str, sid: str) -> int:
    _, body = http.post(
        "/api/session/unread", {"session_id": sid}, headers=bearer(token)
    )
    return (
        (((body or {}).get("data") or {}).get("unread", -1))
        if isinstance(body, dict)
        else -1
    )


def find_msg(msgs, seq: int):
    return next(
        (m for m in msgs if int(m.get("msg_seq", 0)) == int(seq)), None
    )


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    owner = register_or_login(http, f"grc_o_{suffix}")
    member = register_or_login(http, f"grc_m_{suffix}")
    offline = register_or_login(http, f"grc_f_{suffix}")
    if not check.ok(
        "accounts ready", bool(owner and member and offline),
        (owner, member, offline),
    ):
        return check.summary()

    st, body = http.post(
        "/api/group/create",
        {
            "name": "撤回验证群",
            "member_ids": [member["user_id"], offline["user_id"]],
        },
        headers=bearer(owner["token"]),
    )
    gid = int((body or {}).get("data", {}).get("group_id", 0) or 0)
    sid = f"group:{gid}"
    check.ok(
        "create group",
        st == 200 and bool(body and body.get("code") == 0) and gid > 0,
        body,
    )
    if gid <= 0:
        return check.summary()

    wo = Ws(args.comet_host, args.comet_port, owner["token"])
    wm = Ws(args.comet_host, args.comet_port, member["token"])
    time.sleep(0.4)

    # 1. 发送群消息
    secret = f"group-secret-{suffix}"
    ack = send_group(wo, gid, secret, f"grc-msg-{suffix}")
    seq1 = (
        int(str(ack.get("msg_id", "")).rsplit("-", 1)[-1])
        if ack and ack.get("type") == "ack"
        else 0
    )
    check.ok("owner sends group message", bool(ack and ack.get("type") == "ack"), ack)
    msgs, err = wm.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("msg_id") == (ack or {}).get("msg_id")
    )
    check.ok(
        "online member receives original group push",
        err is None and secret in json.dumps(msgs, ensure_ascii=False),
        (err, msgs),
    )
    # unread 只认已落盘水位，等 Persist 追上这条消息。
    deadline = time.time() + 5
    off_unread = unread(http, offline["token"], sid)
    while off_unread < 1 and time.time() < deadline:
        time.sleep(0.1)
        off_unread = unread(http, offline["token"], sid)
    check.ok("offline member unread = 1", off_unread == 1, off_unread)

    # 2. 群主撤回
    rc_id = f"grc-recall-{suffix}"
    msgs, err, rep = send_recall(wo, sid, seq1, rc_id)
    check.ok(
        "group recall ack has control seq",
        bool(rep and rep.get("type") == "ack" and rep.get("msg_id"))
        and int(str(rep["msg_id"]).rsplit("-", 1)[-1]) > seq1,
        (err, msgs),
    )
    recall_seq = (
        int(str(rep["msg_id"]).rsplit("-", 1)[-1])
        if rep and rep.get("msg_id")
        else 0
    )
    msgs, err = wm.recv_until(is_type("recall"), timeout=3)
    rf = next((o for o in msgs if is_type("recall")(o)), None)
    check.ok(
        "online member receives realtime group recall frame",
        err is None
        and rf is not None
        and rf.get("session_id") == sid
        and int(rf.get("recall_msg_seq", 0)) == seq1
        and int(rf.get("new_msg_seq", rf.get("control_msg_seq", 0))) == recall_seq,
        (err, msgs),
    )

    # 3. 历史 / sync：原文不可见 + recall 控制消息存在
    for who, tok in (
        ("owner", owner["token"]),
        ("member", member["token"]),
        ("offline", offline["token"]),
    ):
        hm = history(http, tok, sid)
        orig = find_msg(hm, seq1)
        rc = find_msg(hm, recall_seq)
        content = (rc or {}).get("content") or {}
        check.ok(
            f"{who} group history hides recalled original",
            secret not in json.dumps(hm, ensure_ascii=False)
            and (
                orig is None
                or bool(orig.get("recalled"))
                or orig.get("content") in ("", None)
            )
            and rc is not None
            and rc.get("msg_type") == "recall"
            and int(content.get("recall_msg_seq", content.get("msg_seq", 0)))
            == seq1,
            (orig, rc),
        )
        entry = sync_entry(http, tok, sid)
        sm = (entry or {}).get("messages") or []
        check.ok(
            f"{who} group sync hides recalled original",
            entry is not None
            and secret not in json.dumps(entry, ensure_ascii=False)
            and find_msg(sm, recall_seq) is not None,
            find_msg(sm, seq1),
        )

    # 4. 未读：离线成员原消息 1 条未读，撤回后不计未读（不应变成 2）
    off_unread = unread(http, offline["token"], sid)
    check.ok("recall keeps offline unread at 0", off_unread == 0, off_unread)
    check.ok("recall keeps member unread at 0", unread(http, member["token"], sid) == 0)

    # 5. 非作者撤回 -> 3002
    secret2 = f"not-yours-group-{suffix}"
    ack2 = send_group(wo, gid, secret2, f"grc-msg2-{suffix}")
    seq2 = int(str((ack2 or {}).get("msg_id", "0")).rsplit("-", 1)[-1] or 0)
    wm.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("msg_id") == (ack2 or {}).get("msg_id")
    )
    msgs, err, rep = send_recall(
        wm, sid, seq2, f"grc-denied-{suffix}"
    )
    check.ok(
        "group recall others' message -> 3002",
        bool(rep and rep.get("type") == "error" and int(rep.get("code", 0)) == 3002),
        (err, msgs),
    )

    # 6. 被移出群成员撤回 -> 5001
    secret3 = f"removed-author-{suffix}"
    ack3 = send_group(wm, gid, secret3, f"grc-msg3-{suffix}")
    seq3 = int(str((ack3 or {}).get("msg_id", "0")).rsplit("-", 1)[-1] or 0)
    wo.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("msg_id") == (ack3 or {}).get("msg_id")
    )
    st, rm = http.post(
        "/api/group/remove_member",
        {"group_id": gid, "user_id": member["user_id"]},
        headers=bearer(owner["token"]),
    )
    check.ok("owner removes member", st == 200 and (rm or {}).get("code") == 0, rm)
    msgs, err, rep = send_recall(
        wm, sid, seq3, f"grc-removed-{suffix}"
    )
    check.ok(
        "removed member recall -> 5001",
        bool(rep and rep.get("type") == "error" and int(rep.get("code", 0)) == 5001),
        (err, msgs),
    )

    wo.close()
    wm.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
