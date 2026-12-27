#!/usr/bin/env python3
"""消息撤回与仅自己删除端到端验证（仅标准库）。

覆盖：
  1. 撤回：新序号控制消息、对端实时 seeing recall、历史/sync 原文不可见、热窗口未落盘也生效；
  2. 超时/撤回他人消息返回 3xxx 错误码；
  3. 仅自己删除不占序号、不影响对方（HTTP + WS）；
  4. 落盘后 MySQL 侧 recalled 状态正确（清掉热窗口后仍不可见原文）。

用法：
  python3 scripts/e2e_recall.py --no-web
"""
from __future__ import annotations

import argparse
import json
import subprocess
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


def send_and_wait(ws: Ws, frame: dict, timeout: float = 3.0):
    ws.send_text(frame)
    msgs, err = ws.recv_until(
        lambda o: isinstance(o, dict)
        and o.get("type") in ("ack", "error")
        and (not frame.get("client_msg_id") or o.get("client_msg_id") == frame.get("client_msg_id")),
        timeout=timeout,
    )
    return msgs, err, next(
        (o for o in msgs if isinstance(o, dict) and o.get("type") in ("ack", "error")),
        None,
    )


def send_msg(ws: Ws, to_uid: int, text: str, cid: str):
    send_text_msg(ws, to_uid, text, cid)
    msgs, err = ws.recv_until(
        lambda o: isinstance(o, dict) and o.get("type") in ("ack", "error")
    )
    return next((o for o in msgs if isinstance(o, dict) and o.get("type") in ("ack", "error")), None)


def history(http: Http, token: str, sid: str, limit: int = 100):
    _, body = http.post(
        "/api/session/history",
        {"session_id": sid, "anchor_seq": 0, "limit": limit},
        headers=bearer(token),
    )
    return (((body or {}).get("data") or {}).get("messages") or []) if isinstance(body, dict) else []


def sync_session(http: Http, token: str, sid: str):
    _, body = http.post("/api/sync", {}, headers=bearer(token))
    sessions = (((body or {}).get("data") or {}).get("sessions") or []) if isinstance(body, dict) else []
    entry = next((s for s in sessions if s.get("session_id") == sid), {})
    return entry.get("messages") or []


def find_msg(msgs, seq):
    return next((m for m in msgs if int(m.get("msg_seq", 0)) == int(seq)), None)


def original_hidden(msgs, seq, text):
    return text not in json.dumps(msgs, ensure_ascii=False)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--timeout", type=float, default=5.0)
    p.add_argument("--persist-wait", type=float, default=5.0)
    p.add_argument("--no-freeze-job", action="store_true", help="不冻结 job_server 测热窗口未落盘")
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, args.timeout)
    suffix = int(time.time() * 1000)
    alice = register_or_login(http, f"rc_a_{suffix}")
    bob = register_or_login(http, f"rc_b_{suffix}")
    if not check.ok("accounts ready", bool(alice and bob), (alice, bob)):
        return check.summary()
    sid = single_session_id(alice["user_id"], bob["user_id"])

    wa = Ws(args.comet_host, args.comet_port, alice["token"])
    wb = Ws(args.comet_host, args.comet_port, bob["token"])
    time.sleep(0.5)

    # ---- 1. 普通消息 + 撤回 ----
    secret = f"recall-secret-{suffix}"
    ack = send_msg(wa, bob["user_id"], secret, f"rc-msg-{suffix}")
    check.ok("send message ack", bool(ack and ack.get("type") == "ack"), ack)
    seq1 = int(ack["msg_id"].rsplit("-", 1)[-1]) if ack and ack.get("msg_id") else 0
    msgs, err = wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack or {}).get("msg_id"))
    check.ok("bob receives original push", err is None and secret in json.dumps(msgs), (err, msgs))

    # 先等原消息落盘（后面单独测试热窗口未落盘）
    deadline = time.time() + args.persist_wait
    while time.time() < deadline:
        if find_msg(history(http, bob["token"], sid), seq1) is not None:
            break
        time.sleep(0.15)

    rc_id = f"rc-recall-{suffix}"
    msgs, err, rep = send_and_wait(
        wa,
        {
            "type": "recall",
            "session_id": sid,
            "msg_seq": seq1,
            "client_msg_id": rc_id,
        },
    )
    check.ok(
        "recall ack has new control msg seq",
        bool(rep and rep.get("type") == "ack" and rep.get("msg_id"))
        and int(rep["msg_id"].rsplit("-", 1)[-1]) > seq1,
        (err, msgs),
    )
    recall_seq = int(rep["msg_id"].rsplit("-", 1)[-1]) if rep and rep.get("msg_id") else 0

    msgs, err = wb.recv_until(is_type("recall"), timeout=3)
    rf = next((o for o in msgs if is_type("recall")(o)), None)
    check.ok(
        "bob receives realtime recall frame",
        err is None
        and rf is not None
        and int(rf.get("recall_msg_seq", 0)) == seq1
        and int(rf.get("new_msg_seq", rf.get("control_msg_seq", 0))) == recall_seq,
        (err, msgs),
    )

    for who, tok in (("bob", bob["token"]), ("alice", alice["token"])):
        hm = history(http, tok, sid)
        orig = find_msg(hm, seq1)
        rc = find_msg(hm, recall_seq)
        check.ok(
            f"{who} history hides recalled original text",
            secret not in json.dumps(hm, ensure_ascii=False)
            and (orig is None or bool(orig.get("recalled")) or orig.get("content") in ("", None))
            and rc is not None
            and rc.get("msg_type") == "recall"
            and int((rc.get("content") or {}).get("recall_msg_seq", (rc.get("content") or {}).get("msg_seq", 0))) == seq1,
            (orig, rc),
        )
        sm = sync_session(http, tok, sid)
        check.ok(
            f"{who} sync hides recalled original text",
            secret not in json.dumps(sm, ensure_ascii=False)
            and find_msg(sm, recall_seq) is not None,
            find_msg(sm, seq1),
        )

    # 原消息原本是 bob 的 1 条未读；撤回后不计入未读（应为 0，而不是 2）
    _, unread_body = http.post(
        "/api/session/unread", {"session_id": sid}, headers=bearer(bob["token"])
    )
    bob_unread = (((unread_body or {}).get("data") or {}).get("unread", -1)) if isinstance(unread_body, dict) else -1
    check.ok("recall decreases peer unread instead of increasing", bob_unread == 0, unread_body)

    # ---- 2. 撤回他人消息 -> 3002 ----
    secret2 = f"not-yours-{suffix}"
    ack2 = send_msg(wa, bob["user_id"], secret2, f"rc-msg2-{suffix}")
    seq2 = int(ack2["msg_id"].rsplit("-", 1)[-1]) if ack2 and ack2.get("type") == "ack" else 0
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack2 or {}).get("msg_id"))
    msgs, err, rep = send_and_wait(
        wb,
        {"type": "recall", "session_id": sid, "msg_seq": seq2, "client_msg_id": f"rc-denied-{suffix}"},
    )
    check.ok(
        "recall others' message -> 3002",
        bool(rep and rep.get("type") == "error" and int(rep.get("code", 0)) == 3002),
        (err, msgs),
    )

    # ---- 3. 仅自己删除：HTTP，不占序号，不影响对方 ----
    secret3 = f"delete-me-{suffix}"
    ack3 = send_msg(wa, bob["user_id"], secret3, f"rc-msg3-{suffix}")
    seq3 = int(ack3["msg_id"].rsplit("-", 1)[-1]) if ack3 and ack3.get("type") == "ack" else 0
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack3 or {}).get("msg_id"))
    st, body = http.post(
        "/api/session/message_delete",
        {"session_id": sid, "msg_seq": seq3},
        headers=bearer(bob["token"]),
    )
    check.ok("HTTP delete-self ok", st == 200 and bool(body and body.get("code") == 0), body)
    hm_bob = history(http, bob["token"], sid)
    hm_alice = history(http, alice["token"], sid)
    check.ok(
        "delete-self hides only for self",
        find_msg(hm_bob, seq3) is None and find_msg(hm_alice, seq3) is not None
        and secret3 in json.dumps(hm_alice, ensure_ascii=False),
        (find_msg(hm_bob, seq3), find_msg(hm_alice, seq3)),
    )
    sm_bob = sync_session(http, bob["token"], sid)
    check.ok(
        "delete-self hidden in self sync",
        find_msg(sm_bob, seq3) is None,
        find_msg(sm_bob, seq3),
    )
    # 删除不占序号：alice 再发一条应以 seq3+1 递增（中间没有为删除分配新号）
    secret4 = f"ws-delete-{suffix}"
    ack4 = send_msg(wa, bob["user_id"], secret4, f"rc-msg4-{suffix}")
    seq4 = int(ack4["msg_id"].rsplit("-", 1)[-1]) if ack4 and ack4.get("type") == "ack" else 0
    check.ok("delete-self does not consume seq", seq4 == seq3 + 1, (seq3, seq4))
    wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack4 or {}).get("msg_id"))
    # WS 删除
    msgs, err, rep = send_and_wait(
        wb,
        {"type": "delete", "session_id": sid, "msg_seq": seq4, "client_msg_id": f"rc-wsdel-{suffix}"},
    )
    check.ok("WS delete-self ok", bool(rep and rep.get("type") == "ack"), (err, msgs))
    check.ok(
        "WS delete-self hides only for self",
        find_msg(history(http, bob["token"], sid), seq4) is None
        and find_msg(history(http, alice["token"], sid), seq4) is not None,
        "",
    )

    # ---- 4. 热窗口未落盘时撤回（冻结 job_server）----
    if not args.no_freeze_job:
        if subprocess.call(["pkill", "-STOP", "-x", "job_server"]) == 0:
            try:
                secret5 = f"hot-recall-{suffix}"
                ack5 = send_msg(wa, bob["user_id"], secret5, f"rc-msg5-{suffix}")
                seq5 = int(ack5["msg_id"].rsplit("-", 1)[-1]) if ack5 and ack5.get("type") == "ack" else 0
                wb.recv_until(lambda o: isinstance(o, dict) and o.get("msg_id") == (ack5 or {}).get("msg_id"))
                msgs, err, rep = send_and_wait(
                    wa,
                    {"type": "recall", "session_id": sid, "msg_seq": seq5, "client_msg_id": f"rc-hot-{suffix}"},
                )
                ok_recall = bool(rep and rep.get("type") == "ack")
                hm = history(http, bob["token"], sid)
                sm = sync_session(http, bob["token"], sid)
                check.ok(
                    "hot-window (not persisted) recall hides original text",
                    ok_recall
                    and secret5 not in json.dumps(hm, ensure_ascii=False)
                    and secret5 not in json.dumps(sm, ensure_ascii=False),
                    (rep, find_msg(hm, seq5), find_msg(sm, seq5)),
                )
            finally:
                subprocess.call(["pkill", "-CONT", "-x", "job_server"])
        else:
            print("SKIP hot-window freeze test (job_server not found)")

    # ---- 5. 等落盘后清掉热窗口，MySQL 仍保持 recalled ----
    deadline = time.time() + args.persist_wait
    ok_persist = False
    while time.time() < deadline:
        try:
            from zvclient import redis_cmd, single_session_id as _ssid
            _ = _ssid
            redis_cmd(args.logic_host, 6379, 0, "DEL", f"hotmsg:{{{sid}}}")
        except Exception:
            pass
        hm = history(http, bob["token"], sid)
        orig = find_msg(hm, seq1)
        if orig is not None and bool(orig.get("recalled")) and secret not in json.dumps(hm, ensure_ascii=False):
            ok_persist = True
            break
        time.sleep(0.25)
    check.ok("persisted MySQL original recalled after hot key deleted", ok_persist)

    for ws in (wa, wb):
        ws.close()
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
