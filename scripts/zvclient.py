#!/usr/bin/env python3
"""ZVCast 测试共用的最小客户端（仅标准库）：HTTP、WebSocket、断言计数。

scripts/e2e_smoke.py 和 scripts/gaps/*.py 都从这里 import。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import struct
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Optional
from urllib.parse import quote

MD5_123456 = hashlib.md5(b"123456").hexdigest()

class Check:
    def __init__(self) -> None:
        self.rows: list[tuple[str, bool, str]] = []

    def ok(self, name: str, passed: bool, detail: Any = "") -> bool:
        text = "" if detail == "" else str(detail)
        if len(text) > 220:
            text = text[:220]
        self.rows.append((name, passed, text))
        mark = "OK  " if passed else "FAIL"
        extra = f" :: {text}" if text else ""
        print(f"{mark} {name}{extra}")
        return passed

    def summary(self) -> int:
        fails = [r for r in self.rows if not r[1]]
        print(f"\n==== SUMMARY ====\n{len(self.rows) - len(fails)}/{len(self.rows)} passed")
        for name, _, detail in fails:
            print(f"FAIL {name} {detail}")
        return 1 if fails else 0


class Http:
    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.base = f"http://{host}:{port}"
        self.timeout = timeout

    def call(
        self,
        method: str,
        path: str,
        body: Optional[dict] = None,
        headers: Optional[dict] = None,
    ) -> tuple[int, Any]:
        data = None if body is None else json.dumps(body).encode()
        hdrs = {"Content-Type": "application/json"}
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(
            self.base + path, data=data, headers=hdrs, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode()
                return resp.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode()
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = None
            return e.code, parsed

    def get(self, path: str, **kw: Any) -> tuple[int, Any]:
        return self.call("GET", path, **kw)

    def post(self, path: str, body: Optional[dict] = None, **kw: Any) -> tuple[int, Any]:
        return self.call("POST", path, body, **kw)


def bearer(token: str) -> dict:
    return {"Authorization": "Bearer " + token}


def mask_frame(opcode: int, payload: bytes) -> bytes:
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    hdr = bytes([0x80 | opcode])
    n = len(payload)
    if n < 126:
        hdr += bytes([0x80 | n])
    elif n < 65536:
        hdr += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        hdr += bytes([0x80 | 127]) + struct.pack(">Q", n)
    return hdr + mask + masked


def decode_frames(buf: bytes) -> tuple[list[tuple[int, bytes]], bytes]:
    frames: list[tuple[int, bytes]] = []
    while True:
        if len(buf) < 2:
            return frames, buf
        opcode = buf[0] & 0x0F
        ln = buf[1] & 0x7F
        i = 2
        if ln == 126:
            if len(buf) < 4:
                return frames, buf
            ln = struct.unpack(">H", buf[2:4])[0]
            i = 4
        elif ln == 127:
            if len(buf) < 10:
                return frames, buf
            ln = struct.unpack(">Q", buf[2:10])[0]
            i = 10
        if len(buf) < i + ln:
            return frames, buf
        frames.append((opcode, buf[i : i + ln]))
        buf = buf[i + ln :]
        if opcode == 8:
            return frames, buf


class Ws:
    def __init__(self, host: str, port: int, token: str) -> None:
        q = f"token={quote(token, safe='')}"
        key = base64_key()
        req = (
            f"GET /ws?{q} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        self.s = socket.create_connection((host, port), timeout=5)
        self.s.sendall(req.encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.s.recv(4096)
            if not chunk:
                break
            buf += chunk
        header, _, rest = buf.partition(b"\r\n\r\n")
        self.status = header.split(b"\r\n", 1)[0].decode(errors="replace")
        self.buf = rest
        self.pending: list[tuple[int, bytes]] = []
        self.s.settimeout(2.5)

    def send_text(self, obj: dict) -> None:
        self.s.sendall(mask_frame(1, json.dumps(obj).encode()))

    def recv_until(
        self, pred: Callable[[Any], bool], timeout: float = 2.5
    ) -> tuple[list[Any], Optional[str]]:
        end = time.time() + timeout
        msgs: list[Any] = []
        while time.time() < end:
            if not self.pending:
                frames, self.buf = decode_frames(self.buf)
                self.pending = list(frames)
            while self.pending:
                op, payload = self.pending.pop(0)
                if op == 8:
                    code = struct.unpack(">H", payload[:2])[0] if len(payload) >= 2 else 0
                    reason = payload[2:].decode(errors="replace")
                    return msgs, f"close {code} {reason}"
                if op == 1:
                    try:
                        obj = json.loads(payload.decode())
                    except json.JSONDecodeError:
                        obj = payload.decode(errors="replace")
                    msgs.append(obj)
                    if pred(obj):
                        return msgs, None
            try:
                self.s.settimeout(max(0.05, end - time.time()))
                chunk = self.s.recv(4096)
                if not chunk:
                    return msgs, "eof"
                self.buf += chunk
            except socket.timeout:
                continue
        return msgs, "timeout"

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass



def base64_key() -> str:
    return base64.b64encode(os.urandom(16)).decode()


def login(http: Http, account: str, password_md5: str = MD5_123456) -> Optional[dict]:
    """成功返回 {"user_id", "token", "name"}，失败返回 None。"""
    _, body = http.post("/api/login", {"account": account, "password": password_md5})
    if body and body.get("code") == 0 and body.get("data"):
        return body["data"]
    return None


def single_session_id(a: int, b: int) -> str:
    lo, hi = sorted((int(a), int(b)))
    return f"single:{lo}:{hi}"


def history(http: Http, token: str, session_id: str, limit: int = 50) -> list[dict]:
    _, body = http.post(
        "/api/session/history",
        {"session_id": session_id, "anchor_seq": 0, "limit": limit},
        headers=bearer(token),
    )
    return ((body or {}).get("data") or {}).get("messages") or []


def is_type(t: str) -> Callable[[Any], bool]:
    return lambda o: isinstance(o, dict) and o.get("type") == t


def send_text_msg(ws: Ws, to_user_id: int, text: str, client_msg_id: str) -> None:
    ws.send_text(
        {
            "type": "single_chat",
            "to_user_id": to_user_id,
            "client_msg_id": client_msg_id,
            "content": {"text": text},
        }
    )


def register_or_login(http: Http, account: str) -> Optional[dict]:
    """测试专用账号：不存在就注册，存在就登录。"""
    _, body = http.post("/api/register", {"account": account, "password": MD5_123456})
    if body and body.get("code") == 0:
        return body["data"]
    return login(http, account)


def redis_cmd(host: str, port: int, db: int, *args: str) -> Any:
    """极简 RESP 客户端，只为测试脚本直接看 / 改 Redis，不依赖 redis-cli。"""
    def enc(parts: tuple[str, ...]) -> bytes:
        out = f"*{len(parts)}\r\n".encode()
        for p in parts:
            b = str(p).encode()
            out += f"${len(b)}\r\n".encode() + b + b"\r\n"
        return out

    with socket.create_connection((host, port), timeout=3) as s:
        f = s.makefile("rb")

        def read() -> Any:
            line = f.readline().rstrip(b"\r\n")
            kind, rest = line[:1], line[1:]
            if kind == b"+":
                return rest.decode()
            if kind == b"-":
                raise RuntimeError(rest.decode())
            if kind == b":":
                return int(rest)
            if kind == b"$":
                n = int(rest)
                if n < 0:
                    return None
                data = f.read(n + 2)[:-2]
                return data.decode(errors="replace")
            if kind == b"*":
                n = int(rest)
                return None if n < 0 else [read() for _ in range(n)]
            raise RuntimeError(f"bad RESP line {line!r}")

        if db:
            s.sendall(enc(("SELECT", str(db))))
            read()
        s.sendall(enc(tuple(str(a) for a in args)))
        return read()
