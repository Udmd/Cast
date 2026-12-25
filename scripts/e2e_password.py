#!/usr/bin/env python3
"""密码存储升级端到端验证（仅标准库 + 系统 mysql 客户端）。

覆盖：
  1. 注册后库中 password_algo / password_iterations / password_salt / password_hash
     四列分别存储算法、统一迭代次数、每用户唯一随机盐、派生哈希；
  2. 旧 32 位 hex 用户登录成功后就地升级为四列格式（懒迁移），再次登录仍通过；
  3. 迭代次数调高后，登录成功时自动升级到当前配置的迭代次数；
  4. 不存在账号与错误密码返回完全相同的 401 + 提示，并输出耗时分布统计；
  5. 管理员账号已入库（admin），正常登录并写入 Redis admin:<uid> 标记。

用法：
  python3 scripts/e2e_password.py --mysql-password admin123
"""
from __future__ import annotations

import argparse
import hashlib
import os
import random
import re
import statistics
import subprocess
import sys
import time

from zvclient import Check, Http, bearer, MD5_123456, redis_cmd

PBKDF2_RE = re.compile(
    r"^pbkdf2_sha(?:256|512)\$(\d+)\$([0-9a-f]{32})\$([0-9a-f]{64,128})$"
)
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
HEX32_RE = re.compile(r"^[0-9a-f]{32}$")


class Mysql:
    def __init__(self, args: argparse.Namespace) -> None:
        self.base = [
            args.mysql_bin,
            f"--host={args.mysql_host}",
            f"--port={args.mysql_port}",
            f"--user={args.mysql_user}",
            "--batch",
            "--skip-column-names",
            args.mysql_db,
        ]
        self.password = args.mysql_password

    def run(self, sql: str) -> str:
        env = os.environ.copy()
        if self.password:
            env["MYSQL_PWD"] = self.password
        proc = subprocess.run(
            self.base + ["-e", sql], capture_output=True, text=True, env=env
        )
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or "mysql failed")
        return proc.stdout


def sql_quote(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def password_fields(db: Mysql, account: str) -> dict:
    out = db.run(
        "SELECT password_algo, password_iterations, password_salt, password_hash "
        f"FROM user WHERE account={sql_quote(account)} LIMIT 1"
    ).strip()
    if not out:
        return {"algo": "", "iterations": 0, "salt": "", "hash": ""}
    parts = out.split("\t")
    while len(parts) < 4:
        parts.append("")
    return {
        "algo": parts[0],
        "iterations": int(parts[1]) if parts[1].isdigit() else 0,
        "salt": parts[2],
        "hash": parts[3],
    }


def post_login(http: Http, account: str, password: str):
    start = time.perf_counter()
    st, body = http.post(
        "/api/login", {"account": account, "password": password}
    )
    return st, body, (time.perf_counter() - start) * 1000.0


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((len(ordered) - 1) * p)))
    return ordered[idx]



def clear_login_guards(args: argparse.Namespace) -> None:
    """清除登录失败计数/锁定（测试用；避免 IP 维度的连续失败锁定干扰计时采样）。"""
    try:
        keys = redis_cmd(
            args.redis_host, args.redis_port, args.redis_db, "KEYS", "login:*"
        )
    except Exception:
        return
    for key in keys or []:
        try:
            redis_cmd(
                args.redis_host, args.redis_port, args.redis_db, "DEL", key
            )
        except Exception:
            pass


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--mysql-host", default="127.0.0.1")
    p.add_argument("--mysql-port", type=int, default=3306)
    p.add_argument("--mysql-user", default="root")
    p.add_argument(
        "--mysql-password", default=os.environ.get("MYSQL_PASSWORD", "admin123")
    )
    p.add_argument("--mysql-db", default="zvcast")
    p.add_argument("--mysql-bin", default="mysql")
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--iterations", type=int, default=100000)
    p.add_argument("--timing-samples", type=int, default=25)
    p.add_argument("--admin-account", default="admin")
    p.add_argument("--admin-password", default="123456")
    p.add_argument("--no-web", action="store_true")
    args = p.parse_args()

    check = Check()
    http = Http(args.logic_host, args.logic_port, 10.0)
    db = Mysql(args)
    suffix = int(time.time() * 1000)

    # ---- 1. 注册写入 PBKDF2 ----
    account = f"pw_{suffix}"
    st, body = http.post(
        "/api/register",
        {"account": account, "password": MD5_123456, "name": "PW"},
    )
    check.ok("register ok", st == 200 and (body or {}).get("code") == 0, body)
    fields = password_fields(db, account)
    alice_fields = password_fields(db, "alice")
    check.ok(
        "registered password stored in separate algo/iter/salt/hash columns",
        fields["algo"] == "pbkdf2_sha256"
        and fields["iterations"] == args.iterations
        and HEX32_RE.match(fields["salt"]) is not None
        and HEX64_RE.match(fields["hash"]) is not None
        and "$" not in fields["hash"],
        fields,
    )
    check.ok(
        "each account has a unique random salt",
        bool(fields["salt"])
        and bool(alice_fields["salt"])
        and fields["salt"] != alice_fields["salt"],
        (fields["salt"], alice_fields["salt"]),
    )
    st, body = http.post(
        "/api/login", {"account": account, "password": MD5_123456}
    )
    check.ok("new user login ok", st == 200 and (body or {}).get("code") == 0, body)

    # ---- 2. 旧 32 位 hex 账号登录懒迁移 ----
    legacy_account = f"legacy_{suffix}"
    db.run(
        "INSERT INTO user(account, name, password_hash) VALUES "
        f"({sql_quote(legacy_account)}, 'Legacy', {sql_quote(MD5_123456)})"
    )
    check.ok(
        "legacy row seeded",
        password_fields(db, legacy_account)["hash"] == MD5_123456
        and password_fields(db, legacy_account)["salt"] == "",
        password_fields(db, legacy_account),
    )
    st, body, _ = post_login(http, legacy_account, MD5_123456)
    check.ok("legacy user login ok", st == 200 and (body or {}).get("code") == 0, body)
    migrated = password_fields(db, legacy_account)
    check.ok(
        "legacy row upgraded to separate columns after login",
        migrated["algo"] == "pbkdf2_sha256"
        and migrated["iterations"] == args.iterations
        and HEX32_RE.match(migrated["salt"]) is not None
        and HEX64_RE.match(migrated["hash"]) is not None,
        migrated,
    )
    st, body, _ = post_login(http, legacy_account, MD5_123456)
    check.ok("migrated user login still ok", st == 200 and (body or {}).get("code") == 0, body)
    st, body, _ = post_login(http, legacy_account, "0" * 32)
    check.ok("migrated user wrong password -> 401", st == 401, body)

    # ---- 3. 低迭代次数哈希登录后升级 ----
    low_iter = max(1, args.iterations // 100)
    salt = bytes(random.getrandbits(8) for _ in range(16))
    dk = hashlib.pbkdf2_hmac(
        "sha256", MD5_123456.encode(), salt, low_iter, dklen=32
    )
    db.run(
        "UPDATE user SET password_algo='pbkdf2_sha256', "
        f"password_iterations={low_iter}, "
        f"password_salt={sql_quote(salt.hex())}, "
        f"password_hash={sql_quote(dk.hex())} "
        f"WHERE account={sql_quote(account)}"
    )
    check.ok(
        "lower-iteration fields seeded",
        password_fields(db, account)["iterations"] == low_iter,
        password_fields(db, account),
    )
    st, body, _ = post_login(http, account, MD5_123456)
    check.ok("lower-iteration login ok", st == 200 and (body or {}).get("code") == 0, body)
    upgraded = password_fields(db, account)
    check.ok(
        "lower-iteration hash upgraded on login",
        upgraded["iterations"] == args.iterations
        and HEX64_RE.match(upgraded["hash"]) is not None
        and upgraded["salt"] != salt.hex(),
        upgraded,
    )

    # ---- 4. 不存在账号 vs 错误密码：同码同提示 + 耗时分布 ----
    wrong_times: list[float] = []
    unknown_times: list[float] = []
    wrong_resp = None
    unknown_resp = None
    clear_login_guards(args)
    for i in range(args.timing_samples):
        order = [("wrong", account, "0" * 32), ("unknown", f"missing_{suffix}_{i}", MD5_123456)]
        random.shuffle(order)
        for kind, acc, pwd in order:
            st, body, ms = post_login(http, acc, pwd)
            if kind == "wrong":
                wrong_resp = (st, body)
                if i >= 2:
                    wrong_times.append(ms)
            else:
                unknown_resp = (st, body)
                if i >= 2:
                    unknown_times.append(ms)
        # 登录防爆破默认 5 次失败锁定；测试计时需要继续打真实 PBKDF2 路径，
        # 因此每对采样后清掉失败计数（不影响被测请求本身的耗时）。
        clear_login_guards(args)
    check.ok(
        "wrong password and unknown account share code + message",
        wrong_resp is not None
        and unknown_resp is not None
        and wrong_resp[0] == 401
        and unknown_resp[0] == 401
        and wrong_resp[1].get("code") == unknown_resp[1].get("code")
        and wrong_resp[1].get("message") == unknown_resp[1].get("message"),
        (wrong_resp, unknown_resp),
    )

    def stats_line(name: str, samples: list[float]) -> None:
        if not samples:
            return
        print(
            f"TIMING {name}: n={len(samples)} "
            f"mean={statistics.mean(samples):.1f}ms "
            f"median={statistics.median(samples):.1f}ms "
            f"p95={percentile(samples, 0.95):.1f}ms "
            f"min={min(samples):.1f}ms max={max(samples):.1f}ms"
        )

    stats_line("wrong_password", wrong_times)
    stats_line("unknown_account", unknown_times)
    if wrong_times and unknown_times:
        median_wrong = statistics.median(wrong_times)
        median_unknown = statistics.median(unknown_times)
        diff = abs(median_wrong - median_unknown)
        ratio = max(median_wrong, median_unknown) / max(
            0.001, min(median_wrong, median_unknown)
        )
        print(
            f"TIMING diff_median={diff:.1f}ms ratio={ratio:.2f} "
            f"(same PBKDF2 work for both paths)"
        )
        check.ok(
            "timing distributions are close (median diff <= 25ms or ratio <= 1.5)",
            diff <= 25.0 or ratio <= 1.5,
            (median_wrong, median_unknown),
        )

    # ---- 5. 管理员入库并登录 ----
    clear_login_guards(args)
    admin_fields = password_fields(db, args.admin_account)
    check.ok(
        "admin account exists with separate algo/iter/salt/hash columns",
        admin_fields["algo"] == "pbkdf2_sha256"
        and admin_fields["iterations"] == args.iterations
        and HEX32_RE.match(admin_fields["salt"]) is not None
        and HEX64_RE.match(admin_fields["hash"]) is not None,
        admin_fields,
    )
    st, body = http.post(
        "/api/login",
        {"account": args.admin_account, "password": hashlib.md5(b"123456").hexdigest()},
    )
    admin_data = (body or {}).get("data") or {}
    check.ok(
        "admin login ok",
        st == 200 and (body or {}).get("code") == 0 and admin_data.get("token"),
        body,
    )
    if admin_data.get("user_id"):
        # 登录时管理员标记写入 Redis admin:<uid>，管理端接口可直接验证。
        st_chat, chat_resp = http.post(
            "/api/admin/chatroom/create",
            {"name": f"admin-check-{suffix}"},
            headers=bearer(admin_data["token"]),
        )
        room_id = int(((chat_resp or {}).get("data") or {}).get("room_id", 0) or 0)
        check.ok(
            "admin login grants admin privileges (admin endpoint 200)",
            st_chat == 200 and (chat_resp or {}).get("code") == 0,
            chat_resp,
        )
        if room_id > 0:
            db.run(f"DELETE FROM room_member WHERE room_id={room_id}")
            db.run(f"DELETE FROM room WHERE id={room_id}")

    # 清理测试账号
    db.run(
        f"DELETE FROM user WHERE account IN "
        f"({sql_quote(account)}, {sql_quote(legacy_account)})"
    )

    remaining = int(
        db.run(
            "SELECT COUNT(*) FROM user WHERE "
            "password_salt = '' OR password_algo = '' OR "
            "password_iterations <= 0 OR password_hash LIKE '%$%' OR "
            "password_hash REGEXP '^[0-9a-fA-F]{32}$'"
        ).strip()
    )
    check.ok(
        "no legacy/combined password rows remain in DB",
        remaining == 0,
        f"remaining={remaining}",
    )
    return check.summary()


if __name__ == "__main__":
    sys.exit(main())
