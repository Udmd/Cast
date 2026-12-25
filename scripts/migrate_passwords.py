#!/usr/bin/env python3
"""口令哈希迁移脚本。

目标表结构：user.password_algo / password_iterations / password_salt / password_hash
四个字段分列存储：

- password_algo：算法标识（pbkdf2_sha256 / pbkdf2_sha512）
- password_iterations：统一迭代次数
- password_salt：每用户唯一的 16 字节随机盐（32 位 hex）
- password_hash：派生哈希（hex，sha256=64 位 / sha512=128 位）

迁移动作：
  1. 自动补齐缺失的三列（兼容旧库）；
  2. 旧的 `algo$iter$salt$hash` 组合串拆成四列（无需重新哈希）；
  3. 旧 32 位 MD5 行以旧 MD5 作为输入口令重新慢哈希，写入四列；
  4. 已是四列格式但算法/迭代次数旧于当前目标的行无法离线重算，留待登录懒升级；
  5. 默认确保管理员账号 `admin` 入库（可用 --admin-password 指定）。
仅依赖 Python 标准库与系统 `mysql` 客户端；--dry-run 只统计不改库。
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import secrets
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor

LEGACY_RE = re.compile(r"^[0-9a-fA-F]{32}$")
HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
ALGORITHMS = {"pbkdf2_sha256": 64, "pbkdf2_sha512": 128}


def sql_quote(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def valid_fields(algo: str, iterations: int, salt: str, hashed: str) -> bool:
    expected = ALGORITHMS.get(algo)
    if expected is None:
        return False
    if iterations <= 0:
        return False
    if len(salt) != 32 or not HEX_RE.match(salt):
        return False
    if len(hashed) != expected or not HEX_RE.match(hashed):
        return False
    return True


def split_combined(encoded: str):
    parts = encoded.split("$")
    if len(parts) != 4:
        return None
    algo, iter_text, salt, hashed = parts
    if not iter_text.isdigit():
        return None
    iterations = int(iter_text)
    if not valid_fields(algo, iterations, salt, hashed):
        return None
    return (algo, iterations, salt.lower(), hashed.lower())


def pbkdf2_md5_fields(
    md5_hex: str, iterations: int, algorithm: str = "pbkdf2_sha256"
) -> tuple[str, int, str, str]:
    digest = "sha512" if algorithm.endswith("512") else "sha256"
    dklen = 64 if digest == "sha512" else 32
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac(
        digest, md5_hex.encode("ascii"), salt, iterations, dklen=dklen
    )
    return (algorithm, iterations, salt.hex(), dk.hex())


def md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def _migrate_one(
    item: tuple[int, str, str, int, str]
) -> tuple[int, str, int, str, str]:
    user_id, legacy_hex, _account, iterations, algorithm = item
    algo, it, salt, hashed = pbkdf2_md5_fields(legacy_hex, iterations, algorithm)
    return (user_id, algo, it, salt, hashed)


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
            self.base + ["-e", sql],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip() or "mysql command failed")
        return proc.stdout


def ensure_columns(mysql: Mysql, dry_run: bool) -> None:
    have = mysql.run("SHOW COLUMNS FROM user LIKE 'password_salt'").strip()
    if have:
        return
    print("adding user password_algo / password_iterations / password_salt columns")
    if dry_run:
        return
    mysql.run(
        "ALTER TABLE user "
        "ADD COLUMN password_algo VARCHAR(32) NOT NULL DEFAULT 'pbkdf2_sha256' AFTER name, "
        "ADD COLUMN password_iterations INT NOT NULL DEFAULT 100000 AFTER password_algo, "
        "ADD COLUMN password_salt VARCHAR(64) NOT NULL DEFAULT '' AFTER password_iterations"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mysql-host", default="127.0.0.1")
    parser.add_argument("--mysql-port", type=int, default=3306)
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument(
        "--mysql-password", default=os.environ.get("MYSQL_PASSWORD", "")
    )
    parser.add_argument("--mysql-db", default="zvcast")
    parser.add_argument("--mysql-bin", default="mysql")
    parser.add_argument("--iterations", type=int, default=100000)
    parser.add_argument(
        "--algorithm",
        choices=list(ALGORITHMS.keys()),
        default="pbkdf2_sha256",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--skip-admin", action="store_true")
    parser.add_argument("--admin-account", default="admin")
    parser.add_argument("--admin-name", default="Admin")
    parser.add_argument("--admin-password", default="123456")
    args = parser.parse_args()

    if args.iterations <= 0:
        print("iterations must be positive", file=sys.stderr)
        return 2

    mysql = Mysql(args)
    try:
        ensure_columns(mysql, args.dry_run)
        rows_text = mysql.run(
            "SELECT id, account, password_algo, password_iterations, "
            "password_salt, password_hash FROM user ORDER BY id"
        )
    except RuntimeError as exc:
        print(f"query user failed: {exc}", file=sys.stderr)
        return 1

    rows: list[tuple[int, str, str, int, str, str]] = []
    for line in rows_text.splitlines():
        parts = line.split("\t")
        if len(parts) < 6:
            continue
        rows.append(
            (
                int(parts[0]),
                parts[1],
                parts[2],
                int(parts[3]) if parts[3].lstrip("-").isdigit() else 0,
                parts[4],
                parts[5],
            )
        )

    stats = {
        "total": len(rows),
        "pbkdf2_current": 0,
        "pbkdf2_login_upgrade": 0,
        "combined_to_split": 0,
        "legacy_to_migrate": 0,
        "other": 0,
    }
    updates: list[tuple[int, str, int, str, str]] = []  # id, algo, iter, salt, hash
    legacy_rows: list[tuple[int, str, str]] = []
    accounts: set[str] = set()
    for user_id, account, algo, iterations, salt, hashed in rows:
        accounts.add(account.lower())
        if salt:
            if valid_fields(algo, iterations, salt, hashed):
                if algo == args.algorithm and iterations >= args.iterations:
                    stats["pbkdf2_current"] += 1
                else:
                    stats["pbkdf2_login_upgrade"] += 1
            else:
                stats["other"] += 1
            continue
        if "$" in hashed:
            parsed = split_combined(hashed)
            if parsed:
                p_algo, p_iter, p_salt, p_hash = parsed
                updates.append((user_id, p_algo, p_iter, p_salt, p_hash))
                stats["combined_to_split"] += 1
            else:
                stats["other"] += 1
        elif LEGACY_RE.match(hashed):
            legacy_rows.append((user_id, hashed.lower(), account))
            stats["legacy_to_migrate"] += 1
        else:
            stats["other"] += 1

    if legacy_rows:
        jobs = [
            (row[0], row[1], row[2], args.iterations, args.algorithm)
            for row in legacy_rows
        ]
        with ProcessPoolExecutor(max_workers=max(1, args.jobs)) as pool:
            updates.extend(pool.map(_migrate_one, jobs, chunksize=32))

    print(f"user rows: {stats['total']}")
    print(f"  target algorithm: {args.algorithm}")
    print(f"  current ({args.algorithm}, >= {args.iterations} iter): {stats['pbkdf2_current']}")
    print(f"  stored old algo/iter (login lazy upgrade): {stats['pbkdf2_login_upgrade']}")
    print(f"  combined algo$iter$salt$hash to split: {stats['combined_to_split']}")
    print(f"  legacy 32-hex to hash: {stats['legacy_to_migrate']}")
    print(f"  other/malformed (left untouched): {stats['other']}")

    admin_missing = (not args.skip_admin) and (
        args.admin_account.lower() not in accounts
    )

    if args.dry_run:
        print(f"dry-run: would update {len(updates)} rows")
        if admin_missing:
            print(f"dry-run: would insert admin account '{args.admin_account}'")
        return 0

    try:
        if updates:
            batch_size = 200
            for offset in range(0, len(updates), batch_size):
                statements = []
                for user_id, algo, iterations, salt, hashed in updates[offset:offset + batch_size]:
                    statements.append(
                        "UPDATE user SET "
                        f"password_algo={sql_quote(algo)}, "
                        f"password_iterations={iterations}, "
                        f"password_salt={sql_quote(salt)}, "
                        f"password_hash={sql_quote(hashed)} "
                        f"WHERE id={user_id};"
                    )
                mysql.run("\n".join(statements))
            print(f"updated {len(updates)} rows")
        if admin_missing:
            algo, iterations, salt, hashed = pbkdf2_md5_fields(
                md5_hex(args.admin_password), args.iterations, args.algorithm
            )
            mysql.run(
                "INSERT IGNORE INTO user(account, name, password_algo, "
                "password_iterations, password_salt, password_hash) VALUES "
                f"({sql_quote(args.admin_account)}, {sql_quote(args.admin_name)}, "
                f"{sql_quote(algo)}, {iterations}, {sql_quote(salt)}, "
                f"{sql_quote(hashed)});"
            )
            print(
                f"inserted admin account '{args.admin_account}' "
                f"(password default: {args.admin_password})"
            )
        elif not args.skip_admin:
            print(f"admin account '{args.admin_account}' already exists")
    except RuntimeError as exc:
        print(f"migration failed: {exc}", file=sys.stderr)
        return 1

    try:
        remaining = int(
            mysql.run(
                "SELECT COUNT(*) FROM user WHERE "
                "password_salt = '' OR password_algo = '' OR "
                "password_iterations <= 0 OR password_hash LIKE '%$%' OR "
                "password_hash REGEXP '^[0-9a-fA-F]{32}$'"
            ).strip()
        )
        total = int(mysql.run("SELECT COUNT(*) FROM user").strip())
    except (RuntimeError, ValueError) as exc:
        print(f"verify query failed: {exc}", file=sys.stderr)
        return 1

    print(
        f"verify: remaining incomplete/legacy rows = {remaining} "
        f"(total users={total})"
    )
    if remaining > 0:
        print("legacy/incomplete password rows still present", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
