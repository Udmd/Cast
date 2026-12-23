#!/usr/bin/env python3
"""口令哈希迁移：旧 32 位 MD5 → PBKDF2-HMAC-SHA256，并确保管理员账号入库。

- 旧行（32 位 hex）就地替换为 `pbkdf2_sha256$iter$salt_hex$hash_hex`：
  以旧 MD5 值作为 PBKDF2 输入口令，客户端仍提交 MD5，无需用户改密。
- 已是 PBKDF2 但迭代次数低于目标的旧行无法离线重算（不知道输入口令），
  保留给登录成功时的懒升级。
- 默认确保 `admin` 账号存在（密码默认 123456，可用 --admin-password 指定）。
- 仅依赖 Python 标准库与系统 `mysql` 客户端；可用 --dry-run 只统计不改库。

用法：
  python3 scripts/migrate_passwords.py --mysql-password admin123
  python3 scripts/migrate_passwords.py --mysql-password admin123 --dry-run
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
PBKDF2_RE = re.compile(
    r"^pbkdf2_sha256\$(\d+)\$([0-9a-fA-F]{32})\$([0-9a-fA-F]{64})$"
)


def sql_quote(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def pbkdf2_md5_password(md5_hex: str, iterations: int) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac(
        "sha256", md5_hex.encode("ascii"), salt, iterations, dklen=32
    )
    return f"pbkdf2_sha256${iterations}${salt.hex()}${dk.hex()}"


def md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def _migrate_one(item: tuple[int, str, str, int]) -> tuple[int, str, str]:
    user_id, legacy_hex, account, iterations = item
    return (user_id, pbkdf2_md5_password(legacy_hex, iterations), account)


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
        rows_text = mysql.run(
            "SELECT id, account, password_hash FROM user ORDER BY id"
        )
    except RuntimeError as exc:
        print(f"query user failed: {exc}", file=sys.stderr)
        return 1

    rows: list[tuple[int, str, str]] = []
    for line in rows_text.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        rows.append((int(parts[0]), parts[1], parts[2]))

    stats = {
        "total": len(rows),
        "pbkdf2_current": 0,
        "pbkdf2_old_iter": 0,
        "legacy_to_migrate": 0,
        "other": 0,
        "migrated": 0,
    }
    legacy_rows: list[tuple[int, str, str]] = []
    accounts: set[str] = set()
    for user_id, account, stored in rows:
        accounts.add(account.lower())
        m = PBKDF2_RE.match(stored)
        if m:
            if int(m.group(1)) >= args.iterations:
                stats["pbkdf2_current"] += 1
            else:
                stats["pbkdf2_old_iter"] += 1
        elif LEGACY_RE.match(stored):
            stats["legacy_to_migrate"] += 1
            legacy_rows.append((user_id, stored.lower(), account))
        else:
            stats["other"] += 1

    updates: list[tuple[int, str, str]] = []
    if legacy_rows:
        jobs = [
            (row[0], row[1], row[2], args.iterations) for row in legacy_rows
        ]
        with ProcessPoolExecutor(max_workers=max(1, args.jobs)) as pool:
            updates = list(pool.map(_migrate_one, jobs, chunksize=32))

    print(f"user rows: {stats['total']}")
    print(f"  pbkdf2 >= {args.iterations} iter: {stats['pbkdf2_current']}")
    print(f"  pbkdf2 <  {args.iterations} iter (login lazy upgrade): {stats['pbkdf2_old_iter']}")
    print(f"  legacy 32-hex to migrate: {stats['legacy_to_migrate']}")
    print(f"  other/malformed (left untouched): {stats['other']}")

    admin_missing = (not args.skip_admin) and (
        args.admin_account.lower() not in accounts
    )

    if args.dry_run:
        print(f"dry-run: would migrate {len(updates)} legacy rows")
        if admin_missing:
            print(f"dry-run: would insert admin account '{args.admin_account}'")
        return 0

    try:
        if updates:
            batch_size = 200
            for offset in range(0, len(updates), batch_size):
                statements = []
                for user_id, encoded, account in updates[offset:offset + batch_size]:
                    if "$" not in encoded:
                        raise RuntimeError("invalid encoded hash")
                    statements.append(
                        f"UPDATE user SET password_hash={sql_quote(encoded)} "
                        f"WHERE id={user_id};"
                    )
                mysql.run("\n".join(statements))
            stats["migrated"] = len(updates)
            print(f"migrated {stats['migrated']} legacy rows")
        if admin_missing:
            admin_hash = pbkdf2_md5_password(md5_hex(args.admin_password), args.iterations)
            mysql.run(
                "INSERT IGNORE INTO user(account, name, password_hash) VALUES "
                f"({sql_quote(args.admin_account)}, {sql_quote(args.admin_name)}, "
                f"{sql_quote(admin_hash)});"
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
                "SELECT COUNT(*) FROM user "
                "WHERE password_hash REGEXP '^[0-9a-fA-F]{32}$'"
            ).strip()
        )
        total = int(mysql.run("SELECT COUNT(*) FROM user").strip())
    except (RuntimeError, ValueError) as exc:
        print(f"verify query failed: {exc}", file=sys.stderr)
        return 1

    print(f"verify: remaining legacy 32-hex rows = {remaining} (total users={total})")
    if remaining > 0:
        print("legacy hashes still present", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
