"""缺口脚本共用：参数、结论输出、进程控制。

约定（每个 gN_*.py 都一样）：
  脚本断言的是「修好之后应有的行为」。
  exit 1 = 缺口复现（基础版应当如此，红）
  exit 0 = 行为正确（对应版本做完后应当如此，绿）
  exit 2 = 环境不对，结论无效（服务没起、账号登不上等）
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from zvclient import Http  # noqa: E402

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BUILD_DIR = os.environ.get("BUILD_DIR", os.path.join(PROJECT_ROOT, "build"))


def parser(desc: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=desc)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--redis-db", type=int, default=0)
    p.add_argument("--persist-wait", type=float, default=5.0, help="等 Job 落盘的最长秒数")
    return p


def http_of(args: argparse.Namespace) -> Http:
    return Http(args.logic_host, args.logic_port, 5.0)


def env_fail(msg: str) -> None:
    print(f"INCONCLUSIVE: {msg}")
    sys.exit(2)


def verdict(gap: str, fixed: bool, detail: str) -> None:
    if fixed:
        print(f"PASS  [{gap}] 行为正确，缺口已修复：{detail}")
        sys.exit(0)
    print(f"GAP   [{gap}] 缺口复现：{detail}")
    sys.exit(1)


def signal_proc(name: str, sig: str) -> bool:
    return subprocess.call(["pkill", f"-{sig}", "-x", name]) == 0


def wait_until(pred, timeout: float, step: float = 0.2) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(step)
    return False
