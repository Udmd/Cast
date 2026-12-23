#!/usr/bin/env python3
"""登录 PBKDF2 压测 + 同机单聊 ACK P99 基线对比（仅标准库）。

在与当前 logic.conf 配置一致的进程上运行：
  - 并发发送合法登录请求，统计登录延迟 P50/P99 与 QPS；
  - 登录压测期间同时用两个 WebSocket 连接收发单聊消息，统计 ACK P99；
  - 输出与 compute_threads 对应的数据，用于对比不同计算线程数。

用法：
  python3 scripts/bench_password.py --label compute_threads=4 --duration 1.5
"""
from __future__ import annotations

import argparse
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from zvclient import Http, Ws, bearer, login, MD5_123456


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(round((len(ordered) - 1) * p)))
    return ordered[idx]


def summarize(name: str, values: list[float]) -> str:
    if not values:
        return f"{name}: n=0"
    return (
        f"{name}: n={len(values)} mean={statistics.mean(values):.1f}ms "
        f"p50={statistics.median(values):.1f}ms "
        f"p95={percentile(values, 0.95):.1f}ms "
        f"p99={percentile(values, 0.99):.1f}ms "
        f"max={max(values):.1f}ms"
    )


def measure_http_probe(http: Http, token: str, count: int) -> list[float]:
    """额外 HTTP 业务探针：验证 WFGoTask 计算期间 handler 线程仍可处理其它请求。"""
    samples: list[float] = []
    for _ in range(count):
        start = time.perf_counter()
        http.post("/api/session/list_single", {}, headers=bearer(token))
        samples.append((time.perf_counter() - start) * 1000.0)
    return samples


def measure_acks(wa: Ws, peer_id: int, count: int, suffix: str) -> list[float]:
    samples: list[float] = []
    for i in range(count):
        cid = f"bench-{suffix}-{i}-{uuid.uuid4().hex[:6]}"
        start = time.perf_counter()
        wa.send_text(
            {
                "type": "single_chat",
                "to_user_id": peer_id,
                "client_msg_id": cid,
                "content": {"text": f"bench-{i}"},
            }
        )
        msgs, err = wa.recv_until(
            lambda o: isinstance(o, dict)
            and o.get("type") in ("ack", "error")
            and o.get("client_msg_id") == cid,
            timeout=5.0,
        )
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        rep = next(
            (
                o
                for o in msgs
                if isinstance(o, dict) and o.get("client_msg_id") == cid
            ),
            None,
        )
        if rep and rep.get("type") == "ack":
            samples.append(elapsed_ms)
    return samples


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--logic-host", default="127.0.0.1")
    p.add_argument("--logic-port", type=int, default=9101)
    p.add_argument("--comet-host", default="127.0.0.1")
    p.add_argument("--comet-port", type=int, default=9200)
    p.add_argument("--label", default="current")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--duration", type=float, default=1.5)
    p.add_argument("--ack-count", type=int, default=60)
    p.add_argument("--ack-warmup", type=int, default=5)
    args = p.parse_args()

    http = Http(args.logic_host, args.logic_port, 10.0)
    alice = login(http, "alice")
    bob = login(http, "bob")
    if not alice or not bob:
        print("login alice/bob failed; run migration/schema first")
        return 1
    wa = Ws(args.comet_host, args.comet_port, alice["token"])
    wb = Ws(args.comet_host, args.comet_port, bob["token"])
    time.sleep(0.4)
    suffix = uuid.uuid4().hex[:6]

    # 基线 ACK / HTTP 探针（无登录压测）
    measure_acks(wa, int(bob["user_id"]), args.ack_warmup, f"warm-{suffix}")
    baseline = measure_acks(wa, int(bob["user_id"]), args.ack_count, f"base-{suffix}")
    http_probe_base = measure_http_probe(http, alice["token"], 30)

    # 登录压测
    stop = threading.Event()
    login_latencies: list[float] = []
    login_codes: dict[int, int] = {}
    lock = threading.Lock()

    def worker() -> None:
        local_lat: list[float] = []
        local_codes: dict[int, int] = {}
        while not stop.is_set():
            start = time.perf_counter()
            st, _ = http.post(
                "/api/login",
                {"account": "alice", "password": MD5_123456},
            )
            ms = (time.perf_counter() - start) * 1000.0
            local_lat.append(ms)
            local_codes[st] = local_codes.get(st, 0) + 1
        with lock:
            login_latencies.extend(local_lat)
            for code, count in local_codes.items():
                login_codes[code] = login_codes.get(code, 0) + count

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(args.workers)]
    start_load = time.perf_counter()
    for t in threads:
        t.start()
    time.sleep(0.15)
    # 在登录压测期间测 ACK 与 HTTP handler 探针
    under_load = measure_acks(wa, int(bob["user_id"]), args.ack_count, f"load-{suffix}")
    http_probe_load = measure_http_probe(http, alice["token"], 30)
    time.sleep(0.05)
    stop.set()
    for t in threads:
        t.join(timeout=5)
    load_elapsed = time.perf_counter() - start_load

    qps = len(login_latencies) / max(0.001, load_elapsed)
    print(f"=== {args.label} (workers={args.workers}, duration={load_elapsed:.2f}s) ===")
    print(summarize("login", login_latencies))
    print(f"login_qps={qps:.1f} status_counts={login_codes}")
    print(summarize("ack_baseline", baseline))
    print(summarize("ack_during_login", under_load))
    print(summarize("http_probe_baseline", http_probe_base))
    print(summarize("http_probe_during_login", http_probe_load))
    if baseline and under_load:
        base_p99 = percentile(baseline, 0.99)
        load_p99 = percentile(under_load, 0.99)
        print(
            f"ack_p99_base={base_p99:.1f}ms ack_p99_during_login={load_p99:.1f}ms "
            f"delta={load_p99 - base_p99:+.1f}ms"
        )
    wa.close()
    wb.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
