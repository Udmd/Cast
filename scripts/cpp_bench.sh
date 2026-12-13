#!/bin/bash
# C++ 改造 A/B 基线：完成 ACK QPS + 每条消息 operator new 次数。
#
# 用法（全链路已由 start_all.sh 拉起）:
#   ./scripts/cpp_bench.sh                 # 默认 3 轮 × 10 连接 × 5000 条（每轮约 5s，避开 0.5s 计时粒度）
#   ROUNDS=5 CONNS=10 MSGS=2000 ./scripts/cpp_bench.sh
#
# 分配次数只有 logic_server 用 -DZVCAST_COUNT_ALLOCS=ON 编出来时才有
# （/metrics 出现 zvcast_heap_allocs_total）。计数构建本身会拖慢 QPS，
# 所以 QPS 用普通 Release 测，分配次数用计数构建测，两者分开报。
#
# 任一轮「业务错误」非 0 即作废：本机 Kafka 打满时错误路径的分配和延迟不代表热路径。

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$PROJECT_ROOT/build}"
LOGIC_HOST="${LOGIC_HOST:-127.0.0.1}"
LOGIC_PORT="${LOGIC_PORT:-9101}"
ROUNDS="${ROUNDS:-3}"
CONNS="${CONNS:-10}"
MSGS="${MSGS:-5000}"
WARM_MSGS="${WARM_MSGS:-200}"

metric() {
    curl -sS --max-time 5 "http://${LOGIC_HOST}:${LOGIC_PORT}/metrics" |
        awk -v k="$1" '$1==k{print $2; exit}'
}

bench() {
    "$BUILD_DIR/perf_test/async_ws_bench" \
        --logic-port "$LOGIC_PORT" --connections "$CONNS" --workers 4 \
        --messages "$1" --to-user 999999 --account bench_ --password bench123 \
        --connect-timeout 30 --drain-timeout 60 2>&1
}

field() { awk -F': ' -v k="$1" '$1==k{print $2; exit}'; }

echo "build=$BUILD_DIR rounds=$ROUNDS conns=$CONNS msgs=$MSGS"
echo "预热（会话序号冷启动要打 MySQL，不计入）..."
bench "$WARM_MSGS" >/dev/null

printf '%-6s %-10s %-8s %-24s %-12s\n' round ack_qps errors "p50/p95/p99(ms)" allocs/msg
for r in $(seq 1 "$ROUNDS"); do
    ok0=$(metric zvcast_upstream_ok)
    a0=$(metric zvcast_heap_allocs_total)
    out=$(bench "$MSGS")
    ok1=$(metric zvcast_upstream_ok)
    a1=$(metric zvcast_heap_allocs_total)
    qps=$(printf '%s\n' "$out" | field "完成ACK QPS")
    errs=$(printf '%s\n' "$out" | field "业务错误")
    lat=$(printf '%s\n' "$out" | field "ACK延迟 P50/P95/P99" | sed 's/ ms//')
    per="n/a"
    if [ -n "$a0" ] && [ -n "$a1" ] && [ "$((ok1 - ok0))" -gt 0 ]; then
        per=$(awk -v a="$((a1 - a0))" -v n="$((ok1 - ok0))" 'BEGIN{printf "%.1f", a/n}')
    fi
    printf '%-6s %-10s %-8s %-24s %-12s\n' "$r" "$qps" "$errs" "$lat" "$per"
    if [ "${errs:-1}" != "0" ]; then
        echo "  ↑ 本轮有业务错误，作废（降 CONNS 再测）"
    fi
done
