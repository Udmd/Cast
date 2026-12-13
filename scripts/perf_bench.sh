#!/bin/bash
# ZVCast 性能压测入口（与 perf_test/README.md 建议顺序一致）
#
# 用法:
#   ./scripts/perf_bench.sh              # 冒烟 + 握手 + ACK 预热 + ACK 正式（单机有效规模）
#   ./scripts/perf_bench.sh --quick      # 缩小规模，只确认链路可跑
#   ./scripts/perf_bench.sh --heavy      # README 中的 100 连接 × 1万条，单机常会打满
#   ./scripts/perf_bench.sh --full       # 默认项之外再跑 HTTP / biz_flow
#   ./scripts/perf_bench.sh --handshake-only
#   ./scripts/perf_bench.sh --ack-only
#   ./scripts/perf_bench.sh --http-only
#   ./scripts/perf_bench.sh --room-fanout  # 房间扇出 + Kafka/Job/MySQL 是否跟得上
#
# 正式报数必须 Release。本脚本使用 build/（与 scripts/start_all.sh 一致）。
# 完整消息吞吐看 async_ws_bench 的「完成 ACK QPS」，不要用客户端 send() 口径。

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$PROJECT_ROOT/build}"
LOGIC_HOST="${LOGIC_HOST:-127.0.0.1}"
LOGIC_PORT="${LOGIC_PORT:-9101}"
COMET_HOST="${COMET_HOST:-127.0.0.1}"
COMET_PORT="${COMET_PORT:-9200}"
MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-123456}"
MYSQL_DATABASE="${MYSQL_DATABASE:-zvcast}"
KAFKA_HOME="${KAFKA_HOME:-$HOME/software/kafka_2.13-3.9.2}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:9092}"
KAFKA_PUSH_GROUP="${KAFKA_PUSH_GROUP:-zvcast_group_push}"
KAFKA_PERSIST_GROUP="${KAFKA_PERSIST_GROUP:-zvcast_group_persist}"
ROOM_ID="${ROOM_ID:-91001}"
ROOM_CONNS="${ROOM_CONNS:-10}"
ROOM_MSGS="${ROOM_MSGS:-20}"

MODE=default
for arg in "$@"; do
    case "$arg" in
        --quick) MODE=quick ;;
        --heavy) MODE=heavy ;;
        --handshake-only) MODE=handshake ;;
        --ack-only) MODE=ack ;;
        --http-only) MODE=http ;;
        --room-fanout) MODE=room ;;
        -h|--help)
            sed -n '2,17p' "$0"
            exit 0
            ;;
        *)
            echo -e "${RED}未知参数: $arg${NC}" >&2
            exit 2
            ;;
    esac
done

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1" >&2; }

if [ -z "${JAVA_HOME:-}" ]; then
    JAVA_HOME=$(ls -d "$HOME"/software/jdk-17* 2>/dev/null | head -1 || true)
fi
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
    export JAVA_HOME
    export PATH="$JAVA_HOME/bin:$PATH"
fi

bin() { echo "$BUILD_DIR/perf_test/$1"; }

require_bin() {
    local path
    path="$(bin "$1")"
    if [ ! -x "$path" ]; then
        log_error "找不到 $path"
        log_error "请先: cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j\$(nproc)"
        exit 1
    fi
}

require_release() {
    local cache="$BUILD_DIR/CMakeCache.txt"
    if [ ! -f "$cache" ]; then
        log_error "未配置 $BUILD_DIR，请先 Release 构建"
        exit 1
    fi
    local t
    t=$(awk -F= '/^CMAKE_BUILD_TYPE:/{print $2}' "$cache")
    if [ "$t" != "Release" ]; then
        log_error "当前 CMAKE_BUILD_TYPE=$t。压测必须 Release，否则数字不可信。"
        log_error "请先: cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j\$(nproc)"
        log_error "然后 ./scripts/stop_all.sh && ./scripts/start_all.sh"
        exit 1
    fi
}

port_open() { ss -tln 2>/dev/null | grep -q ":$1 "; }

require_stack() {
    local missing=0
    port_open "$LOGIC_PORT" || { log_error "Logic HTTP :$LOGIC_PORT 未监听"; missing=1; }
    port_open "$COMET_PORT" || { log_error "Comet WS :$COMET_PORT 未监听"; missing=1; }
    pgrep -x job_server >/dev/null || { log_error "job_server 未运行"; missing=1; }
    if [ "$missing" -ne 0 ]; then
        log_error "请先启动全链路: ./scripts/start_all.sh"
        exit 1
    fi
}

http_post() {
    local path=$1 body=$2
    shift 2
    curl -sS --connect-timeout 5 --max-time 15 \
        -X POST "http://${LOGIC_HOST}:${LOGIC_PORT}${path}" \
        -H "Content-Type: application/json" \
        "$@" \
        -d "$body"
}

json_get() {
    python3 -c 'import json,sys; d=json.load(sys.stdin)
def walk(x,p):
  for k in p.split("."):
    if isinstance(x, dict): x=x.get(k)
    else: return ""
  return "" if x is None else x
print(walk(d, sys.argv[1]))' "$1"
}

ensure_account() {
    local account=$1 password=$2
    http_post /api/register "{\"account\":\"${account}\",\"password\":\"${password}\"}" >/dev/null || true
}

run_smoke() {
    log_info "冒烟: ws_client_cli 登录并发送一条单聊"
    require_bin ws_client_cli
    ensure_account user1 123456
    ensure_account user2 123456
    set +e
    printf 'perf_bench smoke\n' | timeout 12s "$(bin ws_client_cli)" \
        --account user1 --password 123456 \
        --logic-host "$LOGIC_HOST" --logic-port "$LOGIC_PORT" \
        --comet-host "$COMET_HOST" --comet-port "$COMET_PORT" \
        --to-user 2
    local rc=$?
    set -e
    # 124: timeout 到点结束；stdin 关闭后 CLI 也会自行退出
    if [ "$rc" -ne 0 ] && [ "$rc" -ne 124 ]; then
        log_error "冒烟失败 (exit $rc)"
        exit "$rc"
    fi
    log_info "冒烟完成"
}

run_handshake() {
    local conns=$1
    log_info "握手风暴: async_ws_bench --handshake-only --auth ticket  connections=$conns"
    require_bin async_ws_bench
    "$(bin async_ws_bench)" \
        --logic-host "$LOGIC_HOST" --logic-port "$LOGIC_PORT" \
        --comet-host "$COMET_HOST" --comet-port "$COMET_PORT" \
        --connections "$conns" --workers 4 --handshake-only --auth ticket \
        --account hs_ --password bench123 --connect-timeout 30
}

run_ack() {
    local conns=$1 messages=$2 label=$3
    log_info "完整 ACK ($label): connections=$conns messages=$messages"
    require_bin async_ws_bench
    "$(bin async_ws_bench)" \
        --logic-host "$LOGIC_HOST" --logic-port "$LOGIC_PORT" \
        --comet-host "$COMET_HOST" --comet-port "$COMET_PORT" \
        --connections "$conns" --workers 4 --messages "$messages" \
        --to-user 999999 \
        --account bench_ --password bench123 \
        --connect-timeout 30 --drain-timeout 60
}

run_http() {
    log_info "HTTP 发消息: http_bench POST /api/message/send"
    require_bin http_bench
    ensure_account http_bench_from 123456
    ensure_account http_bench_to 123456
    local login token
    login=$(http_post /api/login '{"account":"http_bench_from","password":"123456"}')
    token=$(printf '%s' "$login" | json_get data.token)
    if [ -z "$token" ]; then
        log_error "登录失败，无法压 HTTP: $login"
        exit 1
    fi
    set +e
    timeout 30s "$(bin http_bench)" \
        --host "$LOGIC_HOST" --port "$LOGIC_PORT" \
        --connections 10 --messages 20 --threads 2 --pipeline 4 \
        --from-user 1 --to-user 2 --token "$token"
    local http_rc=$?
    set -e
    if [ "$http_rc" -ne 0 ] && [ "$http_rc" -ne 124 ]; then
        log_error "http_bench 失败 (exit $http_rc)"
        exit "$http_rc"
    fi
    if [ "$http_rc" -eq 124 ]; then
        log_warn "http_bench 30s 超时（流水线可能未收齐 keep-alive 响应），继续 biz_flow"
    fi

    log_info "业务流程: load_tester --mode biz_flow"
    require_bin load_tester
    "$(bin load_tester)" \
        --mode biz_flow \
        --logic-host "$LOGIC_HOST" --logic-port "$LOGIC_PORT" \
        --account user_ --password 123456 \
        --connections 20 --io-threads 4 \
        --messages-per-conn 2 --interval-ms 100
}

mysql_room_count() {
    if ! command -v mysql >/dev/null 2>&1; then
        echo "na"
        return
    fi
    MYSQL_PWD="$MYSQL_PASSWORD" mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" \
        -u "$MYSQL_USER" -N -s "$MYSQL_DATABASE" \
        -e "SELECT COUNT(*) FROM message WHERE session_id='room:${ROOM_ID}'" \
        2>/dev/null || echo "na"
}

ensure_perf_room() {
    if ! command -v mysql >/dev/null 2>&1; then
        return 0
    fi
    MYSQL_PWD="$MYSQL_PASSWORD" mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" \
        -u "$MYSQL_USER" -N -s "$MYSQL_DATABASE" \
        -e "INSERT IGNORE INTO room (id, name, owner_id) VALUES (${ROOM_ID}, 'perf-room', 1)" \
        2>/dev/null || true
}

kafka_group_lag() {
    local group=$1
    local script="$KAFKA_HOME/bin/kafka-consumer-groups.sh"
    if [ ! -x "$script" ]; then
        echo "na"
        return
    fi
    local out
    out=$("$script" --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --group "$group" 2>/dev/null) || {
        echo "na"
        return
    }
    python3 -c '
import sys
text = sys.stdin.read()
lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
idx = None
total = 0
saw = False
for ln in lines:
    parts = ln.split()
    upper = [p.upper() for p in parts]
    if idx is None:
        if "LAG" in upper and ("PARTITION" in upper or "TOPIC" in upper):
            idx = upper.index("LAG")
        continue
    if len(parts) <= idx:
        continue
    v = parts[idx]
    if v in ("-", "N/A"):
        continue
    try:
        total += int(v)
        saw = True
    except ValueError:
        pass
print(total if (saw or idx is not None) else "na")
' <<< "$out"
}

wait_kafka_caught_up() {
    local timeout=${1:-30}
    local t=0
    local push_lag persist_lag
    while [ "$t" -lt "$timeout" ]; do
        push_lag=$(kafka_group_lag "$KAFKA_PUSH_GROUP")
        persist_lag=$(kafka_group_lag "$KAFKA_PERSIST_GROUP")
        echo "  kafka lag ${KAFKA_PUSH_GROUP}=${push_lag} ${KAFKA_PERSIST_GROUP}=${persist_lag}"
        if [ "$push_lag" = "0" ] && [ "$persist_lag" = "0" ]; then
            return 0
        fi
        sleep 1
        t=$((t + 1))
    done
    return 1
}

run_room_fanout() {
    local conns=${1:-$ROOM_CONNS}
    local msgs=${2:-$ROOM_MSGS}
    log_info "房间扇出: connections=$conns messages=$msgs room_id=$ROOM_ID"
    log_info "判定: ACK 有效 + Kafka push/persist lag→0 + MySQL 增量≈发送数 + 下行帧≈连接数×发送数"
    require_bin async_ws_bench
    ensure_perf_room

    local mysql_before mysql_after
    mysql_before=$(mysql_room_count)
    log_info "MySQL message WHERE session_id=room:${ROOM_ID} 压测前: $mysql_before"
    log_info "Kafka 压测前:"
    echo "  ${KAFKA_PUSH_GROUP}=$(kafka_group_lag "$KAFKA_PUSH_GROUP") ${KAFKA_PERSIST_GROUP}=$(kafka_group_lag "$KAFKA_PERSIST_GROUP")"

    local logf rc=0
    logf=$(mktemp)
    set +e
    "$(bin async_ws_bench)" \
        --logic-host "$LOGIC_HOST" --logic-port "$LOGIC_PORT" \
        --comet-host "$COMET_HOST" --comet-port "$COMET_PORT" \
        --connections "$conns" --workers 4 --messages "$msgs" \
        --room-id "$ROOM_ID" \
        --account rben_ --password bench123 \
        --join-wait-ms 1000 --catchup-timeout 30 \
        --connect-timeout 30 --drain-timeout 60 2>&1 | tee "$logf"
    rc=${PIPESTATUS[0]}
    set -e
    local out
    out=$(cat "$logf")
    rm -f "$logf"

    local sent ack errors pending push want join_line
    sent=$(printf '%s\n' "$out" | awk -F': ' '/^业务消息发送:/{print $2; exit}')
    ack=$(printf '%s\n' "$out" | awk -F': ' '/^ACK:/{print $2; exit}')
    errors=$(printf '%s\n' "$out" | awk -F': ' '/^业务错误:/{print $2; exit}')
    pending=$(printf '%s\n' "$out" | awk -F': ' '/^未完成:/{print $2; exit}')
    push=$(printf '%s\n' "$out" | awk -F': ' '/^其他下行帧:/{print $2; exit}')
    want=$(printf '%s\n' "$out" | awk -F': ' '/^期望扇出帧:/{print $2; exit}' | awk '{print $1}')
    join_line=$(printf '%s\n' "$out" | awk -F': ' '/^join 发送\/ACK:/{print $2; exit}')
    sent=${sent:-0}; ack=${ack:-0}; errors=${errors:-0}; pending=${pending:-0}
    push=${push:-0}; want=${want:-0}

    log_info "等待 Kafka Job 消费追平 (最多 30s)"
    local lag_ok=0
    if wait_kafka_caught_up 30; then
        lag_ok=1
        log_info "Kafka push/persist LAG=0"
    else
        log_warn "Kafka 在 30s 内未追平，Job 可能跟不上本轮注入"
    fi

    mysql_after=$(mysql_room_count)
    log_info "MySQL message WHERE session_id=room:${ROOM_ID} 压测后: $mysql_after"

    local mysql_delta="na"
    if [ "$mysql_before" != "na" ] && [ "$mysql_after" != "na" ]; then
        mysql_delta=$((mysql_after - mysql_before))
    fi

    echo ""
    echo "========================================"
    echo "         房间扇出判定"
    echo "========================================"
    echo "ACK: sent=$sent ack=$ack errors=$errors pending=$pending (bench exit $rc)"
    echo "join 发送/ACK: ${join_line:-?}"
    echo "扇出: push_recv=$push want=$want (连接数×发送数)"
    echo "MySQL 增量: $mysql_delta (期望 ≈ $sent)"
    echo "Kafka lag 追平: $lag_ok"

    local fail=0
    if [ "$rc" -ne 0 ] || [ "$errors" != "0" ] || [ "$pending" != "0" ]; then
        echo "判定 ACK: 失败（业务错误或未完成非 0，结果作废）"
        fail=1
    else
        echo "判定 ACK: 通过"
    fi

    if [ "$lag_ok" -eq 1 ]; then
        echo "判定 Kafka/Job: 通过（push + persist LAG=0）"
    else
        echo "判定 Kafka/Job: 失败（消费滞后）"
        fail=1
    fi

    if [ "$mysql_delta" = "na" ]; then
        echo "判定 MySQL: 跳过（无 mysql 客户端或查询失败）"
    elif [ "$mysql_delta" = "$sent" ]; then
        echo "判定 MySQL: 通过（增量=$mysql_delta = 发送数）"
    else
        echo "判定 MySQL: 失败（增量=$mysql_delta，期望 $sent）"
        fail=1
    fi

    if [ "$want" = "0" ]; then
        echo "判定 扇出: 失败（未解析到期望扇出帧）"
        fail=1
    elif [ "$push" -ge "$want" ] 2>/dev/null; then
        echo "判定 扇出: 通过（push_recv=$push >= $want）"
    elif [ "$push" = "0" ]; then
        echo "判定 扇出: 失败（push_recv=0，join 可能未写入 Redis，走了 persist_only）"
        fail=1
    else
        echo "判定 扇出: 失败（push_recv=$push < $want）"
        fail=1
    fi
    echo "========================================"

    if [ "$fail" -ne 0 ]; then
        return 1
    fi
}

echo "========================================"
echo "   ZVCast 性能压测"
echo "========================================"
echo "build: $BUILD_DIR"
echo "mode:  $MODE"
echo ""

require_release
require_stack

HS_CONNS=${HS_CONNS:-1000}
ACK_WARM_CONNS=${ACK_WARM_CONNS:-10}
ACK_WARM_MSGS=${ACK_WARM_MSGS:-100}
ACK_CONNS=${ACK_CONNS:-10}
ACK_MSGS=${ACK_MSGS:-200}
if [ "$MODE" = "quick" ]; then
    HS_CONNS=50
    ACK_WARM_CONNS=10
    ACK_WARM_MSGS=100
    ACK_CONNS=10
    ACK_MSGS=200
elif [ "$MODE" = "heavy" ]; then
    # perf_test/README.md 里的「尽快发送」规模；单机常会打满 Kafka/RPC，
    # 出现业务错误时结果作废，只适合对照容量上限。
    HS_CONNS=1000
    ACK_WARM_CONNS=100
    ACK_WARM_MSGS=1000
    ACK_CONNS=100
    ACK_MSGS=10000
    MODE=default
fi

case "$MODE" in
    handshake)
        run_handshake "$HS_CONNS"
        ;;
    ack)
        run_ack "$ACK_WARM_CONNS" "$ACK_WARM_MSGS" "预热"
        run_ack "$ACK_CONNS" "$ACK_MSGS" "正式"
        ;;
    http)
        run_http
        ;;
    room)
        run_room_fanout "$ROOM_CONNS" "$ROOM_MSGS"
        ;;
    quick|default|full)
        run_smoke
        run_handshake "$HS_CONNS"
        run_ack "$ACK_WARM_CONNS" "$ACK_WARM_MSGS" "预热"
        run_ack "$ACK_CONNS" "$ACK_MSGS" "正式"
        if [ "$MODE" = "full" ]; then
            run_room_fanout "$ROOM_CONNS" "$ROOM_MSGS"
            run_http
        fi
        ;;
esac

echo ""
log_info "压测结束。有效 ACK 结果需同时满足: 业务错误=0 未完成=0 重复msg_id=0 无法匹配ACK=0"
log_info "对比时看完成 ACK QPS、P95/P99、排空时间和 CPU，不要只比发送 QPS"
if [ "$MODE" != "full" ] && [ "$MODE" != "http" ] && [ "$MODE" != "room" ]; then
    echo "提示: ./scripts/perf_bench.sh --room-fanout 测房间扇出与 Kafka/Job/MySQL；--full 追加房间/HTTP"
fi
