#!/bin/bash
# 依次跑 G1..G8 并汇总。基础版验收：全部应为 GAP（exit 1）。
# G5 会 kill -9 Comet 再拉起，所以放最后。
#
# 用法：BUILD_DIR=build ./scripts/gaps/run_all.sh [--expect gap|pass]
cd "$(dirname "$0")" || exit 2
expect=gap
[ "$1" = "--expect" ] && expect="$2"
scripts=(g1_duplicate_resend g2_reconnect_no_catchup g3_seq_reset g4_history_lag
         g6_credentials g7_same_comet_via_job g8_unread_n_plus_1 g5_stale_route)
bad=0
for s in "${scripts[@]}"; do
    out=$(python3 "$s.py" 2>&1)
    rc=$?
    echo "$out" | tail -1
    want=1
    [ "$expect" = pass ] && want=0
    if [ "$rc" -ne "$want" ]; then
        echo "  ^^ $s 不符合预期（exit=$rc，期望 $expect）"
        echo "$out" | sed 's/^/     /' | tail -15
        bad=1
    fi
done
exit $bad
