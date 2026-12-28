#!/bin/bash
# ASAN / LSAN 泄漏与悬垂栈引用检查。
#
# 用法:
#   ./scripts/leak_check.sh                # 扫描 logs/ 下 ASAN 日志
#   ./scripts/leak_check.sh <log_dir>      # 扫描指定目录
#   ./scripts/leak_check.sh --e2e          # 先跑 e2e_smoke.py，再扫描
#
# 判定口径（与 CMakeLists ENABLE_ASAN 注释一致）：第三方 .so 未插桩，OpenSSL/
# libcrypto 等进程级一次性全局分配会被 LSAN 在退出时误报；这类「分配栈里没有
# 项目源码路径」的泄漏视为第三方噪声，不判失败。真正判失败的：
#   - 分配/释放栈出现本项目源码路径的 memory leak；
#   - double-free / use-after-free / stack-use-after-return / scope 悬垂；
#   - 任何 AddressSanitizer ERROR。
#
# 运行期抑制文件 scripts/lsan.supp 供手动复跑时使用：
#   LSAN_OPTIONS=suppressions=$PWD/scripts/lsan.supp ./build-asan/...

set -uo pipefail

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
RUN_E2E=0

for arg in "$@"; do
    case "$arg" in
        --e2e) RUN_E2E=1 ;;
        -h|--help)
            sed -n '2,18p' "$0"
            exit 0
            ;;
        *)
            if [ -d "$arg" ]; then
                LOG_DIR="$arg"
            else
                echo "未知参数或目录不存在: $arg" >&2
                exit 2
            fi
            ;;
    esac
done

if [ "$RUN_E2E" -eq 1 ]; then
    echo "[leak_check] 运行 e2e_smoke.py ..."
    python3 "$PROJECT_ROOT/scripts/e2e_smoke.py" --no-web || echo "[leak_check] e2e_smoke 有失败项（继续扫描 ASAN 日志）"
fi

if [ ! -d "$LOG_DIR" ]; then
    echo "[leak_check] 日志目录不存在: $LOG_DIR" >&2
    exit 2
fi

# 扫描日志。项目源码相对路径片段用于区分「项目代码泄漏」与「第三方库泄漏」。
export PROJECT_ROOT
python3 - "$LOG_DIR" <<'PY'
import os, re, sys

log_dir = sys.argv[1]
project = os.environ.get("PROJECT_ROOT", "")

project_path_fragments = [
    project,
    "/logic/", "/comet/", "/job/", "/common/", "/proto/", "/tests/",
]

# 项目代码帧：栈里出现了项目源码路径，才认定为我们的泄漏。
def is_project_frame(line: str) -> bool:
    if project and project in line:
        return True
    for frag in ("/logic/", "/comet/", "/job/", "/common/", "/proto/", "/tests/"):
        if frag in line:
            return True
    return False

# 必须无条件判失败的致命错误（与分配栈是否第三方无关）。
fatal_re = re.compile(
    r"ERROR: AddressSanitizer"
    r"|double-free|use-after-free|use-after-return|use-after-scope"
    r"|stack-use-after-return|stack-use-after-scope|stack-buffer-overflow"
    r"|heap-use-after-free|attempting double-free|SEGV on unknown address"
)

files = []
for root, _dirs, names in os.walk(log_dir):
    # 只扫顶层两层的日志文件，避免把历史日志一起算进来。
    depth = root[len(log_dir):].count(os.sep)
    if depth > 2:
        continue
    for n in names:
        if n.endswith((".out", ".log", ".asan")) or n.startswith("asan"):
            files.append(os.path.join(root, n))

files = sorted(set(files))
checked = 0
failures = []
third_party = []

for path in files:
    try:
        with open(path, errors="replace") as f:
            text = f.read()
    except OSError:
        continue
    if not text:
        continue
    checked += 1

    fatal_hits = [ln for ln in text.splitlines() if fatal_re.search(ln)]
    if fatal_hits:
        failures.append((path, "fatal", fatal_hits[:20]))
        continue

    # 解析 leak 报告：每个 "Direct leak / Indirect leak" 块到空行 / SUMMARY 为止。
    blocks = []
    cur = None
    for line in text.splitlines():
        if line.startswith("Direct leak") or line.startswith("Indirect leak") or "detected memory leaks" in line:
            if cur is not None:
                blocks.append(cur)
            cur = [line]
        elif cur is not None:
            if line.strip() == "" or line.startswith("SUMMARY:") or line.startswith("==="):
                blocks.append(cur)
                cur = None
            else:
                cur.append(line)
    if cur is not None:
        blocks.append(cur)

    for block in blocks:
        joined = "\n".join(block)
        if not any(frag in joined for frag in ("Direct leak", "Indirect leak", "detected memory leaks")):
            continue
        if any(is_project_frame(l) for l in block):
            failures.append((path, "project-leak", block))
        else:
            third_party.append((path, block[:3]))

if failures:
    for path, kind, lines in failures:
        print(f"[leak_check] 发现问题 [{kind}]: {path}")
        for l in lines:
            print(f"    {l}")
    print(f"[leak_check] FAIL: 检测到项目代码泄漏或内存错误 (扫描 {checked} 个文件)")
    sys.exit(1)

if third_party:
    print(f"[leak_check] 忽略第三方库一次性分配 {len(third_party)} 处（OpenSSL/libcrypto 等，非项目代码）：")
    for path, head in third_party[:10]:
        print(f"    - {path}: {head[0] if head else ''}")

print(f"[leak_check] OK: 零项目代码泄漏、零悬垂栈引用 (扫描 {checked} 个文件, dir={log_dir})")
PY
