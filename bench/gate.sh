#!/usr/bin/env bash
# 压测门禁（可信版）。
#
# 相对 bench/run.sh 的修正：
#   1. 一次只跑被测进程，测完 pkill 并校验残留为 0；
#   2. server 与 wrk 用 taskset 绑到不相交的核；
#   3. 每档先 warmup 3s，再采 10s，重复 3 次取中位数；
#   4. 打印实际生效的 ulimit -n。
#
# 用法: bash bench/gate.sh [static|proxy|noop|all]
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/target/release/sluicegate}"
CFG="${CFG:-$ROOT/bench}"
SHM=/dev/shm/ngrs-bench
TMP=/tmp/ngrs-bench
WHAT="${1:-all}"

# 核分配：8 线程机器上 server 0-3 / wrk 4-7；反代时后端 0-1、反代 2-3。
SRV_CORES=0-3
WRK_CORES=4-7

# fd 上限：本 WSL 环境下**每个新进程**都被压到 soft=1024 / hard=4096
# （父 shell 里 ulimit -n 65536、prlimit --nofile 均无效），压测并发应 ≤ 1000。
HARD_N=$(ulimit -Hn)
ulimit -n "$HARD_N" 2>/dev/null || true

mkdir -p "$SHM" "$TMP"
python3 - "$SHM/hello.txt" "$TMP/hello.txt" <<'PY'
import sys
for p in sys.argv[1:]:
    with open(p, "wb") as f:
        f.write(b"0123456789abcdef" * 64)   # 1024 字节
PY

cleanup() {
  pkill -x sluicegate 2>/dev/null
  sleep 0.5
}
trap cleanup EXIT
cleanup
if [ "$(pgrep -cx sluicegate)" != "0" ]; then
  echo "!! 有残留 sluicegate 进程，测量不可信"; exit 1
fi

start_pinned() {  # $1=cores $2=config $3=log  → 回显 pid
  taskset -c "$1" "$BIN" -c "$2" >"$3" 2>&1 &
  echo $!
}

wait_http() {  # $1=url
  for _ in $(seq 100); do
    [ "$(curl -s -o /dev/null -m1 -w '%{http_code}' "$1")" = "200" ] && return 0
    sleep 0.1
  done
  echo "!! 未就绪: $1"; return 1
}

# 同一档位：warmup 3s + 3×10s，输出中位数。
measure() {  # $1=url $2=threads
  local url="$1" t="${2:-4}"
  taskset -c "$WRK_CORES" wrk -t"$t" -c"$C" -d3s "$url" >/dev/null 2>&1
  local vals=()
  for _ in 1 2 3; do
    vals+=("$(taskset -c "$WRK_CORES" wrk -t"$t" -c"$C" -d10s --latency "$url" 2>&1 \
      | awk '/Requests\/sec/{print $2}')")
  done
  local med
  med=$(printf '%s\n' "${vals[@]}" | sort -g | sed -n 2p)
  local errs
  errs=$(taskset -c "$WRK_CORES" wrk -t"$t" -c"$C" -d5s "$url" 2>&1 | awk -F'[ ,]+' '
    /Socket errors/{e+=$4+$6+$8} /Non-2xx/{n=$3} END{printf "err=%d non2xx=%d", e, n}')
  printf '  c=%-5s %8s req/s  (raw: %s)  %s\n' "$C" "$med" "${vals[*]}" "$errs"
}

echo "=== 环境 ==="
echo "CPU: $(nproc) 核 / $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
echo "wrk: $(wrk --version 2>&1 | head -n1)"
echo "ulimit -n: $(ulimit -n)"
echo "server cores: $SRV_CORES / wrk cores: $WRK_CORES"
echo

run_static() {  # $1=config $2=port $3=label
  echo "=== $3 ==="
  local pid; pid=$(start_pinned "$SRV_CORES" "$1" /tmp/gate-$2.log)
  wait_http "http://127.0.0.1:$2/hello.txt" || { kill "$pid"; return 1; }
  echo "  server pid=$pid  ulimit-soft=$(prlimit --pid "$pid" --nofile --output SOFT --noheadings 2>/dev/null | tr -d ' ')"
  for C in 10 50 200; do measure "http://127.0.0.1:$2/hello.txt" 4; done
  kill "$pid" 2>/dev/null; sleep 0.5
  [ "$(pgrep -cx sluicegate)" = "0" ] || { echo "!! 残留进程"; pkill -x sluicegate; sleep 0.5; }
  echo
}

case "$WHAT" in
  static|all)
    run_static "$CFG/static-tmpfs.yaml" 19082 "静态 1KB（tmpfs）"
    ;;
esac

case "$WHAT" in
  noop|all)
    echo "=== 纯内存响应（框架上限）==="
    pid=$(start_pinned "$SRV_CORES" "$CFG/noop.yaml" /tmp/gate-noop.log)
    wait_http "http://127.0.0.1:19083/health" || exit 1
    for C in 50 200; do
      taskset -c "$WRK_CORES" wrk -t4 -c"$C" -d3s "http://127.0.0.1:19083/health" >/dev/null 2>&1
      vals=(); for _ in 1 2 3; do
        vals+=("$(taskset -c "$WRK_CORES" wrk -t4 -c"$C" -d10s "http://127.0.0.1:19083/health" 2>&1 | awk '/Requests\/sec/{print $2}')")
      done
      printf '  c=%-5s %8s req/s  (raw: %s)\n' "$C" \
        "$(printf '%s\n' "${vals[@]}" | sort -g | sed -n 2p)" "${vals[*]}"
    done
    kill "$pid" 2>/dev/null; sleep 0.5; pkill -x sluicegate 2>/dev/null; sleep 0.5
    echo
    ;;
esac

case "$WHAT" in
  proxy|all)
    echo "=== 反向代理 1KB（后端静态 :19080 / 反代 :19081）==="
    bpid=$(start_pinned 0-1 "$CFG/static.yaml" /tmp/gate-backend.log)
    ppid=$(start_pinned 2-3 "$CFG/proxy.yaml" /tmp/gate-proxy.log)
    wait_http "http://127.0.0.1:19080/hello.txt" || exit 1
    wait_http "http://127.0.0.1:19081/hello.txt" || exit 1
    echo "  backend pid=$bpid  proxy pid=$ppid"
    for C in 10 50 200; do measure "http://127.0.0.1:19081/hello.txt" 4; done
    echo "  --- 反代错误日志 ---"
    grep -iE 'error|warn|panic' /tmp/gate-proxy.log | head -n 10 || echo "  无"
    kill "$bpid" "$ppid" 2>/dev/null; sleep 0.5; pkill -x sluicegate 2>/dev/null; sleep 0.5
    echo
    ;;
esac

echo done
