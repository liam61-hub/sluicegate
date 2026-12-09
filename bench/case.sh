#!/usr/bin/env bash
# 单场景可信压测：核隔离 + 预热 + 多轮采样取中位数。
#
# 用法：bash bench/case.sh <config.yaml> <url> <label> [并发列表...]
#   bash bench/case.sh bench/static-tmpfs.yaml http://127.0.0.1:19082/hello.txt 静态1KB 10 50
#
# 环境变量：
#   REPEAT=3        每档并发采样轮数
#   DURATION=10     单轮采样时长（秒）
#   WARMUP=3        每档并发预热时长（秒）
#   WRK_THREADS=2   wrk 线程数
#   SERVER_CPUS=0-3 服务端绑定核
#   WRK_CPUS=4-7    wrk 绑定核
#   BACKEND=bench/static.yaml  （可选）先起一个后端实例（供反代场景）
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/target/release/sluicegate}"
REPEAT=${REPEAT:-3}
DURATION=${DURATION:-10}
WARMUP=${WARMUP:-3}
WRK_THREADS=${WRK_THREADS:-2}
SERVER_CPUS=${SERVER_CPUS:-0-3}
WRK_CPUS=${WRK_CPUS:-4-7}
BACKEND=${BACKEND:-}

[ -x "$BIN" ] || { echo "!! 缺少 $BIN（先 cargo build --release）"; exit 1; }
CONF="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
URL=${2:?需要 url}
LABEL=${3:-case}
shift 3
CONCS=("${@:-10 50}")
[ $# -eq 0 ] && CONCS=(10 50)

# fd 上限：本 WSL 环境下**每个新进程**都被压到 soft=1024 / hard=4096
# （父 shell 里 ulimit -n 65536、prlimit --nofile 均无效，硬限改不动），
# 因此压测并发应 ≤ 1000。这里只把实际生效值打出来，避免把 fd 耗尽
# 误判成服务端瓶颈；真要更高并发须先解决 WSL 的 rlimit 问题。
HARD_N=$(ulimit -Hn)
ulimit -n "$HARD_N" 2>/dev/null || true

cleanup() {
  [ -n "${BACKEND_PID:-}" ] && kill "$BACKEND_PID" 2>/dev/null
  [ -n "${SERVER_PID:-}" ] && kill "$SERVER_PID" 2>/dev/null
  wait 2>/dev/null
}
trap cleanup EXIT

wait_http() {  # $1=url
  for _ in $(seq 100); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 0.3 "$1")" = "200" ]; then
      return 0
    fi
    sleep 0.1
  done
  echo "!! 未就绪: $1"
  return 1
}

# 清掉历史残留，保证同一时刻只有一个被测进程
pkill -x sluicegate 2>/dev/null
sleep 0.5

if [ -n "$BACKEND" ]; then
  BACKEND_CONF="$(cd "$(dirname "$BACKEND")" && pwd)/$(basename "$BACKEND")"
  taskset -c "$SERVER_CPUS" "$BIN" -c "$BACKEND_CONF" >/tmp/bench-backend.log 2>&1 &
  BACKEND_PID=$!
  wait_http "http://127.0.0.1:19080/hello.txt" || exit 1
fi

taskset -c "$SERVER_CPUS" "$BIN" -c "$CONF" >/tmp/bench-server.log 2>&1 &
SERVER_PID=$!
wait_http "$URL" || exit 1

FDS=$(awk '/Max open files/ {print $4}' "/proc/$SERVER_PID/limits" 2>/dev/null)
THREADS=$(awk '/Threads/ {print $2}' "/proc/$SERVER_PID/status" 2>/dev/null)

echo "### $LABEL"
echo "conf=$CONF pid=$SERVER_PID server_cpus=$SERVER_CPUS wrk_cpus=$WRK_CPUS wrk_t=$WRK_THREADS"
echo "fd_limit=$FDS threads=$THREADS warmup=${WARMUP}s sample=${DURATION}s repeat=$REPEAT"
echo
echo "| 并发 | 各轮 req/s | 中位数 | 错误 |"
echo "|---|---|---|---|"

for c in "${CONCS[@]}"; do
  taskset -c "$WRK_CPUS" wrk -t"$WRK_THREADS" -c"$c" -d"${WARMUP}s" "$URL" >/dev/null 2>&1
  samples=()
  err_note="-"
  for _ in $(seq "$REPEAT"); do
    out=$(taskset -c "$WRK_CPUS" wrk -t"$WRK_THREADS" -c"$c" -d"${DURATION}s" "$URL" 2>&1)
    rps=$(printf '%s\n' "$out" | awk '/Requests\/sec:/ {print $2}')
    samples+=("$rps")
    e=$(printf '%s\n' "$out" | awk -F: '/Socket errors:/ {gsub(/^ +| +$/, "", $2); print $2}')
    [ "$e" != "connect 0, read 0, write 0, timeout 0" ] && [ -n "$e" ] && err_note="$e"
  done
  med=$(printf '%s\n' "${samples[@]}" | sort -g | awk '{a[NR]=$1} END{print a[int((NR+1)/2)]}')
  echo "| $c | ${samples[*]} | $med | $err_note |"
done

echo
echo "--- 服务端日志（若含 error/warn）---"
grep -iE 'error|warn' /tmp/bench-server.log | head -n 10 || echo "  无"
