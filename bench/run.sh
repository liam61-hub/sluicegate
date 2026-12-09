#!/usr/bin/env bash
# 压测门禁：静态文件 / 反向代理 QPS。
#
# 用法: bash bench/run.sh
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/release/sluicegate"
STATIC_PORT=19080
PROXY_PORT=19081
STATIC_DIR=/tmp/ngrs-bench
PIDFILE=/tmp/ngrs-bench.pids

ulimit -n 65535 2>/dev/null || true

mkdir -p "$STATIC_DIR"
python3 - "$STATIC_DIR/hello.txt" <<'PY'
import sys
with open(sys.argv[1], "wb") as f:
    f.write(b"0123456789abcdef" * 64)   # 1024 字节
PY

cleanup() {
  while read -r pid; do
    kill "$pid" 2>/dev/null
  done < "$PIDFILE" 2>/dev/null
  rm -f "$PIDFILE"
  sleep 1
  pkill -x sluicegate 2>/dev/null
  sleep 1
}
trap cleanup EXIT
cleanup

start_svc() {  # $1=config $2=log
  "$BIN" -c "$1" >"$2" 2>&1 &
  echo $! >> "$PIDFILE"
}

wait_http() {  # $1=url
  for _ in $(seq 50); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' "$1")" = "200" ]; then return 0; fi
    sleep 0.1
  done
  echo "!! 未就绪: $1"; return 1
}

echo "=== 环境 ==="
echo "CPU: $(nproc) 核 / $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
echo "wrk: $(wrk --version 2>&1 | head -n1)"
echo "ulimit -n: $(ulimit -n)"
echo

start_svc "$ROOT/bench/static.yaml" /tmp/bench-static.log
START_PORT=$STATIC_PORT
wait_http "http://127.0.0.1:$STATIC_PORT/hello.txt" || exit 1

echo "=== 静态文件（1KB，迭代并发）==="
for c in 10 50 200 1000; do
  echo "--- c=$c t=4 d=6s"
  wrk -t4 -c"$c" -d6s "http://127.0.0.1:$STATIC_PORT/hello.txt" 2>&1 \
    | grep -E 'Requests/sec|Socket errors|Non-2xx|Latency ' | sed 's/^/    /'
done
echo

start_svc "$ROOT/bench/proxy.yaml" /tmp/bench-proxy.log
wait_http "http://127.0.0.1:$PROXY_PORT/hello.txt" || exit 1

echo "=== 反向代理（1KB 后端，迭代并发）==="
for c in 10 50 200; do
  echo "--- c=$c t=4 d=6s"
  wrk -t4 -c"$c" -d6s "http://127.0.0.1:$PROXY_PORT/hello.txt" 2>&1 \
    | grep -E 'Requests/sec|Socket errors|Non-2xx|Latency ' | sed 's/^/    /'
done
echo

echo "=== 服务端错误日志（若有）==="
grep -iE 'error|warn' /tmp/bench-static.log /tmp/bench-proxy.log | head -n 20 || echo "  无"
